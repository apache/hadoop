/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.protocol.LocatedStripedBlock;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.AuditLogger;
import org.apache.hadoop.io.erasurecode.CodecUtil;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawErasureCoderFactory;
import org.apache.hadoop.io.retry.FailoverProxyProvider;
import org.apache.hadoop.io.retry.RetryInvocationHandler;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Two real RS-3-2 block groups and indexed locations through HA/data-node loss. */
@Timeout(180)
public class TestStandbyReadReplicaEc {
  private static final Path DIR = new Path("/ec-read");
  private static final Path FILE = new Path(DIR, "file");
  private static final ErasureCodingPolicy POLICY = SystemErasureCodingPolicies.getByID(
      SystemErasureCodingPolicies.RS_3_2_POLICY_ID);
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem dfs;
  private DistributedFileSystem administrator;
  private Configuration readerConf;
  private boolean readable;
  private boolean mixed;
  private boolean fastProbe;
  private static final ConcurrentLinkedQueue<Integer> OPEN_PORTS = new ConcurrentLinkedQueue<>();

  /** Records the actual RPC listener serving a successful getBlockLocations. */
  public static class EndpointAuditLogger implements AuditLogger {
    @Override
    public void initialize(Configuration conf) {
    }

    @Override
    public void logAuditEvent(boolean succeeded, String user, InetAddress address,
        String command, String source, String destination, FileStatus status) {
      Server server = Server.get();
      if (succeeded && "open".equals(command) && FILE.toString().equals(source)
          && server != null) {
        OPEN_PORTS.add(server.getListenerAddress().getPort());
      }
    }
  }

  @BeforeEach
  public void start(TestInfo info) throws Exception {
    readable = !info.getTestMethod().orElseThrow().getName().endsWith("Baseline");
    mixed = info.getTestMethod().orElseThrow().getName().startsWith("testMixed");
    fastProbe = info.getTestMethod().orElseThrow().getName().contains("FastProbe");
    OPEN_PORTS.clear();
    Configuration conf = new Configuration();
    conf.set(DFSConfigKeys.DFS_NAMENODE_AUDIT_LOGGERS_KEY, EndpointAuditLogger.class.getName());
    if (fastProbe) {
      conf.setTimeDuration(ObserverReadProxyProvider.OBSERVER_PROBE_RETRY_PERIOD_KEY,
          100, TimeUnit.MILLISECONDS);
      conf.setTimeDuration(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_FAILBACK_PERIOD_KEY,
          50, TimeUnit.MILLISECONDS);
    }
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 2L * POLICY.getCellSize());
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REPLICATION_MAX_STREAMS_KEY, 0);
    conf.setInt("dfs.client.socket-timeout", 2000);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, readable);
    conf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        300, TimeUnit.MILLISECONDS);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 10);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, readable);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readable ? 3 : 0, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    qjm = HATestUtil.setUpObserverCluster(conf, 1, 5, true, null,
        new String[]{"/dc1/r1", "/dc1/r1", "/dc1/r2", "/dc2/r3", "/dc2/r3"});
    cluster = qjm.getDfsCluster();
    cluster.transitionToStandby(2);
    cluster.getNamesystem(1).getEditLogTailer().stop();
    cluster.getNamesystem(2).getEditLogTailer().stop();
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, readable);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + "." + ns, "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    readerConf = new Configuration(conf);
    administrator = HATestUtil.configureFailoverFs(cluster, conf);
    administrator.enableErasureCodingPolicy(POLICY.getName());
    administrator.mkdirs(DIR);
    administrator.setErasureCodingPolicy(DIR, POLICY.getName());
    if (mixed) {
      administrator.close();
      dfs = readable ? HATestUtil.configureObserverReadFs(cluster, readerConf,
          ObserverReadProxyProvider.class, true)
          : HATestUtil.configureFailoverFs(cluster, readerConf);
      administrator = dfs;
    }
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (dfs != null) {
        dfs.close();
      }
    } finally {
      try {
        if (administrator != null && administrator != dfs) {
          administrator.close();
        }
      } finally {
        if (qjm != null) {
          qjm.shutdown();
        }
      }
    }
  }

  @Test
  public void testHealthyCurrentLocal() throws Exception {
    assertEc(true, false);
  }

  @Test
  public void testHealthyLaggingLocal() throws Exception {
    assertEc(false, false);
  }

  @Test
  public void testHealthyBaseline() throws Exception {
    assertEc(false, false);
  }

  @Test
  public void testDegradedCurrentLocal() throws Exception {
    assertEc(true, true);
  }

  @Test
  public void testDegradedLaggingLocal() throws Exception {
    assertEc(false, true);
  }

  @Test
  public void testDegradedBaseline() throws Exception {
    assertEc(false, true);
  }

  private void target(int expected) throws Exception {
    FailoverProxyProvider<?> provider = ((RetryInvocationHandler<?>) Proxy.getInvocationHandler(
        dfs.getClient().getNamenode())).getProxyProvider();
    FailoverProxyProvider.ProxyInfo<?> proxy = readable
        ? ((ObserverReadProxyProvider<?>) provider).getLastProxy() : provider.getProxy();
    assertNotNull(proxy);
    assertEquals(cluster.getNameNode(expected).getNameNodeAddress().toString(), proxy.proxyInfo);
  }

  private void tail(int replica, int active) throws Exception {
    long required = cluster.getNamesystem(active).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.getNamesystem(replica).getEditLogTailer().doTailEdits();
        return cluster.getNamesystem(replica).getFSImage()
            .getLastAppliedOrWrittenTxId() >= required;
      } catch (Exception error) {
        throw new RuntimeException(error);
      }
    }, 20, 5000);
  }

  private LocatedBlocks locations(int expected) throws Exception {
    LocatedBlocks blocks = auditedLocations();
    assertEquals(cluster.getNameNode(expected).getNameNodeAddress().getPort(), lastServerPort);
    target(expected);
    assertEquals(POLICY, blocks.getErasureCodingPolicy());
    assertEquals(2, blocks.locatedBlockCount());
    return blocks;
  }

  private Map<String, String> indexedLocations(LocatedBlocks blocks) {
    Map<String, String> result = new HashMap<>();
    for (LocatedBlock block : blocks.getLocatedBlocks()) {
      assertTrue(block instanceof LocatedStripedBlock);
      LocatedStripedBlock striped = (LocatedStripedBlock) block;
      assertEquals(5, striped.getLocations().length);
      Set<Byte> indices = new HashSet<>();
      Set<String> racks = new HashSet<>();
      for (int i = 0; i < striped.getLocations().length; i++) {
        byte index = striped.getBlockIndices()[i];
        assertTrue(indices.add(index));
        String prefix = striped.getBlock().getBlockId() + ":" + index;
        result.put(prefix, striped.getLocations()[i].getDatanodeUuid()
            + ":" + striped.getStorageIDs()[i]);
        racks.add(striped.getLocations()[i].getNetworkLocation());
      }
      assertEquals(Set.of((byte) 0, (byte) 1, (byte) 2, (byte) 3, (byte) 4), indices);
      assertEquals(Set.of("/dc1/r1", "/dc1/r2", "/dc2/r3"), racks);
    }
    return result;
  }

  private int lastServerPort;

  private LocatedBlocks auditedLocations() throws Exception {
    OPEN_PORTS.clear();
    LocatedBlocks blocks = dfs.getClient().getNamenode()
        .getBlockLocations(FILE.toString(), 0, Long.MAX_VALUE);
    List<Integer> ports = new ArrayList<>(OPEN_PORTS);
    assertEquals(1, ports.size(), "one server-side successful open audit per metadata RPC");
    lastServerPort = ports.get(0);
    return blocks;
  }

  private int auditedNode() throws Exception {
    auditedLocations();
    for (int i = 0; i < 3; i++) {
      if (cluster.getNameNode(i).getNameNodeAddress().getPort() == lastServerPort) {
        return i;
      }
    }
    throw new AssertionError("unknown RPC listener: " + lastServerPort);
  }

  private void waitLocal() throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        return auditedNode() == 2;
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 20, 5000);
  }

  @Test
  public void testMixedDefaultProbeCurrentLocal() throws Exception {
    assertMixed(true);
  }

  @Test
  public void testMixedFastProbeCurrentLocal() throws Exception {
    assertMixed(true);
  }

  @Test
  public void testMixedFastProbeLaggingLocal() throws Exception {
    assertMixed(false);
  }

  @Test
  public void testMixedBaseline() throws Exception {
    assertMixed(false);
  }

  private void assertMixed(boolean currentLocal) throws Exception {
    byte[] original = new byte[8 * POLICY.getCellSize() + 513];
    for (int i = 0; i < original.length; i++) {
      original[i] = (byte) (i * 29 + i / 512);
    }
    try (FSDataOutputStream stream = dfs.create(FILE)) {
      stream.write(original);
    }
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tail(1, 0);
    tail(2, 0);
    cluster.triggerBlockReports();
    StripedFileTestUtil.waitBlockGroupsReported(dfs, FILE.toString());
    int initialNode = auditedNode();
    assertTrue(initialNode >= 0 && initialNode <= 2);
    if (!readable) {
      assertEquals(0, initialNode);
    }
    assertArrayEquals(original, DFSTestUtil.readFileBuffer(dfs, FILE));
    if (fastProbe) {
      waitLocal();
    }
    Object sameProxy = dfs.getClient().getNamenode();
    long oldId = cluster.getNamesystem(0).getFSDirectory().getINode(FILE.toString()).getId();
    cluster.transitionToStandby(0);
    cluster.getNamesystem(0).getEditLogTailer().stop();
    cluster.transitionToActive(1);
    byte[] replacement = original.clone();
    for (int i = 0; i < replacement.length; i++) {
      replacement[i] ^= 0x5a;
    }
    try (DistributedFileSystem writer = HATestUtil.configureFailoverFs(cluster,
        new Configuration(readerConf))) {
      assertTrue(writer.delete(FILE, false));
      try (FSDataOutputStream stream = writer.create(FILE)) {
        stream.write(replacement);
      }
    }
    cluster.getNameNode(1).getRpcServer().rollEditLog();
    long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
    if (readable && currentLocal) {
      tail(2, 1);
    } else {
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
    }
    assertEquals(oldId, cluster.getNamesystem(0).getFSDirectory()
        .getINode(FILE.toString()).getId());
    long newId = cluster.getNamesystem(1).getFSDirectory().getINode(FILE.toString()).getId();
    assertTrue(newId != oldId);
    assertEquals(readable && currentLocal ? newId : oldId,
        cluster.getNamesystem(2).getFSDirectory().getINode(FILE.toString()).getId());
    cluster.triggerBlockReports();
    int afterNode = auditedNode();
    assertTrue(afterNode == 1 || (readable && currentLocal && afterNode == 2),
        "stale old NN must not serve post-replacement RPC: " + afterNode);
    assertArrayEquals(replacement, DFSTestUtil.readFileBuffer(dfs, FILE));
    if (fastProbe) {
      if (!currentLocal) {
        tail(2, 1);
        cluster.triggerBlockReports();
      }
      waitLocal();
      assertArrayEquals(replacement, DFSTestUtil.readFileBuffer(dfs, FILE));
    }
    assertSame(sameProxy, dfs.getClient().getNamenode());
    System.out.println("EC_MIXED_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " fastProbe=" + fastProbe + " initialServer=" + initialNode
        + " postReplacementServer=" + afterNode + " serverAudit=true staleOldInode=true"
        + " originalAndReplacementBytes=true independentReplacementWriter=true"
        + " failbackChecked=" + fastProbe + " sameClient=true roleChange=0to1");
  }

  private void assertEc(boolean currentLocal, boolean degraded) throws Exception {
    int cell = POLICY.getCellSize();
    int group = 6 * cell;
    byte[] bytes = new byte[group + 2 * cell + 513];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i * 31 + i / 512);
    }
    try (FSDataOutputStream stream = administrator.create(FILE)) {
      stream.write(bytes);
    }
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tail(1, 0);
    tail(2, 0);
    cluster.triggerBlockReports();
    dfs = readable ? HATestUtil.configureObserverReadFs(cluster, readerConf,
        ObserverReadProxyProvider.class, true)
        : HATestUtil.configureFailoverFs(cluster, readerConf);
    StripedFileTestUtil.waitBlockGroupsReported(dfs, FILE.toString());
    LocatedBlocks initial = locations(readable ? 2 : 0);
    Map<String, String> mapping = indexedLocations(initial);
    Object proxy = dfs.getClient().getNamenode();
    try (FSDataInputStream opened = dfs.open(FILE)) {
      byte[] prefix = new byte[513];
      opened.readFully(prefix);
      assertArrayEquals(Arrays.copyOf(bytes, 513), prefix);
      cluster.transitionToStandby(0);
      cluster.getNamesystem(0).getEditLogTailer().stop();
      cluster.transitionToActive(1);
      cluster.getNameNode(1).getRpcServer().mkdirs("/ec-epoch",
          org.apache.hadoop.fs.permission.FsPermission.getDirDefault(), true);
      cluster.getNameNode(1).getRpcServer().rollEditLog();
      long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
      if (readable && currentLocal) {
        tail(2, 1);
      } else {
        assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
      }
      cluster.triggerBlockReports();
      int expected = readable && currentLocal ? 2 : 1;
      assertEquals(mapping, indexedLocations(locations(expected)));
      assertEquals(POLICY, dfs.getErasureCodingPolicy(FILE));
      target(expected);
      if (degraded) {
        LocatedStripedBlock first = (LocatedStripedBlock) initial.get(0);
        String victim = null;
        for (int i = 0; i < first.getBlockIndices().length; i++) {
          if (first.getBlockIndices()[i] == 0) {
            victim = first.getLocations()[i].getDatanodeUuid();
          }
        }
        assertNotNull(victim);
        int victimIndex = -1;
        for (int i = 0; i < cluster.getDataNodes().size(); i++) {
          if (cluster.getDataNodes().get(i).getDatanodeUuid().equals(victim)) {
            victimIndex = i;
          }
        }
        assertTrue(victimIndex >= 0);
        assertNotNull(cluster.stopDataNode(victimIndex));
      }
      byte[] remaining = new byte[bytes.length - 513];
      opened.readFully(remaining);
      assertArrayEquals(Arrays.copyOfRange(bytes, 513, bytes.length), remaining);
      try (FSDataInputStream fresh = dfs.open(FILE)) {
        byte[] actual = new byte[bytes.length];
        fresh.readFully(actual);
        assertArrayEquals(bytes, actual);
        for (int offset : new int[]{cell - 257, 3 * cell - 257, group - 257}) {
          byte[] positioned = new byte[1024];
          fresh.readFully(offset, positioned);
          assertArrayEquals(Arrays.copyOfRange(bytes, offset, offset + 1024), positioned);
        }
      }
      locations(expected);
      assertSame(proxy, dfs.getClient().getNamenode());
      System.out.println("EC_HA_PROOF readable=" + readable + " localCurrent=" + currentLocal
          + " degraded=" + degraded + " policy=RS-3-2 groups=2 racks=3 datacenters=2"
          + " indexedLocationsPreserved=true openedAndFreshBytes=true preadBoundaries=3"
          + " stoppedDataIndex=" + (degraded ? 0 : -1)
          + " javaCoder=true sameClient=true roleChange=0to1 nnLocalityOnly=true");
    }
  }
}
