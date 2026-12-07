/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.AutonomousReadRouter;
import org.apache.hadoop.hdfs.client.AutonomousReadSessionClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferTestCase;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionTestSupport;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.http.HttpServer2;
import org.apache.hadoop.security.AuthenticationFilterInitializer;
import org.apache.hadoop.security.Groups;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One new integrated path case; lower-level proof/token/ACL matrices are retained separately. */
@Timeout(120)
public class TestAutonomousFilesystemOpen extends SaslDataTransferTestCase {
  private Configuration conf;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem admin;

  @BeforeEach
  public void startCluster() throws Exception {
    Groups.reset();
    conf = createSecureConfig("integrity");
    conf.set("hadoop.rpc.protection", "integrity");
    conf.setBoolean("hadoop.security.authorization", false);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_STATIC_SECURITY_ENABLED_KEY, true);
    conf.setBoolean("dfs.namenode.autonomous.reads.sessions.enabled", true);
    conf.setLong("dfs.namenode.autonomous.reads.sessions.max.proof.age.ms", 120000);
    conf.setBoolean("dfs.namenode.autonomous.reads.monitor.enabled", true);
    conf.setBoolean("dfs.namenode.autonomous.reads.monitor.allow-isolated", true);
    conf.setLong("dfs.namenode.autonomous.reads.monitor.interval.ms", 50);
    conf.setInt("dfs.namenode.autonomous.reads.monitor.rpc-timeout.ms", 200);
    conf.setInt("dfs.namenode.autonomous.reads.monitor.journal-budget.ms", 500);
    conf.setLong("dfs.namenode.autonomous.reads.monitor.proof-max-age.ms", 120000);
    conf.setLong("dfs.namenode.autonomous.reads.monitor.minimum-isolation.ms", 50);
    conf.setLong("dfs.namenode.autonomous.reads.sessions.clock.skew.ms", 50);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.set("hadoop.user.group.static.mapping.overrides",
        getUserPrincipal().split("[/@]", 2)[0] + "=readers;"
            + getHdfsPrincipal().split("[/@]", 2)[0] + "=supergroup;");
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/default-rack=dc2");
    conf.setBoolean("dfs.datanode.autonomous.reads.enabled", true);
    conf.set("dfs.data.transfer.protection", "integrity");
    String spnego = getHdfsPrincipal().replace("hdfs/", "HTTP/");
    conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
        AuthenticationFilterInitializer.class.getName());
    conf.set("hadoop.http.authentication.type", "kerberos");
    conf.set("hadoop.http.authentication.kerberos.keytab", getHdfsKeytab());
    conf.set("hadoop.http.authentication.kerberos.principal", spnego);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KEYTAB_FILE_KEY, getHdfsKeytab());
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_PRINCIPAL_KEY, getHdfsPrincipal());
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_INTERNAL_SPNEGO_PRINCIPAL_KEY, spnego);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTPS_ADDRESS_KEY, "localhost:0");
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    conf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        300, TimeUnit.MILLISECONDS);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, true);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        10, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    UserGroupInformation.setConfiguration(conf);
    UserGroupInformation.loginUserFromKeytab(getHdfsPrincipal(), getHdfsKeytab());
    qjm = HATestUtil.setUpObserverCluster(conf, 1, 1, true);
    cluster = qjm.getDfsCluster();
    cluster.transitionToStandby(2);
    cluster.getNamesystem(1).getEditLogTailer().stop();
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, true);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + "." + ns, "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    admin = reader(conf);
  }

  private DistributedFileSystem reader(Configuration config) throws Exception {
    return HATestUtil.configureObserverReadFs(
        cluster, config, ObserverReadProxyProvider.class, true);
  }

  @AfterEach
  public void stopCluster() throws Exception {
    try {
      if (admin != null) {
        admin.close();
      }
    } finally {
      try {
        if (qjm != null) {
          qjm.shutdown();
        }
      } finally {
        UserGroupInformation.reset();
        Groups.reset();
      }
    }
  }

  @Test
  public void testConfirmedCutAfterConcurrentWritesAndIsolatedReads() throws Exception {
    int files = 6;
    int fileBytes = 2 * 64 * 1024;
    var executor = java.util.concurrent.Executors.newFixedThreadPool(3);
    try {
      long start = System.nanoTime();
      var writes = new java.util.ArrayList<java.util.concurrent.Future<?>>();
      for (int i = 0; i < files; i++) {
        final int index = i;
        writes.add(executor.submit(() -> {
          Path path = new Path("/point7-txid-" + index);
          DFSTestUtil.createFile(admin, path, 4096, fileBytes, 64 * 1024, (short) 1, index);
          admin.setPermission(path, new FsPermission((short) 0644));
          return null;
        }));
      }
      for (var write : writes) {
        write.get(30, TimeUnit.SECONDS);
      }
      long writeNs = System.nanoTime() - start;
      long written = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
      FSNamesystem local = cluster.getNamesystem(2);
      long afterWrites = System.nanoTime();
      GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.atConfirmedCut(local,
          written), 25, 20000);
      long lagNs = System.nanoTime() - afterWrites;
      var enabled = new Configuration(conf);
      enabled.setBoolean(AutonomousReadSessionClient.ENABLED_KEY, true);
      enabled.setBoolean(AutonomousReadSessionClient.STALE_AUTHORIZATION_KEY, true);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "max.proof.age.ms", 120000);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 15000);
      enabled.set(AutonomousReadRouter.DATACENTER_KEY, "dc2");
      enabled.setInt(AutonomousReadRouter.STRICT_TIMEOUT_KEY, 1000);
      enabled.setInt(AutonomousReadRouter.RPC_TIMEOUT_KEY, 1000);
      try (var client = reader(enabled)) {
        // Establish a real client causal state after all workload writes.
        client.msync();
        client.getFileStatus(new Path("/point7-txid-" + (files - 1)));
        assertTrue(AutonomousReadSessionTestSupport.atConfirmedCut(local, written));
        cluster.shutdownNameNode(0);
        cluster.shutdownNameNode(1);
        qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
        qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
        GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.isolated(local),
            25, 20000);
        assertTrue(AutonomousReadSessionTestSupport.atConfirmedCut(local, written));
        start = System.nanoTime();
        var reads = new java.util.ArrayList<java.util.concurrent.Future<Long>>();
        for (int i = 0; i < files; i++) {
          final int index = i;
          reads.add(executor.submit(() -> {
            long operation = System.nanoTime();
            try (var input = client.open(new Path("/point7-txid-" + index))) {
              assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(index, fileBytes),
                  input.readAllBytes());
            }
            return System.nanoTime() - operation;
          }));
        }
        var latencies = new java.util.ArrayList<Long>();
        for (var read : reads) {
          latencies.add(read.get(30, TimeUnit.SECONDS));
        }
        var measurement = java.util.Map.of(
            "files", files, "bytes", (long) files * fileBytes, "minimumTxid", written,
            "appliedTxid", local.getFSImage().getLastAppliedTxId(),
            "writers", 3, "writeElapsedNs", writeNs, "confirmedCutWaitNs", lagNs,
            "isolatedReadElapsedNs", System.nanoTime() - start, "readSamplesNs", latencies);
        System.out.println("POINT7_CAUSAL=" + new com.fasterxml.jackson.databind.ObjectMapper()
            .writeValueAsString(measurement));
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testOrdinaryOpenIsolationBuilderExpiryAndClientClose() throws Exception {
    Path path = new Path("/ordinary-autonomous-open");
    Path denied = new Path("/ordinary-autonomous-denied");
    DFSTestUtil.createFile(admin, path, 4096, 10000, 4096, (short) 1, 37);
    DFSTestUtil.createFile(admin, denied, 1024, (short) 1, 41);
    admin.setPermission(path, new FsPermission((short) 0644));
    admin.setPermission(denied, new FsPermission((short) 0000));
    assertFalse(admin.getConf().getBoolean(AutonomousReadSessionClient.ENABLED_KEY, false));
    byte[] expected = DFSTestUtil.readFileBuffer(admin, path);
    try (var ordinary = admin.open(path)) {
      assertEquals(org.apache.hadoop.hdfs.DFSInputStream.class,
          ((org.apache.hadoop.hdfs.client.HdfsDataInputStream) ordinary)
              .getWrappedStream().getClass());
    }
    long written = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    FSNamesystem local = cluster.getNamesystem(2);
    GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.atConfirmedCut(local, written),
        50, 20000);
    UserGroupInformation user = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getUserPrincipal(), getUserKeyTab());
    Configuration enabled = new Configuration(conf);
    enabled.setBoolean(AutonomousReadSessionClient.ENABLED_KEY, true);
    enabled.setBoolean(AutonomousReadSessionClient.STALE_AUTHORIZATION_KEY, true);
    enabled.setLong(AutonomousReadSessionClient.PREFIX + "max.proof.age.ms", 120000);
    enabled.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 10000);
    enabled.set(AutonomousReadRouter.DATACENTER_KEY, "dc2");
    enabled.setInt(AutonomousReadRouter.STRICT_TIMEOUT_KEY, 1000);
    enabled.setInt(AutonomousReadRouter.RPC_TIMEOUT_KEY, 1000);
    try {
      user.doAs((PrivilegedExceptionAction<Void>) () -> {
        try (DistributedFileSystem integrated = reader(enabled)) {
          // Healthy opt-in path stays strict; preserve its actual causal history across isolation.
          try (FSDataInputStream in = integrated.open(path)) {
            assertArrayEquals(expected, in.readAllBytes());
          }
          cluster.shutdownNameNode(0);
          cluster.shutdownNameNode(1);
          qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
          qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
          GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.isolated(local),
              50, 20000);
          // Ordinary FileSystem API: no explicit session API or manufactured authorization.
          try (FSDataInputStream in = integrated.open(path)) {
            assertArrayEquals(expected, in.readAllBytes());
            in.seek(4000);
            byte[] crossing = new byte[700];
            in.readFully(crossing);
            assertArrayEquals(Arrays.copyOfRange(expected, 4000, 4700), crossing);
            byte[] positioned = new byte[1300];
            in.readFully(8000, positioned);
            assertArrayEquals(Arrays.copyOfRange(expected, 8000, 9300), positioned);
            assertEquals(4700, in.getPos());
          }
          try (FSDataInputStream in = integrated.openFile(path).build().get()) {
            assertEquals(expected[0] & 0xff, in.read());
          }
          assertThrows(IOException.class, () -> integrated.open(denied));
          Configuration shortLifetime = new Configuration(enabled);
          shortLifetime.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 3000);
          try (DistributedFileSystem expiring = reader(shortLifetime);
              FSDataInputStream in = expiring.open(path)) {
            assertEquals(expected[0] & 0xff, in.read());
            Thread.sleep(3100);
            assertArrayEquals(Arrays.copyOfRange(expected, 1, 4096), in.readNBytes(4095));
            assertThrows(IOException.class, in::read,
                "Next DN block operation after original TTL must refuse without strict fallback");
          }
          FSDataInputStream abandoned = integrated.open(path);
          integrated.getClient().close();
          try {
            assertThrows(IOException.class, abandoned::read);
          } finally {
            abandoned.close();
          }
        }
        return null;
      });
    } finally {
      user.logoutUserFromKeytab();
    }
  }
}
