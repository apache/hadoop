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
package org.apache.hadoop.hdfs.tools;

import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil;
import org.apache.hadoop.test.MetricsAsserts;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.ha.ClientBaseWithFixes;
import org.apache.hadoop.ha.FenceMethod;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.ha.HAServiceTarget;
import org.apache.hadoop.ha.HealthMonitor;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.ZKFCTestUtil;
import org.apache.hadoop.ha.ZKFailoverController;
import org.apache.hadoop.ha.ZKFCProtocol;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.util.ExitUtil;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.test.MultithreadedTestUtil.TestContext;
import org.apache.hadoop.test.MultithreadedTestUtil.TestingThread;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

/** Real ZKFC election and QJM, with an explicit test-only fencing decision. */
@Timeout(180)
public class TestReadableStandbyZKFailover {
  @TempDir
  private java.nio.file.Path zkDirectory;
  private ZooKeeperServer zk;
  private ServerCnxnFactory zkFactory;
  private Configuration conf;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private TestContext context;
  private final ControllerThread[] controllers = new ControllerThread[3];
  private final List<ServerSocket> reservations = new ArrayList<>();
  private DistributedFileSystem fs;
  private boolean readableStandbys;
  private boolean processFixture;
  private boolean livePartitionFixture;
  private boolean responseHoldFixture;
  private boolean requestHoldFixture;
  private LoopbackPartitionProxy controlPath;
  private LoopbackPartitionProxy zkPath;
  private final List<LoopbackPartitionProxy> journalPaths = new ArrayList<>();
  private Process nameNodeProcess;
  private java.nio.file.Path processConfiguration;
  private InetSocketAddress processAddress;
  private int processLaunches;
  private java.nio.file.Path processLogDirectory;

  /** Records a fencing decision; does not kill processes or run external commands. */
  public static class ControlledFencer extends Configured implements FenceMethod {
    private static volatile Process requiredDeadProcess;
    private static volatile InetSocketAddress requiredDeadAddress;
    private static final AtomicBoolean ALLOW = new AtomicBoolean(true);
    private static final ConcurrentLinkedQueue<Attempt> ATTEMPTS = new ConcurrentLinkedQueue<>();

    @Override
    public boolean tryFence(HAServiceTarget target, String arguments) {
      Process required = requiredDeadProcess;
      boolean allowed = ALLOW.get() && (required == null
          || (target.getAddress().equals(requiredDeadAddress) && !required.isAlive()));
      ATTEMPTS.add(new Attempt(target.getAddress(), allowed));
      return allowed;
    }

    @Override
    public void checkArgs(String arguments) {
    }
  }

  /** Exact tracked child fence. False-success mode exists only as a negative test control. */
  public static class LiveProcessFencer extends Configured implements FenceMethod {
    private static volatile Process child;
    private static volatile InetSocketAddress address;
    private static volatile boolean lie;
    private static final AtomicBoolean ALLOW = new AtomicBoolean();
    private static final ConcurrentLinkedQueue<Attempt> ATTEMPTS = new ConcurrentLinkedQueue<>();

    @Override
    public synchronized boolean tryFence(HAServiceTarget target, String arguments) {
      Process tracked = child;
      boolean allowed = false;
      if (target.getAddress().equals(address) && tracked != null && ALLOW.get()) {
        if (lie) {
          allowed = true;
        } else {
          tracked.destroyForcibly();
          try {
            allowed = tracked.waitFor(5, TimeUnit.SECONDS) && !tracked.isAlive();
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }
      ATTEMPTS.add(new Attempt(target.getAddress(), allowed));
      return allowed;
    }

    @Override
    public void checkArgs(String arguments) {
    }
  }

  private static final class Attempt {
    private final InetSocketAddress target;
    private final boolean allowed;

    private Attempt(InetSocketAddress target, boolean allowed) {
      this.target = target;
      this.allowed = allowed;
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  @BeforeEach
  public void start(TestInfo test) throws Exception {
    readableStandbys = !test.getTestMethod().orElseThrow().getName().endsWith("Baseline");
    processFixture = test.getTestMethod().orElseThrow().getName().contains("Process");
    livePartitionFixture = test.getTestMethod().orElseThrow().getName().contains("LivePartition");
    responseHoldFixture = test.getTestMethod().orElseThrow().getName().contains("ResponseHeld");
    requestHoldFixture = test.getTestMethod().orElseThrow().getName().matches(
        ".*(RequestHeld|DelayedRequests).*");
    LiveProcessFencer.child = null;
    LiveProcessFencer.address = null;
    LiveProcessFencer.lie = false;
    LiveProcessFencer.ALLOW.set(false);
    LiveProcessFencer.ATTEMPTS.clear();
    ControlledFencer.requiredDeadProcess = null;
    ControlledFencer.requiredDeadAddress = null;
    ControlledFencer.ALLOW.set(true);
    ControlledFencer.ATTEMPTS.clear();
    ClientBaseWithFixes.setupTestEnv();
    zk = new ZooKeeperServer(zkDirectory.toFile(), zkDirectory.toFile(), 1000);
    zkFactory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", 0), 100);
    zkFactory.startup(zk);
    if (test.getTestMethod().orElseThrow().getName().matches(".*LivePartitionZK(Sync)?Process.*")) {
      zkPath = new LoopbackPartitionProxy(
          new InetSocketAddress("127.0.0.1", zkFactory.getLocalPort()));
    }
    conf = new Configuration();
    if (test.getTestMethod().orElseThrow().getName().contains("CheckpointAfterCopyReply")) {
      // A stale finalized target can reject the first reconstruction pipeline.
      // Exercise native retry promptly; production's 300s delay is a separate gate.
      conf.setInt(DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_KEY, 3);
    }
    if (test.getTestMethod().orElseThrow().getName().contains("SnapshotDivergentTail")) {
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_SNAPSHOT_CAPTURE_OPENFILES, true);
    }
    conf.set(ZKFailoverController.ZK_QUORUM_KEY + ".ns1",
        "127.0.0.1:" + zkFactory.getLocalPort());
    conf.set(DFSConfigKeys.DFS_HA_FENCE_METHODS_KEY,
        livePartitionFixture ? LiveProcessFencer.class.getName()
        : ControlledFencer.class.getName());
    conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, true);
    boolean primaryPreference = test.getTestMethod().orElseThrow().getName()
        .contains("PrimaryPreference");
    if (primaryPreference) {
      conf.setBoolean(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_ENABLED_KEY, true);
      conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + ".ns1", "dc1");
      conf.setTimeDuration(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_KEY,
          3, TimeUnit.SECONDS);
    }
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    if (processFixture) {
      ExitUtil.resetFirstExitException();
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING,
          !test.getTestMethod().orElseThrow().getName().contains("SyncProcess"));
      conf.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY,
          test.getTestMethod().orElseThrow().getName().contains("LateEpoch") ? 60000
              : test.getTestMethod().orElseThrow().getName().contains("Delayed") ? 10000 : 1000);
      conf.setInt(DFSConfigKeys.DFS_QJOURNAL_SELECT_INPUT_STREAMS_TIMEOUT_KEY, 2000);
      conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_KEY, 0);
    }
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, readableStandbys);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setTimeDuration(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 100, TimeUnit.MILLISECONDS);
    conf.set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_BIND_HOST_KEY, "127.0.0.1");
    conf.setInt(CommonConfigurationKeys.HA_HM_RPC_TIMEOUT_KEY, 2000);
    conf.setLong(CommonConfigurationKeys.HA_HM_CHECK_INTERVAL_KEY, 100);
    conf.setLong(CommonConfigurationKeys.HA_HM_CONNECT_RETRY_INTERVAL_KEY, 100);
    conf.setLong(CommonConfigurationKeys.HA_HM_SLEEP_AFTER_DISCONNECT_KEY, 100);
    conf.setInt(CommonConfigurationKeys.HA_FC_GRACEFUL_FENCE_TIMEOUT_KEY, 5000);
    conf.setInt(CommonConfigurationKeys.IPC_CLIENT_RPC_TIMEOUT_KEY,
        test.getTestMethod().orElseThrow().getName().contains("LateEpoch") ? 60000 : 2000);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 80);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 20);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 100);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, readableStandbys);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readableStandbys ? 10 : 0, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    conf.setBoolean(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_ENABLED_KEY + ".ns1",
        readableStandbys);
    conf.set(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_DATACENTER_KEY + ".ns1", "dc2");
    for (int i = 0; i < 3; i++) {
      ServerSocket reservation = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      reservations.add(reservation);
      conf.setInt(DFSConfigKeys.DFS_HA_ZKFC_PORT_KEY + ".ns1.nn" + i,
          reservation.getLocalPort());
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + ".ns1.nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    boolean fileDataFixture = test.getTestMethod().orElseThrow().getName().contains("FileData");
    if (fileDataFixture) {
      org.apache.hadoop.net.StaticMapping.resetMap();
      conf.set("net.topology.configured.node.mapping",
          "storage-dn0=/rack1,storage-dn1=/rack2,storage-dn2=/rack3");
      conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 4096);
      conf.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
      conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
      if (test.getTestMethod().orElseThrow().getName().contains("DeletionAckPeriodic")
          || test.getTestMethod().orElseThrow().getName().contains("MultiSnapshot")
          || test.getTestMethod().orElseThrow().getName().contains("CheckpointAfterCopyReply")
          || test.getTestMethod().orElseThrow().getName()
              .contains("CheckpointUncommittedSnapshotDeleted")) {
        conf.setLong(DFSConfigKeys.DFS_BLOCKREPORT_INTERVAL_MSEC_KEY, 2000);
      }
      if (test.getTestMethod().orElseThrow().getName().contains("PipelineRecovery")) {
        conf.set("net.topology.configured.node.mapping",
            "storage-dn0=/rack1,storage-dn1=/rack2,storage-dn2=/rack3,"
                + "storage-dn3=/rack1,storage-dn4=/rack2,storage-dn5=/rack3");
        conf.setInt(HdfsClientConfigKeys.DFS_CLIENT_SOCKET_TIMEOUT_KEY,
            test.getTestMethod().orElseThrow().getName().matches(
                ".*(CheckpointUncommitted|CheckpointAfterCopyReply).*") ? 60000
                : test.getTestMethod().orElseThrow().getName().matches(
                    ".*(?:ResponseLateSuccessFailover|RequestLateFailover|RequestRurFailover"
                        + "|ConcurrentUpdate|SameCall|DivergentTail).*")
                ? 30000 : 10000);
        conf.set("dfs.client.block.write.replace-datanode-on-failure.policy", "ALWAYS");
        conf.setBoolean("dfs.client.block.write.replace-datanode-on-failure.best-effort", false);
      }
      if (readableStandbys) {
        conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
        conf.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
            org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter.class,
            org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy.class);
        conf.setBoolean("dfs.block.placement.datacenter.enabled", true);
        conf.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.
            BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
        conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
        conf.setInt("dfs.block.placement.datacenter.local.minimum", 2);
        conf.set("dfs.block.placement.datacenter.remote.datacenters", "dc2");
        conf.set("dfs.block.placement.datacenter.rack-map", "/rack1=dc1,/rack2=dc1,/rack3=dc2");
      }
    }
    MiniQJMHACluster.Builder qjmBuilder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(3)
        .setForceRemoteEditsOnly(processFixture);
    if (fileDataFixture) {
      qjmBuilder.getDfsBuilder().numDataNodes(3)
          .racks(new String[]{"/rack1", "/rack2", "/rack3"})
          .hosts(new String[]{"storage-dn0", "storage-dn1", "storage-dn2"});
    }
    qjm = qjmBuilder.build();
    cluster = qjm.getDfsCluster(); // All three start as Standby; no manual promotion.
    if (processFixture) {
      Configuration child = new Configuration(cluster.getConfiguration(0));
      if (test.getTestMethod().orElseThrow().getName().contains("JournalQuorumCut")) {
        List<String> addresses = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
          LoopbackPartitionProxy path = new LoopbackPartitionProxy(new InetSocketAddress(
              "127.0.0.1", qjm.getJournalCluster().getJournalNode(i).getBoundIpcAddress()
              .getPort()));
          journalPaths.add(path);
          addresses.add("127.0.0.1:" + path.address().getPort());
        }
        String journal = "qjournal://" + String.join(";",
            addresses) + "/" + MiniQJMHACluster.NAMESERVICE;
        for (String key : new String[]{DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY,
            DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_KEY,
            DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_REQUIRED_KEY}) {
          child.set(key, journal);
          child.set(key + ".ns1", journal);
          child.set(key + ".ns1.nn0", journal);
        }
      }
      processAddress = cluster.getNameNode(0).getNameNodeAddress();
      if (livePartitionFixture) {
        controlPath = new LoopbackPartitionProxy(processAddress);
      }
      processLogDirectory = java.nio.file.Paths.get("target", "readable-standby-process",
          test.getTestMethod().orElseThrow().getName()).toAbsolutePath();
      Files.createDirectories(processLogDirectory);
      processConfiguration = zkDirectory.resolve("child-namenode.xml");
      try (OutputStream output = Files.newOutputStream(processConfiguration)) {
        child.writeXml(output);
      }
      cluster.shutdownNameNode(0);
      launchNameNodeProcess();
      if (livePartitionFixture) {
        LiveProcessFencer.child = nameNodeProcess;
        LiveProcessFencer.address = controlPath.address();
      }
    }
    for (ServerSocket reservation : reservations) {
      reservation.close();
    }
    reservations.clear();
    context = new TestContext();
    for (int i = 0; i < 3; i++) {
      controllers[i] = new ControllerThread(i);
      context.addThread(controllers[i]);
    }
    assertEquals(0, controllers[0].controller.run(new String[]{"-formatZK"}));
    if (primaryPreference) {
      controllers[2].start(); // Non-primary races first, but must yield before fencing.
      GenericTestUtils.waitFor(() -> controllers[2].controller
          .getDatacenterPreferenceDeferrals() > 0, 20, 10000);
      assertTrue(ControlledFencer.ATTEMPTS.isEmpty());
    }
    controllers[0].start();
    waitForActive(0);
    for (int i = 1; i < 3; i++) {
      if (!controllers[i].isAlive()) {
        controllers[i].start();
      }
    }
    for (ControllerThread controller : controllers) {
      ZKFCTestUtil.waitForHealthState(controller.controller,
          HealthMonitor.State.SERVICE_HEALTHY, context);
      GenericTestUtils.waitFor(() -> controller.controller.getElectorForTests()
          .getWantToBeInElection(), 20, 10000);
    }
    GenericTestUtils.waitFor(() -> state(2) == HAServiceState.STANDBY, 20, 10000);
    if (primaryPreference) {
      // Local NN starts as Standby before the election observer sees the old owner.
      // The stable-owner preference window must be measured after that observation.
      GenericTestUtils.waitFor(() -> ZKFCTestUtil.isElectionStandbyForTests(
          controllers[2].controller), 20, 10000);
    }
    fs = reader(conf);
  }

  private DistributedFileSystem reader(Configuration configuration) throws Exception {
    if (!readableStandbys) {
      // Use the configured logical addresses even after one NameNode stopped;
      // HATestUtil.configureFailoverFs re-reads live NameNode objects.
      return (DistributedFileSystem) FileSystem.newInstance(
          URI.create("hdfs://" + MiniQJMHACluster.NAMESERVICE), configuration);
    }
    return HATestUtil.configureObserverReadFs(cluster, configuration,
        ObserverReadProxyProvider.class, true);
  }

  private HAServiceState state(int index) {
    if (processFixture && index == 0) {
      if (nameNodeProcess == null || !nameNodeProcess.isAlive()) {
        return null;
      }
      HAServiceProtocol proxy = null;
      try {
        proxy = controllers[0].controller.getLocalTarget()
            .getProxy(controllers[0].serviceRpcConf, 1000);
        return proxy.getServiceStatus().getState();
      } catch (IOException unavailable) {
        return null;
      } finally {
        if (proxy != null) {
          RPC.stopProxy(proxy);
        }
      }
    }
    NameNode nn = cluster.getNameNode(index);
    if (nn == null) {
      return null;
    }
    return NameNodeAdapter.getServiceState(nn);
  }

  private void waitForActive(int index) throws Exception {
    GenericTestUtils.waitFor(() -> state(index) == HAServiceState.ACTIVE, 20, 20000);
    context.checkException();
  }

  private int nextActive(int excluded) throws Exception {
    GenericTestUtils.waitFor(() -> {
      for (int i = 0; i < 3; i++) {
        if (i != excluded && state(i) == HAServiceState.ACTIVE) {
          return true;
        }
      }
      return false;
    }, 20, 20000);
    context.checkException();
    int active = -1;
    for (int i = 0; i < 3; i++) {
      if (state(i) == HAServiceState.ACTIVE) {
        assertEquals(-1, active, "Only one live Active at the stable checkpoint");
        active = i;
      }
    }
    assertTrue(active >= 0 && active != excluded);
    return active;
  }

  private void stopController(int index) throws Exception {
    if (controllers[index] != null && controllers[index].isAlive()) {
      controllers[index].interrupt();
      controllers[index].join(10000);
      assertFalse(controllers[index].isAlive(), "ZKFC thread must stop");
    }
  }

  private boolean fenced(InetSocketAddress target, boolean allowed) {
    return ControlledFencer.ATTEMPTS.stream().anyMatch(
        attempt -> attempt.target.equals(target) && attempt.allowed == allowed);
  }

  @Test
  public void testAllThreeElectableWithConcurrentReadsAcrossTwoAutomaticFailovers()
      throws Exception {
    Path original = new Path("/before-automatic-failover");
    Path firstWrite = new Path("/written-by-first-successor");
    Path secondWrite = new Path("/written-by-second-successor");
    fs.mkdirs(original);
    cluster.rollEditLogAndTail(0);
    assertTrue(fs.getFileStatus(original).isDirectory());
    if (readableStandbys) {
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(fs, cluster, 2));
    } else {
      assertThrows(IOException.class,
          () -> cluster.getNameNodeRpc(2).getFileInfo(original.toString()));
    }
    InetSocketAddress oldAddress = cluster.getNameNode(0).getNameNodeAddress();
    CountDownLatch ready = new CountDownLatch(4);
    CountDownLatch begin = new CountDownLatch(1);
    AtomicBoolean finished = new AtomicBoolean();
    AtomicInteger reads = new AtomicInteger();
    ExecutorService callers = Executors.newFixedThreadPool(4);
    List<Future<?>> results = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        results.add(callers.submit(() -> {
          assertTrue(fs.getFileStatus(original).isDirectory());
          ready.countDown();
          assertTrue(begin.await(10, TimeUnit.SECONDS));
          while (!finished.get()) {
            assertTrue(fs.getFileStatus(original).isDirectory());
            reads.incrementAndGet();
            Thread.sleep(10);
          }
          assertTrue(fs.getFileStatus(firstWrite).isDirectory());
          assertTrue(fs.getFileStatus(secondWrite).isDirectory());
          return null;
        }));
      }
      assertTrue(ready.await(10, TimeUnit.SECONDS));
      begin.countDown();
      cluster.shutdownNameNode(0);
      int first = nextActive(0);
      assertTrue(fenced(oldAddress, true));
      fs.mkdirs(firstWrite);
      assertNotNull(cluster.getNameNodeRpc(first).getFileInfo(firstWrite.toString()));
      cluster.restartNameNode(0);
      GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 20, 10000);
      // Withdraw the recovered original candidate so the remaining third NN
      // wins the next election deterministically. No NameNode role is forced.
      stopController(0);
      int second = first == 1 ? 2 : 1;
      InetSocketAddress firstAddress = cluster.getNameNode(first).getNameNodeAddress();
      cluster.shutdownNameNode(first);
      waitForActive(second);
      assertTrue(fenced(firstAddress, true));
      fs.mkdirs(secondWrite);
      assertNotNull(cluster.getNameNodeRpc(second).getFileInfo(secondWrite.toString()));
      assertEquals(HAServiceState.STANDBY, state(0));
      assertThrows(IOException.class,
          () -> cluster.getNameNodeRpc(0).delete(original.toString(), true));
      finished.set(true);
      for (Future<?> result : results) {
        result.get(15, TimeUnit.SECONDS);
      }
      assertTrue(reads.get() > 0);
      assertTrue(fs.getFileStatus(original).isDirectory());
    } finally {
      finished.set(true);
      begin.countDown();
      callers.shutdownNow();
    }
  }

  @Test
  public void testRejectedFencingBlocksPromotionReadsAndWritesUntilRecovery() throws Exception {
    Path existing = new Path("/known-before-rejected-fencing");
    Path denied = new Path("/must-not-be-created-without-active");
    fs.mkdirs(existing);
    cluster.rollEditLogAndTail(0);
    assertTrue(fs.getFileStatus(existing).isDirectory());
    InetSocketAddress oldAddress = cluster.getNameNode(0).getNameNodeAddress();
    ControlledFencer.ALLOW.set(false);
    cluster.shutdownNameNode(0);
    GenericTestUtils.waitFor(() -> fenced(oldAddress, false), 20, 15000);
    Configuration bounded = new Configuration(conf);
    bounded.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 2);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readableStandbys ? 500 : 0, TimeUnit.MILLISECONDS);
    try (DistributedFileSystem strict = reader(bounded)) {
      assertThrows(IOException.class, () -> strict.mkdirs(denied));
      long until = Time.monotonicNow() + 3000;
      int rejectedReads = 0;
      do {
        assertThrows(IOException.class, () -> strict.getFileStatus(existing));
        rejectedReads++;
        assertNotEquals(HAServiceState.ACTIVE, state(1));
        assertNotEquals(HAServiceState.ACTIVE, state(2));
        Thread.sleep(50); // controlled failed fencing, not a WAN partition
      } while (Time.monotonicNow() < until);
      assertTrue(rejectedReads >= 2);
    }
    ControlledFencer.ALLOW.set(true);
    int successor = nextActive(0);
    assertTrue(fenced(oldAddress, true));
    assertTrue(fs.getFileStatus(existing).isDirectory());
    assertFalse(fs.exists(denied));
    Path recovered = new Path("/written-after-fencing-recovery");
    assertTrue(fs.mkdirs(recovered));
    assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(recovered.toString()));
  }

  @Test
  public void testConcurrentAutomaticFailoverBaseline() throws Exception {
    testAllThreeElectableWithConcurrentReadsAcrossTwoAutomaticFailovers();
  }

  @Test
  public void testRejectedFencingBaseline() throws Exception {
    testRejectedFencingBlocksPromotionReadsAndWritesUntilRecovery();
  }

  @Test
  public void testGracefulFencingWhenOnlyControllerStops() throws Exception {
    Path original = new Path("/before-live-nn-controller-loss");
    Path after = new Path("/written-after-live-nn-graceful-fencing");
    fs.mkdirs(original);
    cluster.rollEditLogAndTail(0);
    NameNode originalNode = cluster.getNameNode(0);
    assertEquals(HAServiceState.ACTIVE, state(0));
    // External fencing is unavailable. Takeover is permitted only after the
    // live old NN acknowledges graceful demotion via the ordinary HA RPC.
    ControlledFencer.ALLOW.set(false);
    AtomicBoolean finished = new AtomicBoolean();
    CountDownLatch ready = new CountDownLatch(4);
    CountDownLatch begin = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(4);
    List<Future<?>> results = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        results.add(callers.submit(() -> {
          assertTrue(fs.getFileStatus(original).isDirectory());
          ready.countDown();
          assertTrue(begin.await(10, TimeUnit.SECONDS));
          while (!finished.get()) {
            assertTrue(fs.getFileStatus(original).isDirectory());
            Thread.sleep(10);
          }
          assertTrue(fs.getFileStatus(after).isDirectory());
          return null;
        }));
      }
      assertTrue(ready.await(10, TimeUnit.SECONDS));
      begin.countDown();
      stopController(0); // The NameNode itself stays alive throughout.
      int successor = nextActive(0);
      assertSame(originalNode, cluster.getNameNode(0));
      assertEquals(HAServiceState.STANDBY, state(0));
      assertTrue(ControlledFencer.ATTEMPTS.isEmpty(),
          "Graceful demotion should not invoke the external fence method");
      assertThrows(IOException.class,
          () -> cluster.getNameNodeRpc(0).delete(original.toString(), true));
      assertTrue(fs.mkdirs(after));
      assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
      finished.set(true);
      for (Future<?> result : results) {
        result.get(15, TimeUnit.SECONDS);
      }
    } finally {
      finished.set(true);
      begin.countDown();
      callers.shutdownNow();
    }
  }

  @Test
  public void testGracefulFencingBaseline() throws Exception {
    testGracefulFencingWhenOnlyControllerStops();
  }

  @Test
  public void testExpiredActiveSessionForcesOtherCandidateAndRejoins() throws Exception {
    Path before = new Path("/before-expired-elector-session");
    Path after = new Path("/after-expired-elector-session");
    fs.mkdirs(before);
    cluster.rollEditLogAndTail(0);
    assertTrue(fs.getFileStatus(before).isDirectory());
    NameNode oldNode = cluster.getNameNode(0);
    long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    assertTrue(oldSession > 0);
    ControlledFencer.ALLOW.set(false); // Live NN must acknowledge graceful demotion.
    int successor;
    try (AutoCloseable paused = ZKFCTestUtil.pauseSessionReestablishmentForTests(
        controllers[0].controller)) {
      zk.closeSession(oldSession); // Server-side expiry, not a cooperative ZKFC stop.
      successor = nextActive(0);
      assertSame(oldNode, cluster.getNameNode(0));
      assertEquals(HAServiceState.STANDBY, state(0));
      assertTrue(controllers[0].isAlive());
      assertTrue(ControlledFencer.ATTEMPTS.isEmpty());
      assertThrows(IOException.class, () -> cluster.getNameNodeRpc(0).delete(before.toString(),
          true));
      assertTrue(fs.mkdirs(after));
      assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
    }
    GenericTestUtils.waitFor(() -> {
      long session = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
      return session > 0 && session != oldSession;
    }, 20, 15000);
    GenericTestUtils.waitFor(() -> controllers[0].controller.getElectorForTests()
        .getWantToBeInElection(), 20, 10000);
    assertEquals(HAServiceState.STANDBY, state(0));
    assertEquals(HAServiceState.ACTIVE, state(successor));
    assertTrue(fs.getFileStatus(before).isDirectory());
    assertTrue(fs.getFileStatus(after).isDirectory());
  }

  @Test
  public void testExpiredSessionBaseline() throws Exception {
    testExpiredActiveSessionForcesOtherCandidateAndRejoins();
  }

  @Test
  public void testCoordinatorOutageKeepsWriterButBlocksReplacementUntilRecovery()
      throws Exception {
    Path before = new Path("/before-zookeeper-outage");
    Path during = new Path("/written-while-coordinator-is-down");
    Path denied = new Path("/must-not-exist-without-coordinator-and-active");
    Path after = new Path("/after-coordinator-recovery");
    fs.mkdirs(before);
    cluster.rollEditLogAndTail(0);
    int port = zkFactory.getLocalPort();
    zkFactory.shutdown();
    zkFactory = null;
    zk.shutdown();
    zk = null;
    // ZooKeeper is not the transaction journal: an existing healthy writer
    // can still commit through the available 3-JN quorum.
    assertEquals(HAServiceState.ACTIVE, state(0));
    assertTrue(fs.mkdirs(during));
    assertNotNull(cluster.getNameNodeRpc(0).getFileInfo(during.toString()));
    assertTrue(fs.getFileStatus(during).isDirectory());
    cluster.shutdownNameNode(0);
    Configuration bounded = new Configuration(conf);
    bounded.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 2);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readableStandbys ? 500 : 0, TimeUnit.MILLISECONDS);
    try (DistributedFileSystem strict = reader(bounded)) {
      assertThrows(IOException.class, () -> strict.mkdirs(denied));
      long until = Time.monotonicNow() + 3000;
      do {
        assertThrows(IOException.class, () -> strict.getFileStatus(before));
        assertNotEquals(HAServiceState.ACTIVE, state(1));
        assertNotEquals(HAServiceState.ACTIVE, state(2));
        Thread.sleep(50);
      } while (Time.monotonicNow() < until);
    }
    // Reopen the same persisted ZooKeeper database and same loopback port.
    zk = new ZooKeeperServer(zkDirectory.toFile(), zkDirectory.toFile(), 1000);
    zkFactory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", port), 100);
    zkFactory.startup(zk);
    int successor = nextActive(0);
    assertTrue(fs.getFileStatus(before).isDirectory());
    assertTrue(fs.getFileStatus(during).isDirectory());
    assertFalse(fs.exists(denied));
    assertTrue(fs.mkdirs(after));
    assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
  }

  @Test
  public void testCoordinatorOutageBaseline() throws Exception {
    testCoordinatorOutageKeepsWriterButBlocksReplacementUntilRecovery();
  }

  /** A fresh JVM: MiniDFSCluster's System.exit suppression is not inherited. */
  public static final class NameNodeProcess {
    public static void main(String[] arguments) throws Exception {
      if (!NameNode.class.desiredAssertionStatus()) {
        throw new IllegalStateException("Child NameNode assertions must be enabled");
      }
      System.out.println("NAMENODE_PROCESS_ASSERTIONS enabled=true");
      Configuration configuration = new Configuration(false);
      configuration.addResource(new Path(arguments[0]));
      NameNode node = NameNode.createNameNode(new String[0], configuration);
      node.join();
    }
  }

  private void launchNameNodeProcess() throws Exception {
    List<String> command = new ArrayList<>();
    command.add(System.getProperty("java.home") + "/bin/java");
    command.add("-Xmx256m");
    command.add("-ea");
    command.add("-Dhadoop.log.dir=" + processLogDirectory);
    command.add("-Dhadoop.log.file=namenode.log");
    // Carry only module-access flags, never agents or the parent JVM's heap.
    for (String argument : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
      if (argument.startsWith("--add-opens=") || argument.startsWith("--add-exports=")) {
        command.add(argument);
      }
    }
    command.add("-cp");
    command.add(System.getProperty("surefire.test.class.path",
        System.getProperty("java.class.path")));
    command.add(NameNodeProcess.class.getName());
    command.add(processConfiguration.toString());
    nameNodeProcess = new ProcessBuilder(command).redirectErrorStream(true)
        .redirectOutput(processLogDirectory.resolve("namenode-process-" + (++processLaunches)
        + ".log")
            .toFile()).start();
  }

  private DistributedFileSystem directOldProcessClient() throws IOException {
    return directOldProcessClient(conf);
  }

  private DistributedFileSystem directOldProcessClient(Configuration settings) throws IOException {
    return (DistributedFileSystem) FileSystem.newInstance(
        URI.create("hdfs://" + processAddress.getHostString() + ":" + processAddress.getPort()),
        settings);
  }

  private DistributedFileSystem isolatedSnapshotProcessClient() throws Exception {
    // Same user, new Subject: IPC ConnectionId keys on UGI identity. A new FS
    // alone can otherwise reuse the old process's pooled physical connection.
    org.apache.hadoop.security.UserGroupInformation isolated =
        org.apache.hadoop.security.UserGroupInformation.createRemoteUser(
            org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getUserName());
    return isolated.doAs((java.security.PrivilegedExceptionAction<DistributedFileSystem>)
        () -> directOldProcessClient());
  }

  @Test
  public void testLivePartitionProcessRequiresConfirmedFence() throws Exception {
    Path before = new Path("/live-partition-before");
    Path during = new Path("/live-partition-fence-blocked");
    Path after = new Path("/live-partition-after");
    assertTrue(fs.mkdirs(before));
    try (DistributedFileSystem old = directOldProcessClient()) {
      assertEquals(HAServiceState.ACTIVE, old.getClient().getNamenode().getHAServiceState());
      // The ZKFC uses zero-idle IPC. Check the control route with a live RPC.
      assertEquals(HAServiceState.ACTIVE, state(0));
      Process original = nameNodeProcess;
      long isolatedAt = Time.monotonicNow();
      controlPath.setAvailable(false); // Client and JN paths stay reachable.
      if (zkPath != null) {
        zkPath.setAvailable(false);
      }
      assertTrue(original.isAlive(), "Fault injection must not kill the old NN");
      GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
          .anyMatch(attempt -> !attempt.allowed), 20, 20000);
      long failedFenceAt = Time.monotonicNow();
      long until = Time.monotonicNow() + 1500;
      while (Time.monotonicNow() < until) {
        assertEquals(HAServiceState.STANDBY, state(1));
        assertEquals(HAServiceState.STANDBY, state(2));
        assertTrue(original.isAlive());
        Thread.sleep(50);
      }
      old.getClient().getNamenode().msync();
      assertTrue(old.getFileStatus(before).isDirectory());
      assertTrue(fs.mkdirs(during),
          "Existing writer still has its journal majority before fencing");
      LiveProcessFencer.ALLOW.set(true);
      int successor = nextActive(0);
      assertFalse(original.isAlive(), "Truthful process fence must complete before promotion");
      assertTrue(LiveProcessFencer.ATTEMPTS.stream().anyMatch(attempt -> attempt.allowed));
      long promotedAt = Time.monotonicNow();
      assertTrue(fs.getFileStatus(before).isDirectory());
      assertTrue(fs.getFileStatus(during).isDirectory());
      assertTrue(fs.mkdirs(after));
      assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
      controlPath.setAvailable(true);
      launchNameNodeProcess();
      LiveProcessFencer.child = nameNodeProcess;
      assertNotEquals(original.pid(), nameNodeProcess.pid());
      GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 20, 20000);
      assertEquals(HAServiceState.ACTIVE, state(successor));
      assertTrue(fs.getFileStatus(after).isDirectory());
      System.out.println("LIVE_PARTITION_CONFIRMED_FENCE oldPid=" + original.pid()
          + " failedFenceMs=" + (failedFenceAt - isolatedAt)
          + " promotedMs=" + (promotedAt - isolatedAt) + " successor=" + successor);
    }
  }

  @Test
  public void testLivePartitionProcessRequiresConfirmedFenceBaseline() throws Exception {
    testLivePartitionProcessRequiresConfirmedFence();
  }

  @Test
  public void testLivePartitionProcessFalseFenceNegativeControl() throws Exception {
    Path before = new Path("/false-fence-before");
    Path after = new Path("/false-fence-successor-only");
    assertTrue(fs.mkdirs(before));
    try (DistributedFileSystem old = directOldProcessClient()) {
      assertTrue(old.getFileStatus(before).isDirectory());
      controlPath.setAvailable(false);
      assertTrue(nameNodeProcess.isAlive());
      GenericTestUtils.waitFor(() -> !LiveProcessFencer.ATTEMPTS.isEmpty(), 20, 20000);
      LiveProcessFencer.lie =
          true; // Intentionally unsafe negative control, never a production fence.
      LiveProcessFencer.ALLOW.set(true);
      int successor = nextActive(0);
      assertTrue(nameNodeProcess.isAlive());
      assertEquals(HAServiceState.ACTIVE, old.getClient().getNamenode().getHAServiceState());
      assertTrue(cluster.getNameNodeRpc(successor).mkdirs(after.toString(),
          org.apache.hadoop.fs.permission.FsPermission.getDirDefault(), true));
      // No old-NN write: QJM fatal shutdown must not hide the stale read-only window.
      old.getClient().getNamenode().msync();
      assertNull(old.getClient().getNamenode().getFileInfo(after.toString()));
      try (DistributedFileSystem fresh = directOldProcessClient()) {
        fresh.getClient().getNamenode().msync();
        assertNull(fresh.getClient().getNamenode().getFileInfo(after.toString()));
      }
      assertTrue(nameNodeProcess.isAlive());
      System.out.println("LIVE_PARTITION_FALSE_FENCE_NEGATIVE_CONTROL oldAlive=true"
          + " oldRole=ACTIVE staleMsync=true successor=" + successor);
    }
  }

  @Test
  public void testLivePartitionProcessFalseFenceNegativeControlBaseline() throws Exception {
    testLivePartitionProcessFalseFenceNegativeControl();
  }

  private void healActiveSideZooKeeper(long oldSession) throws Exception {
    zkPath.setAvailable(true);
    GenericTestUtils.waitFor(() -> {
      long current = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
      return current > 0 && current != oldSession;
    }, 20, 20000);
    GenericTestUtils.waitFor(() -> controllers[0].controller.getElectorForTests()
        .getWantToBeInElection(), 20, 10000);
    assertEquals(HAServiceState.STANDBY, state(0));
  }

  @Test
  public void testLivePartitionZKProcessGracefulDemotion() throws Exception {
    Path before = new Path("/zk-path-cut-before");
    Path after = new Path("/zk-path-cut-after");
    assertTrue(fs.mkdirs(before));
    long session = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    assertTrue(session > 0);
    Process original = nameNodeProcess;
    try (DistributedFileSystem old = directOldProcessClient()) {
      assertEquals(HAServiceState.ACTIVE, old.getClient().getNamenode().getHAServiceState());
      assertTrue(zkPath.openSockets() > 0);
      long cutAt = Time.monotonicNow();
      zkPath.setAvailable(false); // No forced session expiry or controller stop.
      assertTrue(original.isAlive());
      int successor = nextActive(0);
      long takeoverMs = Time.monotonicNow() - cutAt;
      assertTrue(original.isAlive(), "Graceful demotion must not need to kill the old NN");
      assertEquals(HAServiceState.STANDBY, old.getClient().getNamenode().getHAServiceState());
      assertTrue(LiveProcessFencer.ATTEMPTS.isEmpty(),
          "Reachable demotion path must avoid hard fence");
      assertTrue(fs.getFileStatus(before).isDirectory());
      assertTrue(fs.mkdirs(after));
      assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
      healActiveSideZooKeeper(session);
      assertSame(original, nameNodeProcess);
      assertTrue(original.isAlive());
      assertEquals(HAServiceState.ACTIVE, state(successor));
      assertTrue(fs.getFileStatus(after).isDirectory());
      System.out.println("LIVE_PARTITION_ZK_ONLY oldPid=" + original.pid()
          + " takeoverMs=" + takeoverMs + " graceful=true hardFence=false sessionReplaced=true"
          + " oldSession=" + Long.toHexString(session) + " newSession="
          + Long.toHexString(ZKFCTestUtil.getSessionIdForTests(controllers[0].controller)));
    }
  }

  @Test
  public void testLivePartitionZKProcessGracefulDemotionBaseline() throws Exception {
    testLivePartitionZKProcessGracefulDemotion();
  }

  @Test
  public void testLivePartitionZKProcessConfirmedFence() throws Exception {
    long session = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    Process original = nameNodeProcess;
    testLivePartitionProcessRequiresConfirmedFence();
    assertFalse(original.isAlive());
    healActiveSideZooKeeper(session);
    int successor = nextActive(0);
    System.out.println("LIVE_PARTITION_ZK_AND_CONTROL oldPid=" + original.pid()
        + " confirmedFence=true successor=" + successor + " sessionReplaced=true"
        + " oldSession=" + Long.toHexString(session) + " newSession="
        + Long.toHexString(ZKFCTestUtil.getSessionIdForTests(controllers[0].controller)));
  }

  @Test
  public void testLivePartitionZKProcessConfirmedFenceBaseline() throws Exception {
    testLivePartitionZKProcessConfirmedFence();
  }

  private void healOldJournalPathsAndRestart(Process original) throws Exception {
    for (LoopbackPartitionProxy path : journalPaths) {
      path.holdResponses(false);
      path.holdRequests(false);
      path.setAvailable(true);
    }
    controlPath.setAvailable(true);
    launchNameNodeProcess();
    LiveProcessFencer.child = nameNodeProcess;
    assertNotEquals(original.pid(), nameNodeProcess.pid());
    GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 20, 20000);
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutStopsWriter() throws Exception {
    Path full = new Path("/selective-journal-ack-three");
    Path majority = new Path("/selective-journal-ack-two");
    Path uncertain = new Path("/selective-journal-no-ack");
    Path after = new Path("/selective-journal-successor");
    assertEquals(3, journalPaths.size());
    assertTrue(fs.mkdirs(full));
    Process original = nameNodeProcess;
    try (DistributedFileSystem old = directOldProcessClient()) {
      if (requestHoldFixture) {
        journalPaths.get(0).holdRequests(true);
      } else if (responseHoldFixture) {
        journalPaths.get(0).holdResponses(true);
      } else {
        journalPaths.get(0).setAvailable(false);
      }
      assertTrue(old.mkdirs(majority), "Old writer retains two of three journal RPC paths");
      assertTrue(original.isAlive());
      if (requestHoldFixture) {
        journalPaths.get(1).holdRequests(true);
      } else if (responseHoldFixture) {
        journalPaths.get(1).holdResponses(true);
      } else {
        journalPaths.get(1).setAvailable(false);
      }
      assertTrue(original.isAlive(), "Network cut itself must not terminate the child");
      old.getClient().getNamenode().msync();
      assertTrue(old.getFileStatus(full).isDirectory());
      assertThrows(IOException.class, () -> old.mkdirs(uncertain));
      assertTrue(original.waitFor(15, TimeUnit.SECONDS));
      assertEquals(1, original.exitValue(),
          "Native required-journal failure must terminate the child");
      if (requestHoldFixture) {
        assertTrue(journalPaths.get(0).heldRequestBytes() > 0);
        assertTrue(journalPaths.get(1).heldRequestBytes() > 0);
      }
      if (responseHoldFixture) {
        assertTrue(journalPaths.get(0).heldResponseBytes() > 0);
        assertTrue(journalPaths.get(1).heldResponseBytes() > 0);
      }
    }
    String childLog = Files.readString(processLogDirectory.resolve("namenode-process-1.log"));
    assertTrue(childLog.contains("flush failed for required journal"), childLog);
    assertFalse(ExitUtil.terminateCalled(), "The parent JVM must stay healthy");
    GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
        .anyMatch(attempt -> !attempt.allowed), 20, 15000);
    assertNotEquals(HAServiceState.ACTIVE, state(1));
    assertNotEquals(HAServiceState.ACTIVE, state(2));
    LiveProcessFencer.ALLOW.set(true);
    int successor = nextActive(0);
    // Old paths remain cut: the successor reaches the still-running JNs directly.
    assertTrue(fs.getFileStatus(full).isDirectory());
    assertTrue(fs.getFileStatus(majority).isDirectory());
    boolean recoveredUncertain = fs.exists(uncertain);
    assertTrue(fs.mkdirs(after));
    assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
    healOldJournalPathsAndRestart(original);
    assertEquals(HAServiceState.ACTIVE, state(successor));
    assertTrue(fs.getFileStatus(after).isDirectory());
    assertEquals(recoveredUncertain, fs.exists(uncertain));
    System.out.println("LIVE_PARTITION_JN_QUORUM oldPid=" + original.pid() + " exit=1"
        + " ackThree=true ackTwo=true uncertainRecovered=" + recoveredUncertain
        + " successorWritesWithOldPathsCut=true responseHeld=" + responseHoldFixture
        + " requestHeld=" + requestHoldFixture + " editsAsync="
        + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, true));
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutStopsWriterBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutStopsWriter() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutStopsWriterBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutResponseHeld() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutResponseHeldBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutResponseHeld() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutResponseHeldBaseline()
      throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  private void holdJournalDirection(LoopbackPartitionProxy path, boolean hold) {
    if (requestHoldFixture) {
      path.holdRequests(hold);
    } else {
      path.holdResponses(hold);
    }
  }

  private long heldJournalBytes(LoopbackPartitionProxy path) {
    return requestHoldFixture ? path.heldRequestBytes() : path.heldResponseBytes();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutDelayedResponses() throws Exception {
    Path before = new Path("/delayed-journal-before");
    Path delayed = new Path("/delayed-journal-write");
    assertTrue(fs.mkdirs(before));
    Process original = nameNodeProcess;
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try (DistributedFileSystem old = directOldProcessClient()) {
      // Warmed journal sessions: hold exactly one direction without closing TCP.
      assertTrue(journalPaths.get(0).openSockets() > 0);
      assertTrue(journalPaths.get(1).openSockets() > 0);
      long firstConnections = journalPaths.get(0).acceptedConnections();
      long secondConnections = journalPaths.get(1).acceptedConnections();
      holdJournalDirection(journalPaths.get(0), true);
      holdJournalDirection(journalPaths.get(1), true);
      long first = heldJournalBytes(journalPaths.get(0));
      long second = heldJournalBytes(journalPaths.get(1));
      Future<Boolean> pending = writer.submit(() -> old.mkdirs(delayed));
      GenericTestUtils.waitFor(() -> heldJournalBytes(journalPaths.get(0)) > first
          && heldJournalBytes(journalPaths.get(1)) > second, 10, 5000);
      assertFalse(pending.isDone(), "One journal ACK cannot complete a majority write");
      assertTrue(original.isAlive());
      // Release buffered bytes on the same connections before native QJM timeout.
      holdJournalDirection(journalPaths.get(0), false);
      holdJournalDirection(journalPaths.get(1), false);
      assertTrue(pending.get(15, TimeUnit.SECONDS));
      assertEquals(firstConnections, journalPaths.get(0).acceptedConnections());
      assertEquals(secondConnections, journalPaths.get(1).acceptedConnections());
      assertSame(original, nameNodeProcess);
      assertEquals(HAServiceState.ACTIVE, old.getClient().getNamenode().getHAServiceState());
      assertTrue(fs.getFileStatus(delayed).isDirectory());
      assertTrue(LiveProcessFencer.ATTEMPTS.isEmpty());
      assertFalse(ExitUtil.terminateCalled());
      System.out.println("LIVE_PARTITION_JN_DELAYED oldPid=" + original.pid()
          + " direction=" + (requestHoldFixture ? "request" : "response")
          + " bytesHeld=true sameConnections=true ackWaited=true sameProcess=true editsAsync="
          + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, true));
    } finally {
      for (LoopbackPartitionProxy path : journalPaths) {
        holdJournalDirection(path, false);
      }
      writer.shutdownNow();
      assertTrue(writer.awaitTermination(15, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutDelayedResponsesBaseline()
      throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutDelayedResponses() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutDelayedResponsesBaseline()
      throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutRequestHeld() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutRequestHeldBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutRequestHeld() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutRequestHeldBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutStopsWriter();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutDelayedRequests() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNProcessJournalQuorumCutDelayedRequestsBaseline() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutDelayedRequests() throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionJNSyncProcessJournalQuorumCutDelayedRequestsBaseline()
      throws Exception {
    testLivePartitionJNProcessJournalQuorumCutDelayedResponses();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutRequiresFence() throws Exception {
    Path before = new Path("/combined-zk-journal-before");
    Path after = new Path("/combined-zk-journal-after");
    assertTrue(fs.mkdirs(before));
    long session = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    Process original = nameNodeProcess;
    try (DistributedFileSystem old = directOldProcessClient()) {
      controlPath.setAvailable(false);
      journalPaths.get(0).setAvailable(false);
      journalPaths.get(1).setAvailable(false);
      zkPath.setAvailable(false);
      assertTrue(original.isAlive());
      // Read-only window: do not let a failed old write hide the need for fencing.
      old.getClient().getNamenode().msync();
      assertTrue(old.getFileStatus(before).isDirectory());
      GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
          .anyMatch(attempt -> !attempt.allowed), 20, 20000);
      assertTrue(original.isAlive());
      assertEquals(HAServiceState.ACTIVE, old.getClient().getNamenode().getHAServiceState());
      assertEquals(HAServiceState.STANDBY, state(1));
      assertEquals(HAServiceState.STANDBY, state(2));
      LiveProcessFencer.ALLOW.set(true);
      int successor = nextActive(0);
      assertFalse(original.isAlive());
      assertTrue(fs.getFileStatus(before).isDirectory());
      assertTrue(fs.mkdirs(after));
      assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
      healOldJournalPathsAndRestart(original);
      healActiveSideZooKeeper(session);
      assertEquals(HAServiceState.ACTIVE, state(successor));
      assertTrue(fs.getFileStatus(after).isDirectory());
      System.out.println("LIVE_PARTITION_ZK_JN_CONTROL oldPid=" + original.pid()
          + " aliveUntilFence=true successor=" + successor + " namespaceAckPreserved=true");
    }
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutRequiresFenceBaseline() throws Exception {
    testLivePartitionZKProcessJournalQuorumCutRequiresFence();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutLateEpochRequests() throws Exception {
    assertLateEpochOperation(false);
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertLateEpochOperation(boolean holdReplies) throws Exception {
    Path before = new Path("/late-epoch-acknowledged");
    Path uncertain = new Path("/late-epoch-unacknowledged");
    Path rejected = new Path("/late-epoch-new-old-writer-operation");
    Path after = new Path("/late-epoch-successor");
    Path continued = new Path("/late-epoch-after-release");
    assertTrue(fs.mkdirs(before));
    Process original = nameNodeProcess;
    long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    GenericTestUtils.waitFor(() -> {
      try {
        for (int i = 0; i < 3; i++) {
          if (qjm.getJournalCluster().getJournalNode(i)
              .getJournal(MiniQJMHACluster.NAMESERVICE).getLastWriterEpoch() <= 0) {
            return false;
          }
        }
        return true;
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 20, 5000);
    long[] oldEpochs = new long[3];
    for (int i = 0; i < 3; i++) {
      oldEpochs[i] = qjm.getJournalCluster().getJournalNode(i)
          .getJournal(MiniQJMHACluster.NAMESERVICE).getLastWriterEpoch();
      assertTrue(oldEpochs[i] > 0);
    }
    long baselineTxId = 0;
    if (holdReplies) {
      for (int i = 0; i < 3; i++) {
        baselineTxId = Math.max(baselineTxId, writtenJournalTxId(i));
      }
      final long boundary = baselineTxId;
      GenericTestUtils.waitFor(() -> writtenJournalTxId(0) == boundary
          && writtenJournalTxId(1) == boundary && writtenJournalTxId(2) == boundary,
          20, 5000);
    }
    long[] persistedTxIds = new long[3];
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try (DistributedFileSystem old = directOldProcessClient()) {
      // Hold exactly one direction on warmed old-writer connections, not JNs globally.
      long[] connections = new long[2];
      long[] held = new long[2];
      for (int i = 0; i < 2; i++) {
        assertTrue(journalPaths.get(i).openSockets() > 0);
        connections[i] = journalPaths.get(i).acceptedConnections();
        holdOldJournalDirection(journalPaths.get(i), holdReplies, true);
        held[i] = oldJournalHeldBytes(journalPaths.get(i), holdReplies);
      }
      Future<Boolean> pending = writer.submit(() -> old.mkdirs(uncertain));
      GenericTestUtils.waitFor(() -> oldJournalHeldBytes(journalPaths.get(0), holdReplies) > held[0]
          && oldJournalHeldBytes(journalPaths.get(1), holdReplies) > held[1], 10, 5000);
      assertFalse(pending.isDone(), "One journal cannot ACK a majority write");
      assertTrue(original.isAlive());
      if (holdReplies) {
        final long boundary = baselineTxId;
        GenericTestUtils.waitFor(() -> writtenJournalTxId(0) > boundary
            && writtenJournalTxId(1) > boundary && writtenJournalTxId(2) > boundary,
            20, 5000);
        for (int i = 0; i < 3; i++) {
          persistedTxIds[i] = writtenJournalTxId(i);
        }
      }
      controlPath.setAvailable(false);
      zkPath.setAvailable(false);
      GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
          .anyMatch(attempt -> !attempt.allowed), 20, 20000);
      assertTrue(original.isAlive());
      assertFalse(pending.isDone());
      // Deliberately false fencing is a negative control, never a valid HA contract.
      LiveProcessFencer.lie = true;
      LiveProcessFencer.ALLOW.set(true);
      int successor = nextActive(0);
      assertTrue(original.isAlive(), "Old process must survive promotion for this probe");
      // Direct successor RPC avoids the logical client's cached old active.
      org.apache.hadoop.hdfs.server.protocol.NamenodeProtocols active =
          cluster.getNameNodeRpc(successor);
      assertNotNull(active.getFileInfo(before.toString()));
      boolean recoveredUncertain = active.getFileInfo(uncertain.toString()) != null;
      if (holdReplies) {
        assertTrue(recoveredUncertain, "Successor must recover the already flushed operation");
      }
      assertTrue(active.mkdirs(after.toString(),
          org.apache.hadoop.fs.permission.FsPermission.getDirDefault(), true));
      GenericTestUtils.waitFor(() -> {
        try {
          for (int i = 0; i < 2; i++) {
            if (qjm.getJournalCluster().getJournalNode(i)
                .getJournal(MiniQJMHACluster.NAMESERVICE).getLastWriterEpoch() <= oldEpochs[i]) {
              return false;
            }
          }
          return true;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 20, 5000);
      long[] newEpochs = new long[3];
      for (int i = 0; i < 3; i++) {
        newEpochs[i] = qjm.getJournalCluster().getJournalNode(i)
            .getJournal(MiniQJMHACluster.NAMESERVICE).getLastWriterEpoch();
      }
      assertFalse(pending.isDone(), "Old caller must still wait before releasing stale requests");
      for (int i = 0; i < 2; i++) {
        assertEquals(connections[i], journalPaths.get(i).acceptedConnections());
        holdOldJournalDirection(journalPaths.get(i), holdReplies, false);
      }
      if (holdReplies) {
        assertTrue(pending.get(15, TimeUnit.SECONDS),
            "A valid old ACK remains valid after recovery, despite late delivery");
        assertTrue(original.isAlive());
        assertThrows(IOException.class, () -> old.mkdirs(rejected));
      } else {
        assertThrows(java.util.concurrent.ExecutionException.class,
            () -> pending.get(15, TimeUnit.SECONDS));
      }
      assertTrue(original.waitFor(15, TimeUnit.SECONDS));
      assertEquals(1, original.exitValue());
      String childLog = Files.readString(processLogDirectory.resolve("namenode-process-1.log"));
      assertTrue(childLog.contains("is less than the last promised epoch"),
          "Must observe native QJM epoch rejection, not merely a timeout");
      assertTrue(childLog.contains("flush failed for required journal"));
      assertFalse(ExitUtil.terminateCalled(), "Parent JVM must remain healthy");
      assertNotNull(active.getFileInfo(before.toString()));
      assertNotNull(active.getFileInfo(after.toString()));
      assertNull(active.getFileInfo(rejected.toString()));
      assertEquals(recoveredUncertain, active.getFileInfo(uncertain.toString()) != null,
          "Unacknowledged edit may recover, but late old requests must not change its presence");
      assertTrue(active.mkdirs(continued.toString(),
          org.apache.hadoop.fs.permission.FsPermission.getDirDefault(), true));
      assertNotNull(active.getFileInfo(continued.toString()));
      healOldJournalPathsAndRestart(original);
      healActiveSideZooKeeper(oldSession);
      assertEquals(HAServiceState.ACTIVE, state(successor));
      assertTrue(nameNodeProcess.isAlive());
      assertNotNull(active.getFileInfo(before.toString()));
      assertNotNull(active.getFileInfo(after.toString()));
      assertNull(active.getFileInfo(rejected.toString()));
      assertNotNull(active.getFileInfo(continued.toString()));
      assertEquals(recoveredUncertain, active.getFileInfo(uncertain.toString()) != null);
      System.out.println((holdReplies ? "LIVE_PARTITION_JN_LATE_RESPONSE"
          : "LIVE_PARTITION_JN_LATE_EPOCH") + " oldPid=" + original.pid()
          + " aliveThroughPromotion=true oldWriteAck=" + holdReplies
          + " newOldWriteAck=false exit=1 nativeEpochRejected=true"
          + " sameConnections=true acknowledgedPrefix=true rejoinedStandby=true "
          + "sessionReplaced=true"
          + " baselineTxId=" + baselineTxId
          + " persistedTxIds=" + java.util.Arrays.toString(persistedTxIds)
          + " oldEpochs=" + java.util.Arrays.toString(oldEpochs)
          + " newEpochs=" + java.util.Arrays.toString(newEpochs)
          + " uncertainRecovered=" + recoveredUncertain
          + " uncertainStable=true successorContinues=true falseFenceNegativeControl=true"
          + " readableStandbys=" + readableStandbys + " editsAsync="
          + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, true));
    } finally {
      for (LoopbackPartitionProxy path : journalPaths) {
        holdOldJournalDirection(path, holdReplies, false);
      }
      writer.shutdownNow();
      assertTrue(writer.awaitTermination(15, TimeUnit.SECONDS));
    }
  }

  private long writtenJournalTxId(int index) {
    return org.apache.hadoop.hdfs.qjournal.server.JournalTestUtil.getHighestWrittenTxId(
        qjm.getJournalCluster().getJournalNode(index).getJournal(MiniQJMHACluster.NAMESERVICE));
  }

  private static void holdOldJournalDirection(LoopbackPartitionProxy path,
      boolean replies, boolean hold) {
    if (replies) {
      path.holdResponses(hold);
    } else {
      path.holdRequests(hold);
    }
  }

  private static long oldJournalHeldBytes(LoopbackPartitionProxy path, boolean replies) {
    return replies ? path.heldResponseBytes() : path.heldRequestBytes();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutLateEpochResponses() throws Exception {
    assertLateEpochOperation(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutLateEpochResponsesBaseline()
      throws Exception {
    assertLateEpochOperation(true);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutLateEpochResponses() throws Exception {
    assertLateEpochOperation(true);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutLateEpochResponsesBaseline()
      throws Exception {
    assertLateEpochOperation(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutLateEpochRequestsBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutLateEpochRequests();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutLateEpochRequests() throws Exception {
    testLivePartitionZKProcessJournalQuorumCutLateEpochRequests();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutLateEpochRequestsBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutLateEpochRequests();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataConfirmedFence() throws Exception {
    Path before = new Path("/file-data-before-isolation");
    Path after = new Path("/file-data-after-fence");
    byte[] expected = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(271, 8703);
    awaitActiveFileDataStorage();
    try (org.apache.hadoop.fs.FSDataOutputStream output =
        fs.create(before, true, 4096, (short) 3, 4096)) {
      output.write(expected);
      ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
          java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
              SyncFlag.UPDATE_LENGTH));
      assertEquals(expected.length, fs.getFileStatus(before).getLen());
    }
    List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original =
        awaitFileDataReplicas(fs, before);
    assertEquals(3, original.size());
    org.apache.hadoop.fs.FileChecksum checksum = fs.getFileChecksum(before);
    assertFileDataReplicas(fs, before, expected, original);
    Process oldProcess = nameNodeProcess;
    long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
    try (DistributedFileSystem old = directOldProcessClient()) {
      controlPath.setAvailable(false);
      journalPaths.get(0).setAvailable(false);
      journalPaths.get(1).setAvailable(false);
      zkPath.setAvailable(false);
      assertTrue(oldProcess.isAlive());
      GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
          .anyMatch(attempt -> !attempt.allowed), 20, 20000);
      assertTrue(oldProcess.isAlive(), "A failed fence must preserve the live-old-NN probe");
      assertEquals(HAServiceState.STANDBY, state(1));
      assertEquals(HAServiceState.STANDBY, state(2));
      // Read-only interval: do not trigger journal fatal shutdown instead of fencing.
      assertFileDataReplicas(old, before, expected, original);
      assertEquals(checksum, old.getFileChecksum(before));
      LiveProcessFencer.ALLOW.set(true);
      int successor = nextActive(0);
      assertFalse(oldProcess.isAlive(), "Confirmed process death must precede takeover");
      awaitFileDataReplicas(fs, before);
      assertFileDataReplicas(fs, before, expected, original);
      assertEquals(checksum, fs.getFileChecksum(before));
      byte[] next = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(277, 1537);
      try (org.apache.hadoop.fs.FSDataOutputStream output =
          fs.create(after, true, 4096, (short) 3, 4096)) {
        output.write(next);
        output.hsync();
      }
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> successorBlocks =
          awaitFileDataReplicas(fs, after);
      assertFileDataReplicas(fs, after, next, successorBlocks);
      healOldJournalPathsAndRestart(oldProcess);
      healActiveSideZooKeeper(oldSession);
      assertEquals(HAServiceState.ACTIVE, state(successor));
      assertFileDataReplicas(fs, before, expected, original);
      assertFileDataReplicas(fs, after, next, successorBlocks);
      assertEquals(checksum, fs.getFileChecksum(before));
      assertFalse(ExitUtil.terminateCalled());
      System.out.println("LIVE_PARTITION_FILE_DATA oldPid=" + oldProcess.pid()
          + " aliveUntilConfirmedFence=true blocks=3 bytes=" + expected.length
          + " hsyncAndClose=true bytesVerified=true directAllReplicas=true checksumPreserved=true"
          + " blockIdsAndGenerationsPreserved=true rf=3 primaryReplicas=2 remoteReplicas=1"
          + " successorFileBytes=" + next.length + " rejoinedStandby=true sessionReplaced=true"
          + " recordedProfiles=" + readableStandbys + " editsAsync="
          + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, true));
    }
  }

  private void awaitActiveFileDataStorage() throws Exception {
    try (DistributedFileSystem active = directOldProcessClient()) {
      awaitFileDataStorage(active, 3);
    }
  }

  private static void awaitFileDataStorage(DistributedFileSystem active, int count)
      throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        org.apache.hadoop.hdfs.protocol.DatanodeInfo[] live = active.getClient().datanodeReport(
            org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType.LIVE);
        return live.length == count && java.util.Arrays.stream(live)
            .allMatch(dn -> dn.getNetworkLocation().matches("/rack[123]")
                && dn.getRemaining() > 1024 * 1024);
      } catch (IOException reconnecting) {
        return false;
      }
    }, 100, 30000);
  }

  private List<org.apache.hadoop.hdfs.protocol.LocatedBlock> awaitFileDataReplicas(
      DistributedFileSystem client, Path file) throws Exception {
    return awaitFileDataReplicas(client, file, false);
  }

  private List<org.apache.hadoop.hdfs.protocol.LocatedBlock> awaitFileDataReplicas(
      DistributedFileSystem client, Path file, boolean enforceGeography) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> blocks = client.getClient()
            .getLocatedBlocks(file.toString(), 0).getLocatedBlocks();
        return !blocks.isEmpty() && blocks.stream().allMatch(b -> b.getLocations().length == 3
            && (!enforceGeography
                || (java.util.Arrays.stream(b.getLocations())
                    .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count() == 2
                    && java.util.Arrays.stream(b.getLocations())
                        .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count() == 1)));
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 20000);
    return client.getClient().getLocatedBlocks(file.toString(), 0).getLocatedBlocks();
  }

  private void assertFileDataReplicas(DistributedFileSystem client, Path file, byte[] expected,
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original) throws Exception {
    assertFileDataReplicas(client, file, expected, original, true);
  }

  private void assertFileDataReplicas(DistributedFileSystem client, Path file, byte[] expected,
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original, boolean enforceGeography)
      throws Exception {
    assertArrayEquals(expected, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
    assertEquals(3, client.getFileStatus(file).getReplication());
    List<org.apache.hadoop.hdfs.protocol.LocatedBlock> actual = client.getClient()
        .getLocatedBlocks(file.toString(), 0).getLocatedBlocks();
    assertEquals(original.size(), actual.size());
    for (int i = 0; i < actual.size(); i++) {
      org.apache.hadoop.hdfs.protocol.LocatedBlock block = actual.get(i);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock saved = original.get(i).getBlock();
      assertEquals(saved.getBlockPoolId(), block.getBlock().getBlockPoolId());
      assertEquals(saved.getBlockId(), block.getBlock().getBlockId());
      assertEquals(saved.getGenerationStamp(), block.getBlock().getGenerationStamp());
      assertEquals(saved.getNumBytes(), block.getBlock().getNumBytes());
      assertEquals(original.get(i).getStartOffset(), block.getStartOffset());
      assertEquals(readableStandbys, block.isProfileMovementRequired());
      assertFalse(block.isCorrupt());
      assertEquals(3, block.getLocations().length);
      java.util.Set<String> uuids = java.util.Arrays.stream(block.getLocations())
          .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
          .collect(java.util.stream.Collectors.toSet());
      assertEquals(3, uuids.size());
      assertEquals(java.util.Arrays.stream(original.get(i).getLocations())
          .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
          .collect(java.util.stream.Collectors.toSet()), uuids);
      if (enforceGeography) {
        assertEquals(2, java.util.Arrays.stream(block.getLocations())
            .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count());
        assertEquals(1, java.util.Arrays.stream(block.getLocations())
            .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count());
      }
      int offset = Math.toIntExact(block.getStartOffset());
      byte[] part = java.util.Arrays.copyOfRange(expected, offset,
          offset + Math.toIntExact(block.getBlockSize()));
      int checked = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        if (!uuids.contains(dn.getDatanodeId().getDatanodeUuid())) {
          continue;
        }
        checked++;
        org.apache.hadoop.hdfs.protocol.Block stored = dn.getFSDataset()
            .getStoredBlock(saved.getBlockPoolId(), saved.getBlockId());
        assertNotNull(stored);
        assertEquals(saved.getGenerationStamp(), stored.getGenerationStamp());
        assertEquals(saved.getNumBytes(), stored.getNumBytes());
        assertTrue(dn.getFSDataset().isValidBlock(saved));
        try (java.io.InputStream input = dn.getFSDataset().getBlockInputStream(saved, 0)) {
          assertArrayEquals(part, input.readAllBytes());
        }
      }
      assertEquals(3, checked);
    }
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataConfirmedFenceBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataConfirmedFence();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataConfirmedFence()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataConfirmedFence();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataConfirmedFenceBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataConfirmedFence();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataLeaseRecovery() throws Exception {
    Path file = new Path("/open-file-through-fence");
    byte[] prefix = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(281, 8703);
    byte[] tail = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(283, 1537);
    awaitActiveFileDataStorage();
    try (DistributedFileSystem writer = directOldProcessClient()) {
      org.apache.hadoop.fs.FSDataOutputStream output =
          writer.create(file, true, 4096, (short) 3, 4096);
      try {
        output.write(prefix);
        ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
            java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                SyncFlag.UPDATE_LENGTH));
        assertEquals(prefix.length, writer.getFileStatus(file).getLen());
        assertTrue(writer.getClient().getLocatedBlocks(file.toString(), 0).isUnderConstruction());
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original =
            awaitFileDataReplicas(writer, file);
        assertEquals(3, original.size());
        assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer, file));
        Process oldProcess = nameNodeProcess;
        long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
        controlPath.setAvailable(false);
        journalPaths.get(0).setAvailable(false);
        journalPaths.get(1).setAvailable(false);
        zkPath.setAvailable(false);
        GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
            .anyMatch(attempt -> !attempt.allowed), 20, 20000);
        assertTrue(oldProcess.isAlive());
        assertEquals(HAServiceState.STANDBY, state(1));
        assertEquals(HAServiceState.STANDBY, state(2));
        assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer, file));
        LiveProcessFencer.ALLOW.set(true);
        int successor = nextActive(0);
        assertFalse(oldProcess.isAlive());
        // End only the writer stream, without sending completeFile to the successor.
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(
            (org.apache.hadoop.hdfs.DFSOutputStream) output.getWrappedStream());
        java.net.InetSocketAddress address = cluster.getNameNode(successor).getNameNodeAddress();
        try (DistributedFileSystem recovery = (DistributedFileSystem) FileSystem.newInstance(
            URI.create("hdfs://" + address.getHostString() + ":" + address.getPort()), conf)) {
          assertTrue(recovery.getClient().getLocatedBlocks(file.toString(),
              0).isUnderConstruction());
          GenericTestUtils.waitFor(() -> {
            try {
              return recovery.recoverLease(file);
            } catch (IOException failure) {
              throw new RuntimeException(failure);
            }
          }, 100, 30000);
          assertTrue(recovery.isFileClosed(file));
          List<org.apache.hadoop.hdfs.protocol.LocatedBlock> recovered =
              awaitFileDataReplicas(recovery, file);
          assertFileDataGenerationAdvance(original, recovered);
          for (int i = 0; i < original.size(); i++) {
            assertEquals(original.get(i).getBlockSize(), recovered.get(i).getBlockSize());
          }
          assertFileDataReplicas(recovery, file, prefix, recovered);
          try (org.apache.hadoop.fs.FSDataOutputStream append = recovery.append(file)) {
            append.write(tail);
            ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) append).hsync(
                java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                    SyncFlag.UPDATE_LENGTH));
          }
          byte[] expected = new byte[prefix.length + tail.length];
          System.arraycopy(prefix, 0, expected, 0, prefix.length);
          System.arraycopy(tail, 0, expected, prefix.length, tail.length);
          List<org.apache.hadoop.hdfs.protocol.LocatedBlock> appended =
              awaitFileDataReplicas(recovery, file);
          assertFileDataGenerationAdvance(recovered, appended);
          assertFileDataReplicas(recovery, file, expected, appended);
          org.apache.hadoop.fs.FileChecksum checksum = recovery.getFileChecksum(file);
          healOldJournalPathsAndRestart(oldProcess);
          healActiveSideZooKeeper(oldSession);
          assertEquals(HAServiceState.ACTIVE, state(successor));
          assertFileDataReplicas(recovery, file, expected, appended);
          assertEquals(checksum, recovery.getFileChecksum(file));
          assertFalse(ExitUtil.terminateCalled());
          System.out.println("LIVE_PARTITION_FILE_LEASE oldPid=" + oldProcess.pid()
              + " aliveUntilConfirmedFence=true prefixBytes=" + prefix.length
              + " openBeforeFence=true hsyncUpdateLength=true recoverLease=true"
              + " oldLastGS=" + original.get(2).getBlock().getGenerationStamp()
              + " recoveredLastGS=" + recovered.get(2).getBlock().getGenerationStamp()
              + " appendedLastGS=" + appended.get(2).getBlock().getGenerationStamp()
              + " closedBlockGsPreserved=true idsPreserved=true directAllReplicas=true"
              + " bytesVerified=true rf=3 primaryReplicas=2 remoteReplicas=1"
              + " appendBytes=" + tail.length + " checksumStableAfterHeal=true"
              + " rejoinedStandby=true sessionReplaced=true recordedProfiles=" + readableStandbys
              + " editsAsync=" + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING,
                  true));
        }
      } finally {
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(
            (org.apache.hadoop.hdfs.DFSOutputStream) output.getWrappedStream());
      }
    }
  }

  private static void assertFileDataGenerationAdvance(
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> before,
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> after) {
    assertEquals(before.size(), after.size());
    for (int i = 0; i < before.size(); i++) {
      org.apache.hadoop.hdfs.protocol.ExtendedBlock old = before.get(i).getBlock();
      org.apache.hadoop.hdfs.protocol.ExtendedBlock current = after.get(i).getBlock();
      assertEquals(old.getBlockPoolId(), current.getBlockPoolId());
      assertEquals(old.getBlockId(), current.getBlockId());
      assertEquals(before.get(i).getStartOffset(), after.get(i).getStartOffset());
      if (i + 1 == before.size()) {
        assertTrue(current.getGenerationStamp() > old.getGenerationStamp());
      } else {
        assertEquals(old.getGenerationStamp(), current.getGenerationStamp());
      }
      assertEquals(java.util.Arrays.stream(before.get(i).getLocations())
          .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
          .collect(java.util.stream.Collectors.toSet()),
          java.util.Arrays.stream(after.get(i).getLocations())
              .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
              .collect(java.util.stream.Collectors.toSet()));
    }
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataLeaseRecoveryBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataLeaseRecovery();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataLeaseRecovery()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataLeaseRecovery();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataLeaseRecoveryBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataLeaseRecovery();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataWriterContinues() throws Exception {
    Path file = new Path("/same-writer-through-fence");
    byte[] prefix = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(293, 8703);
    byte[] tail = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(307, 4096);
    awaitActiveFileDataStorage();
    try (DistributedFileSystem writer = reader(conf)) {
      String owner = writer.getClient().getClientName();
      org.apache.hadoop.fs.FSDataOutputStream output =
          writer.create(file, true, 4096, (short) 3, 4096);
      try {
        output.write(prefix);
        ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
            java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                SyncFlag.UPDATE_LENGTH));
        assertEquals(prefix.length, writer.getFileStatus(file).getLen());
        assertTrue(writer.getClient().getLocatedBlocks(file.toString(), 0).isUnderConstruction());
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original =
            awaitFileDataReplicas(writer, file);
        assertEquals(3, original.size());
        Process oldProcess = nameNodeProcess;
        long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
        try (DistributedFileSystem old = directOldProcessClient()) {
          controlPath.setAvailable(false);
          journalPaths.get(0).setAvailable(false);
          journalPaths.get(1).setAvailable(false);
          zkPath.setAvailable(false);
          GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
              .anyMatch(attempt -> !attempt.allowed), 20, 20000);
          assertTrue(oldProcess.isAlive());
          assertEquals(HAServiceState.STANDBY, state(1));
          assertEquals(HAServiceState.STANDBY, state(2));
          assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(old, file));
          LiveProcessFencer.ALLOW.set(true);
          int successor = nextActive(0);
          assertFalse(oldProcess.isAlive());
          // Reuse this exact output stream and lease owner, crossing a block boundary.
          output.write(tail);
          ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
              java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                  SyncFlag.UPDATE_LENGTH));
          assertEquals(prefix.length + tail.length, writer.getFileStatus(file).getLen());
          assertTrue(writer.getClient().getLocatedBlocks(file.toString(), 0).isUnderConstruction());
          output.close();
          assertEquals(owner, writer.getClient().getClientName());
          assertTrue(writer.isFileClosed(file));
          byte[] expected = new byte[prefix.length + tail.length];
          System.arraycopy(prefix, 0, expected, 0, prefix.length);
          System.arraycopy(tail, 0, expected, prefix.length, tail.length);
          List<org.apache.hadoop.hdfs.protocol.LocatedBlock> continued =
              awaitFileDataReplicas(writer, file);
          assertEquals(4, continued.size());
          for (int i = 0; i < original.size(); i++) {
            org.apache.hadoop.hdfs.protocol.ExtendedBlock saved = original.get(i).getBlock();
            org.apache.hadoop.hdfs.protocol.ExtendedBlock current = continued.get(i).getBlock();
            assertEquals(saved.getBlockPoolId(), current.getBlockPoolId());
            assertEquals(saved.getBlockId(), current.getBlockId());
            assertEquals(saved.getGenerationStamp(), current.getGenerationStamp());
            assertEquals(original.get(i).getStartOffset(), continued.get(i).getStartOffset());
            assertEquals(4096, current.getNumBytes());
            assertEquals(java.util.Arrays.stream(original.get(i).getLocations())
                .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
                .collect(java.util.stream.Collectors.toSet()),
                java.util.Arrays.stream(continued.get(i).getLocations())
                    .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
                    .collect(java.util.stream.Collectors.toSet()));
          }
          long newId = continued.get(3).getBlock().getBlockId();
          assertTrue(original.stream().noneMatch(b -> b.getBlock().getBlockId() == newId));
          assertEquals(12288, continued.get(3).getStartOffset());
          assertEquals(511, continued.get(3).getBlockSize());
          assertFileDataReplicas(writer, file, expected, continued);
          org.apache.hadoop.fs.FileChecksum checksum = writer.getFileChecksum(file);
          healOldJournalPathsAndRestart(oldProcess);
          healActiveSideZooKeeper(oldSession);
          assertEquals(HAServiceState.ACTIVE, state(successor));
          assertFileDataReplicas(writer, file, expected, continued);
          assertEquals(checksum, writer.getFileChecksum(file));
          assertFalse(ExitUtil.terminateCalled());
          System.out.println("LIVE_PARTITION_FILE_CONTINUE oldPid=" + oldProcess.pid()
              + " aliveUntilConfirmedFence=true sameClient=true sameStream=true"
              + " prefixBytes=" + prefix.length + " additionalBytes=" + tail.length
              + " beforeBlocks=3 afterBlocks=4 newBlockAfterPromotion=true"
              + " originalIdsGsAndUuidsPreserved=true hsyncUpdateLengthAndClose=true"
              + " bytesVerified=true directAllReplicas=true rf=3 primaryReplicas=2 remoteReplicas=1"
              + " noLeaseRecovery=true checksumStableAfterHeal=true"
              + " rejoinedStandby=true sessionReplaced=true recordedProfiles=" + readableStandbys
              + " editsAsync=" + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING,
                  true));
        }
      } finally {
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(
            (org.apache.hadoop.hdfs.DFSOutputStream) output.getWrappedStream());
      }
    }
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataWriterContinuesBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataWriterContinues();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataWriterContinues()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataWriterContinues();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataWriterContinuesBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataWriterContinues();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecovery()
      throws Exception {
    assertFileDataPipelineRecovery(false);
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertFileDataPipelineRecovery(boolean staleRejoin) throws Exception {
    Path file = new Path("/pipeline-replacement-through-fence");
    byte[] prefix = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(311, 511);
    byte[] tail = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(313, 1537);
    awaitActiveFileDataStorage();
    try (DistributedFileSystem writer = reader(conf)) {
      org.apache.hadoop.fs.FSDataOutputStream output =
          writer.create(file, true, 4096, (short) 3, 4096);
      org.apache.hadoop.hdfs.DFSOutputStream stream =
          (org.apache.hadoop.hdfs.DFSOutputStream) output.getWrappedStream();
      try {
        output.write(prefix);
        ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
            java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                SyncFlag.UPDATE_LENGTH));
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original =
            awaitFileDataReplicas(writer, file);
        assertEquals(1, original.size());
        org.apache.hadoop.hdfs.protocol.ExtendedBlock saved = original.get(0).getBlock();
        org.apache.hadoop.hdfs.protocol.DatanodeInfo failed =
            java.util.Arrays.stream(original.get(0).getLocations())
                .filter(dn -> dn.getNetworkLocation().equals("/rack3")).findFirst().orElseThrow();
        java.util.Set<String> initial = java.util.Arrays.stream(stream.getPipeline())
            .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
            .collect(java.util.stream.Collectors.toSet());
        assertEquals(3, initial.size());
        assertTrue(initial.contains(failed.getDatanodeUuid()));
        cluster.startDataNodes(new Configuration(cluster.getConfiguration(1)), 3, true, null,
            new String[]{"/rack1", "/rack2", "/rack3"},
            new String[]{"storage-dn3", "storage-dn4", "storage-dn5"}, null, false);
        Process oldProcess = nameNodeProcess;
        long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
        try (DistributedFileSystem old = directOldProcessClient()) {
          awaitFileDataStorage(old, 6);
          controlPath.setAvailable(false);
          journalPaths.get(0).setAvailable(false);
          journalPaths.get(1).setAvailable(false);
          zkPath.setAvailable(false);
          GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
              .anyMatch(attempt -> !attempt.allowed), 20, 20000);
          assertTrue(oldProcess.isAlive());
          assertEquals(HAServiceState.STANDBY, state(1));
          assertEquals(HAServiceState.STANDBY, state(2));
          assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(old, file));
          LiveProcessFencer.ALLOW.set(true);
          int successor = nextActive(0);
          assertFalse(oldProcess.isAlive());
          InetSocketAddress address = cluster.getNameNode(successor).getNameNodeAddress();
          try (DistributedFileSystem active = (DistributedFileSystem) FileSystem.newInstance(
              URI.create("hdfs://" + address.getHostString() + ":" + address.getPort()), conf)) {
            awaitFileDataStorage(active, 6);
          }
          org.apache.hadoop.hdfs.server.datanode.DataNode failedNode = cluster.getDataNodes()
              .stream().filter(dn -> dn.getDatanodeId().getDatanodeUuid()
                  .equals(failed.getDatanodeUuid())).findFirst().orElseThrow();
          java.util.List<java.nio.file.Path> stalePaths = new ArrayList<>();
          if (staleRejoin) {
            org.apache.hadoop.hdfs.server.datanode.ReplicaInfo stale =
                org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                    fetchReplicaInfo(failedNode.getFSDataset(), saved.getBlockPoolId(),
                        saved.getBlockId());
            assertNotNull(stale);
            assertEquals(saved.getGenerationStamp(), stale.getGenerationStamp());
            assertEquals(prefix.length, stale.getNumBytes());
            stalePaths.add(java.nio.file.Paths.get(stale.getBlockURI()));
            stalePaths.add(java.nio.file.Paths.get(stale.getMetadataURI()));
            assertArrayEquals(prefix, Files.readAllBytes(stalePaths.get(0)));
            assertTrue(Files.exists(stalePaths.get(1)));
          }
          MiniDFSCluster.DataNodeProperties stopped = cluster.stopDataNode(failed.getXferAddr());
          assertNotNull(stopped);
          output.write(tail);
          ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
              java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                  SyncFlag.UPDATE_LENGTH));
          java.util.Set<String> pipeline = java.util.Arrays.stream(stream.getPipeline())
              .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
              .collect(java.util.stream.Collectors.toSet());
          assertEquals(3, pipeline.size());
          assertFalse(pipeline.contains(failed.getDatanodeUuid()));
          assertEquals(2, initial.stream().filter(pipeline::contains).count());
          assertEquals(1, pipeline.stream().filter(id -> !initial.contains(id)).count());
          long primary = java.util.Arrays.stream(stream.getPipeline())
              .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count();
          long remote = java.util.Arrays.stream(stream.getPipeline())
              .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count();
          if (readableStandbys) {
            assertEquals(2, primary);
            assertEquals(1, remote);
          }
          output.close();
          byte[] expected = new byte[prefix.length + tail.length];
          System.arraycopy(prefix, 0, expected, 0, prefix.length);
          System.arraycopy(tail, 0, expected, prefix.length, tail.length);
          List<org.apache.hadoop.hdfs.protocol.LocatedBlock> recovered =
              awaitFileDataReplicas(writer, file);
          assertEquals(1, recovered.size());
          org.apache.hadoop.hdfs.protocol.ExtendedBlock current = recovered.get(0).getBlock();
          assertEquals(saved.getBlockPoolId(), current.getBlockPoolId());
          assertEquals(saved.getBlockId(), current.getBlockId());
          assertTrue(current.getGenerationStamp() > saved.getGenerationStamp());
          assertEquals(expected.length, current.getNumBytes());
          assertEquals(pipeline, java.util.Arrays.stream(recovered.get(0).getLocations())
              .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getDatanodeUuid)
              .collect(java.util.stream.Collectors.toSet()));
          assertFileDataReplicas(writer, file, expected, recovered, readableStandbys);
          org.apache.hadoop.fs.FileChecksum checksum = writer.getFileChecksum(file);
          if (staleRejoin) {
            assertArrayEquals(prefix, Files.readAllBytes(stalePaths.get(0)));
            assertTrue(Files.exists(stalePaths.get(1)));
            assertTrue(cluster.restartDataNode(stopped, true));
            org.apache.hadoop.hdfs.server.datanode.DataNode rejoined =
                cluster.getDataNodes().get(cluster.getDataNodes().size() - 1);
            assertNotSame(failedNode, rejoined);
            GenericTestUtils.waitFor(() -> rejoined.getDatanodeId() != null, 50, 15000);
            assertEquals(failed.getDatanodeUuid(), rejoined.getDatanodeId().getDatanodeUuid());
            assertEquals(failed.getXferAddr(), rejoined.getDatanodeId().getXferAddr());
            try (DistributedFileSystem active = (DistributedFileSystem) FileSystem.newInstance(
                URI.create("hdfs://" + address.getHostString() + ":" + address.getPort()), conf)) {
              awaitFileDataStorage(active, 6);
            }
            GenericTestUtils.waitFor(() -> {
              org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                  computeInvalidationWork(cluster.getNamesystem(successor).getBlockManager());
              try {
                return noFileDataReplicaFiles(rejoined, saved);
              } catch (IOException failure) {
                throw new RuntimeException(failure);
              }
            }, 100, 30000);
            for (java.nio.file.Path stalePath : stalePaths) {
              assertFalse(Files.exists(stalePath));
            }
            assertFileDataReplicas(writer, file, expected, recovered, readableStandbys);
            assertEquals(checksum, writer.getFileChecksum(file));
          }
          healOldJournalPathsAndRestart(oldProcess);
          healActiveSideZooKeeper(oldSession);
          assertEquals(HAServiceState.ACTIVE, state(successor));
          assertFileDataReplicas(writer, file, expected, recovered, readableStandbys);
          assertEquals(checksum, writer.getFileChecksum(file));
          assertFalse(ExitUtil.terminateCalled());
          System.out.println((staleRejoin ? "LIVE_PARTITION_FILE_STALE_DN"
              : "LIVE_PARTITION_FILE_PIPELINE") + " oldPid=" + oldProcess.pid()
              + " aliveUntilConfirmedFence=true sameStream=true failedRemoteDn=true"
              + " initialDn=3 availableWithSpares=6 activePipeline=3 retained=2 replacement=1"
              + " oldGS=" + saved.getGenerationStamp() + " newGS=" + current.getGenerationStamp()
              + " prefixBytes=" + prefix.length + " additionalBytes=" + tail.length
              + " bytesVerified=true directAllPipelineReplicas=true rf=3"
              + " primaryReplicas=" + primary + " remoteReplicas=" + remote
              + " staleDnRejoined=" + staleRejoin + " staleMapAndDiskClean=" + staleRejoin
              + " currentPipelineUuidsPreserved=true noLeaseRecovery=true "
              + "checksumStableAfterHeal=true"
              + " rejoinedStandby=true sessionReplaced=true recordedProfiles=" + readableStandbys
              + " editsAsync=" + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING,
                  true));
        }
      } finally {
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(stream);
      }
    }
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecovery();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecovery()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecovery();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecovery();
  }

  private static boolean noFileDataReplicaFiles(
      org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      org.apache.hadoop.hdfs.protocol.ExtendedBlock block) throws IOException {
    if (org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
        fetchReplicaInfo(dn.getFSDataset(), block.getBlockPoolId(), block.getBlockId()) != null) {
      return false;
    }
    String name = block.getLocalBlock().getBlockName();
    try (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences volumes =
        dn.getFSDataset().getFsVolumeReferences()) {
      for (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi volume : volumes) {
        try (java.util.stream.Stream<java.nio.file.Path> paths =
            Files.walk(java.nio.file.Paths.get(volume.getBaseURI()))) {
          if (paths.anyMatch(path -> path.getFileName().toString().equals(name)
              || path.getFileName().toString().startsWith(name + "_"))) {
            return false;
          }
        }
      }
    }
    return true;
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryStaleRejoin()
      throws Exception {
    assertFileDataPipelineRecovery(true);
  }

  @Test
  // The fixture selects failure stages using the descriptive test method name.
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryStaleRejoinBaseline()
      throws Exception {
    assertFileDataPipelineRecovery(true);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryStaleRejoin()
      throws Exception {
    assertFileDataPipelineRecovery(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryStaleRejoinBaseline()
      throws Exception {
    assertFileDataPipelineRecovery(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpare()
      throws Exception {
    assertNoRemoteSpareRecovery(false);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryCleanupFailover()
      throws Exception {
    assertNoRemoteSpareRecovery(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryCleanupFailover()
      throws Exception {
    assertNoRemoteSpareRecovery(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryLostRecoveryReply()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryLostRecoveryReply()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryLateRecoveryReport()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryLateRecoveryReport()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryLateRecoveryReportFailover()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true, true, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryLateRecoveryReportFailover()
      throws Exception {
    assertNoRemoteSpareRecovery(false, true, true, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryCleanupProcessCrash()
      throws Exception {
    assertCleanupProcessCrash();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryCleanupProcessCrash()
      throws Exception {
    assertCleanupProcessCrash();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryCleanupCheckpointCrash()
      throws Exception {
    assertCleanupCheckpointCrash();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryCleanupCheckpointCrash()
      throws Exception {
    assertCleanupCheckpointCrash();
  }

  private void assertCleanupCheckpointCrash() throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.crashDuringCleanup = true;
    faults.checkpointBeforeCrash = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void promoteCleanupNameNode(int index) throws Exception {
    GenericTestUtils.waitFor(() -> ZKFCTestUtil
        .getHealthStateForTests(controllers[index].controller)
        == HealthMonitor.State.SERVICE_HEALTHY, 20, 10000);
    if (state(index) == HAServiceState.ACTIVE) {
      System.out.println("CLEANUP_PROMOTION_ALREADY_ACTIVE target=" + index + " adminCalls=0");
      return;
    }
    Configuration serviceConf = controllers[index].serviceRpcConf;
    assertEquals(0, serviceConf.getInt(
        CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, -1));
    ZKFCProtocol admin = controllers[index].controller.getLocalTarget()
        .getZKFCProxy(serviceConf, 15000);
    System.out.println("CLEANUP_PROMOTION_BEGIN target=" + index
        + " adminCalls=1 fixtureServiceIdleMillis=0");
    try {
      // One administrative call only: all errors propagate to the test.
      // Crash takeover still uses the normal ZKFC election without this helper.
      admin.gracefulFailover();
      waitForActive(index);
      System.out.println("CLEANUP_PROMOTION_FIRST_ATTEMPT target=" + index
          + " adminCalls=1 roleVerifiedSeparately=true");
    } finally {
      RPC.stopProxy(admin);
    }
  }

  private java.nio.file.Path newestProcessImage() throws IOException {
    java.nio.file.Path newest = null;
    for (String directory : cluster.getConfiguration(0)
        .getTrimmedStringCollection(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY)) {
      java.net.URI uri = java.net.URI.create(directory);
      java.nio.file.Path current = (uri.getScheme() == null
          ? java.nio.file.Paths.get(directory) : java.nio.file.Paths.get(uri)).resolve("current");
      try (java.util.stream.Stream<java.nio.file.Path> files = Files.list(current)) {
        for (java.nio.file.Path image : files.filter(path -> path.getFileName().toString()
            .matches("fsimage_[0-9]+")).collect(java.util.stream.Collectors.toList())) {
          if (newest == null || imageTxId(image) > imageTxId(newest)) {
            newest = image;
          }
        }
      }
    }
    assertNotNull(newest, "The external NameNode must have a persisted image");
    return newest;
  }

  private static long imageTxId(java.nio.file.Path image) {
    return Long.parseLong(image.getFileName().toString().substring("fsimage_".length()));
  }

  private void assertCleanupProcessCrash() throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.crashDuringCleanup = true;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeout()
      throws Exception {
    assertRecoveryResponseTimeout(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeout()
      throws Exception {
    assertRecoveryResponseTimeout(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeoutLateReport()
      throws Exception {
    assertRecoveryResponseTimeout(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeoutLateReport()
      throws Exception {
    assertRecoveryResponseTimeout(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDuplicateUpdate()
      throws Exception {
    assertRecoveryDuplicateUpdate(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDuplicateUpdate()
      throws Exception {
    assertRecoveryDuplicateUpdate(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDuplicateUpdateLateReport()
      throws Exception {
    assertRecoveryDuplicateUpdate(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDuplicateUpdateLateReport()
      throws Exception {
    assertRecoveryDuplicateUpdate(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckHeld()
      throws Exception {
    assertDeletionAckHeld(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckHeld()
      throws Exception {
    assertDeletionAckHeld(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckHeldFailover()
      throws Exception {
    assertDeletionAckHeld(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckHeldFailover()
      throws Exception {
    assertDeletionAckHeld(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckLost()
      throws Exception {
    assertDeletionAckLost(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckLost()
      throws Exception {
    assertDeletionAckLost(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckLostFailover()
      throws Exception {
    assertDeletionAckLost(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckLostFailover()
      throws Exception {
    assertDeletionAckLost(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckRestart()
      throws Exception {
    assertDeletionAckRestart(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckRestart()
      throws Exception {
    assertDeletionAckRestart(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckRestartFailover()
      throws Exception {
    assertDeletionAckRestart(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckRestartFailover()
      throws Exception {
    assertDeletionAckRestart(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckPeriodic()
      throws Exception {
    assertDeletionAckPeriodic(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckPeriodic()
      throws Exception {
    assertDeletionAckPeriodic(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckPeriodicFailover()
      throws Exception {
    assertDeletionAckPeriodic(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDeletionAckPeriodicFailover()
      throws Exception {
    assertDeletionAckPeriodic(true);
  }

  private void assertDeletionAckPeriodic(boolean failoverAfterDelete) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.holdDeletionAck = true;
    faults.permanentAckLoss = true;
    faults.periodicAckReport = true;
    faults.failoverAfterDelete = failoverAfterDelete;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertDeletionAckRestart(boolean failoverAfterDelete) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.holdDeletionAck = true;
    faults.restartAfterDelete = true;
    faults.failoverAfterDelete = failoverAfterDelete;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertDeletionAckLost(boolean failoverAfterDelete) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.holdDeletionAck = true;
    faults.permanentAckLoss = true;
    faults.failoverAfterDelete = failoverAfterDelete;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertDeletionAckHeld(boolean failoverAfterDelete) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(true, false, false, false);
    faults.holdDeletionAck = true;
    faults.failoverAfterDelete = failoverAfterDelete;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertRecoveryDuplicateUpdate(boolean lateReport) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, true, lateReport, false);
    faults.holdRecoveryResponse = true;
    faults.duplicateUpdate = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertRecoveryResponseTimeout(boolean lateReport) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, true, lateReport, false);
    faults.holdRecoveryResponse = true;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeoutFailover()
      throws Exception {
    assertRecoveryResponseFailover(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryResponseTimeoutFailover()
      throws Exception {
    assertRecoveryResponseFailover(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryResponseLateSuccessFailover()
      throws Exception {
    assertRecoveryResponseFailover(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryResponseLateSuccessFailover()
      throws Exception {
    assertRecoveryResponseFailover(true);
  }

  private void assertRecoveryResponseFailover(boolean lateSuccess) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, true, false, false);
    faults.holdRecoveryResponse = true;
    faults.roleChangeWhileHeld = true;
    faults.releaseOldSuccess = lateSuccess;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryRequestTimeout()
      throws Exception {
    assertRecoveryRequestLoss(false);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryRequestTimeout()
      throws Exception {
    assertRecoveryRequestLoss(false);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryRequestRelease()
      throws Exception {
    assertRecoveryRequestLoss(true);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryRequestRelease()
      throws Exception {
    assertRecoveryRequestLoss(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryRequestLateFailover()
      throws Exception {
    assertRecoveryRequestLateFailover();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryRequestLateFailover()
      throws Exception {
    assertRecoveryRequestLateFailover();
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryRequestRurFailover()
      throws Exception {
    assertRecoveryRequestRurFailover();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryRequestRurFailover()
      throws Exception {
    assertRecoveryRequestRurFailover();
  }

  private void assertRecoveryRequestRurFailover() throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.holdRecoveryRequest = true;
    faults.roleChangeWhileHeld = true;
    faults.holdNewRecoveryInit = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertRecoveryRequestLateFailover() throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.holdRecoveryRequest = true;
    faults.roleChangeWhileHeld = true;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryConcurrentUpdateRace()
      throws Exception {
    assertConcurrentRecoveryUpdate(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryConcurrentUpdateRace()
      throws Exception {
    assertConcurrentRecoveryUpdate(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryConcurrentUpdateRetryWins()
      throws Exception {
    assertConcurrentRecoveryUpdate(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryConcurrentUpdateRetryWins()
      throws Exception {
    assertConcurrentRecoveryUpdate(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySameCallReplay()
      throws Exception {
    assertSameCallReplay(true);
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySameCallReplay()
      throws Exception {
    assertSameCallReplay(true);
  }

  @Test
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySameCallControl()
      throws Exception {
    assertSameCallReplay(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySameCallControl()
      throws Exception {
    assertSameCallReplay(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthOneByte()
      throws Exception {
    assertRecoveryReplicaLength(1);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthOneByte()
      throws Exception {
    assertRecoveryReplicaLength(1);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthChecksumBoundary()
      throws Exception {
    assertRecoveryReplicaLength(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthChecksumBoundary()
      throws Exception {
    assertRecoveryReplicaLength(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthBlockMinusOne()
      throws Exception {
    assertRecoveryReplicaLength(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthBlockMinusOne()
      throws Exception {
    assertRecoveryReplicaLength(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthFullBlock()
      throws Exception {
    assertRecoveryReplicaLength(4096);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryReplicaLengthFullBlock()
      throws Exception {
    assertRecoveryReplicaLength(4096);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDivergentTailChecksumBoundary()
      throws Exception {
    assertDivergentReplicaTail(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDivergentTailChecksumBoundary()
      throws Exception {
    assertDivergentReplicaTail(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryDivergentTailBlockMinusOne()
      throws Exception {
    assertDivergentReplicaTail(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryDivergentTailBlockMinusOne()
      throws Exception {
    assertDivergentReplicaTail(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundary()
      throws Exception {
    assertSnapshotDivergentTail(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOne()
      throws Exception {
    assertSnapshotDivergentTail(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundary()
      throws Exception {
    assertSnapshotDivergentTail(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOne()
      throws Exception {
    assertSnapshotDivergentTail(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncate()
      throws Exception {
    assertSnapshotCopyTruncate(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncate()
      throws Exception {
    assertSnapshotCopyTruncate(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncate()
      throws Exception {
    assertSnapshotCopyTruncate(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncate()
      throws Exception {
    assertSnapshotCopyTruncate(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightRequest()
      throws Exception {
    assertInFlightCopyTruncate(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightRequest()
      throws Exception {
    assertInFlightCopyTruncate(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightRequest()
      throws Exception {
    assertInFlightCopyTruncate(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightRequest()
      throws Exception {
    assertInFlightCopyTruncate(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReply()
      throws Exception {
    assertInFlightCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightReply()
      throws Exception {
    assertInFlightCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReply()
      throws Exception {
    assertInFlightCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightReply()
      throws Exception {
    assertInFlightCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiBlock()
      throws Exception {
    assertMultiBlockCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightReplyMultiBlock()
      throws Exception {
    assertMultiBlockCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiBlock()
      throws Exception {
    assertMultiBlockCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateInFlightReplyMultiBlock()
      throws Exception {
    assertMultiBlockCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotOldestFirst()
      throws Exception {
    assertMultipleSnapshotCopy(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotNewestFirst()
      throws Exception {
    assertMultipleSnapshotCopy(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotOldestFirst()
      throws Exception {
    assertMultipleSnapshotCopy(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotNewestFirst()
      throws Exception {
    assertMultipleSnapshotCopy(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotOldestFirstColdImage()
      throws Exception {
    assertSnapshotColdImage(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotNewestFirstColdImage()
      throws Exception {
    assertSnapshotColdImage(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotOldestFirstColdImage()
      throws Exception {
    assertSnapshotColdImage(false);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotNewestFirstColdImage()
      throws Exception {
    assertSnapshotColdImage(true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommitted()
      throws Exception {
    assertUncommittedCopyImage(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommitted()
      throws Exception {
    assertUncommittedCopyImage(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommitted()
      throws Exception {
    assertUncommittedCopyImage(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommitted()
      throws Exception {
    assertUncommittedCopyImage(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReply()
      throws Exception {
    assertCheckpointAfterCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReply()
      throws Exception {
    assertCheckpointAfterCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReply()
      throws Exception {
    assertCheckpointAfterCopyReply(512);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReply()
      throws Exception {
    assertCheckpointAfterCopyReply(4095);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReplySnapshotDeleted()
      throws Exception {
    assertCheckpointAfterCopyReply(512, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReplySnapshotDeleted()
      throws Exception {
    assertCheckpointAfterCopyReply(4095, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReplySnapshotDeleted()
      throws Exception {
    assertCheckpointAfterCopyReply(512, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReplySnapshotDeleted()
      throws Exception {
    assertCheckpointAfterCopyReply(4095, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReplySnapshotDeletedAfterImage()
      throws Exception {
    assertCheckpointAfterCopyReply(512, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReplySnapshotDeletedAfterImage()
      throws Exception {
    assertCheckpointAfterCopyReply(4095, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCheckpointAfterCopyReplySnapshotDeletedAfterImage()
      throws Exception {
    assertCheckpointAfterCopyReply(512, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCheckpointAfterCopyReplySnapshotDeletedAfterImage()
      throws Exception {
    assertCheckpointAfterCopyReply(4095, false, true);
  }

  private void assertCheckpointAfterCopyReply(int length) throws Exception {
    assertCheckpointAfterCopyReply(length, false);
  }

  private void assertCheckpointAfterCopyReply(int length, boolean deleteSnapshot) throws Exception {
    assertCheckpointAfterCopyReply(length, deleteSnapshot, false);
  }

  private void assertCheckpointAfterCopyReply(int length, boolean deleteSnapshot,
      boolean deleteAfterImage) throws Exception {
    assertEquals(2000, conf.getLong(DFSConfigKeys.DFS_BLOCKREPORT_INTERVAL_MSEC_KEY, -1));
    assertEquals(3, conf.getInt(
        DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_KEY, -1));
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.copyReplyHold = true;
    faults.earlierBlockCount = 2;
    faults.checkpointAfterCopyReply = true;
    faults.deleteSnapshotBeforeCopyImage = deleteSnapshot;
    faults.deleteSnapshotAfterCopyImage = deleteAfterImage;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommittedSnapshotDeleted()
      throws Exception {
    assertUncommittedCopyImage(512, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommittedSnapshotDeleted()
      throws Exception {
    assertUncommittedCopyImage(4095, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommittedSnapshotDeleted()
      throws Exception {
    assertUncommittedCopyImage(512, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommittedSnapshotDeleted()
      throws Exception {
    assertUncommittedCopyImage(4095, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommittedSnapshotDeletedAfterImage()
      throws Exception {
    assertUncommittedCopyImage(512, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommittedSnapshotDeletedAfterImage()
      throws Exception {
    assertUncommittedCopyImage(4095, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateCheckpointUncommittedSnapshotDeletedAfterImage()
      throws Exception {
    assertUncommittedCopyImage(512, false, true);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailBlockMinusOneCopyTruncateCheckpointUncommittedSnapshotDeletedAfterImage()
      throws Exception {
    assertUncommittedCopyImage(4095, false, true);
  }

  private void assertUncommittedCopyImage(int length) throws Exception {
    assertUncommittedCopyImage(length, false);
  }

  private void assertUncommittedCopyImage(int length, boolean deleteSnapshot) throws Exception {
    assertUncommittedCopyImage(length, deleteSnapshot, false);
  }

  private void assertUncommittedCopyImage(int length, boolean deleteSnapshot,
      boolean deleteAfterImage) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.earlierBlockCount = 2;
    faults.checkpointUncommittedCopy = true;
    faults.deleteSnapshotBeforeCopyImage = deleteSnapshot;
    faults.deleteSnapshotAfterCopyImage = deleteAfterImage;
    assertNoRemoteSpareRecovery(faults);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoverySnapshotDivergentTailChecksumBoundaryCopyTruncateInFlightReplyMultiSnapshotOldestFirstColdImageCachedClientProbe()
      throws Exception {
    assertSnapshotColdImage(false, true);
  }

  private void assertSnapshotColdImage(boolean newestFirst) throws Exception {
    assertSnapshotColdImage(newestFirst, false);
  }

  private void assertSnapshotColdImage(boolean newestFirst, boolean cachedClientProbe)
      throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = 512;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.copyReplyHold = true;
    faults.earlierBlockCount = 2;
    faults.multipleSnapshots = true;
    faults.newestSnapshotFirst = newestFirst;
    faults.snapshotColdImage = true;
    faults.cachedSnapshotConnectionProbe = cachedClientProbe;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertMultipleSnapshotCopy(boolean newestFirst) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = 512;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.copyReplyHold = true;
    faults.earlierBlockCount = 2;
    faults.multipleSnapshots = true;
    faults.newestSnapshotFirst = newestFirst;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertMultiBlockCopyReply(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.copyReplyHold = true;
    faults.earlierBlockCount = 2;
    assertNoRemoteSpareRecovery(faults);
  }

  private static org.apache.hadoop.hdfs.protocol.LocatedBlock lastFileDataBlock(
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> blocks) {
    assertFalse(blocks.isEmpty());
    return blocks.get(blocks.size() - 1);
  }

  private static org.apache.hadoop.hdfs.protocol.ExtendedBlock lastFileDataBlock(
      DistributedFileSystem client, Path file) throws IOException {
    return lastFileDataBlock(client.getClient().getLocatedBlocks(file.toString(), 0)
        .getLocatedBlocks()).getBlock();
  }

  private void assertInFlightCopyReply(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    faults.copyReplyHold = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertInFlightCopyTruncate(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    faults.copyInFlight = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertSnapshotCopyTruncate(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    faults.copyTruncate = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertSnapshotDivergentTail(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    faults.snapshotTail = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertDivergentReplicaTail(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    faults.dirtyTail = true;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertRecoveryReplicaLength(int length) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.lengthMatrix = true;
    faults.prefixLength = length;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertSameCallReplay(boolean duplicate) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.holdRecoveryRequest = true;
    faults.sameCallMode = true;
    faults.duplicateSameCall = duplicate;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertConcurrentRecoveryUpdate(boolean retryFirst) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.holdRecoveryRequest = true;
    faults.concurrentUpdates = true;
    faults.retryFirst = retryFirst;
    assertNoRemoteSpareRecovery(faults);
  }

  private void assertRecoveryRequestLoss(boolean releaseBeforeTimeout) throws Exception {
    RecoveryFaults faults = new RecoveryFaults(false, false, false, false);
    faults.holdRecoveryRequest = true;
    faults.releaseRequestBeforeTimeout = releaseBeforeTimeout;
    assertNoRemoteSpareRecovery(faults);
  }

  private final class RecoveryFaults
      extends org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector {
    private final boolean cleanupFailover;
    private final boolean loseReply;
    private final boolean lateReport;
    private final boolean failoverBeforeReport;
    private boolean reportsResumedAfterClose;
    private boolean holdDeletionAck;
    private boolean permanentAckLoss;
    private boolean periodicAckReport;
    private long periodicGateOpenedAt;
    private long periodicReportWaitMs;
    private boolean restartAfterDelete;
    private org.apache.hadoop.hdfs.server.datanode.DeletionReportLossTestUtil deletionDropper;
    private boolean failoverAfterDelete;
    private org.apache.hadoop.hdfs.server.datanode.DataNode ackPausedDn;
    private java.net.URI deletionData;
    private java.net.URI deletionMeta;
    private boolean readableBeforeReport;
    private boolean crashDuringCleanup;
    private boolean checkpointBeforeCrash;
    private long checkpointTxId = -1;
    private boolean coldImageLoaded;
    private long crashedPid = -1;
    private int crashExitCode;
    private boolean holdRecoveryResponse;
    private boolean duplicateUpdate;
    private final java.util.Map<String, org.apache.hadoop.hdfs.protocol.ExtendedBlock>
        duplicateOrigins = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger duplicateSuccessfulUpdates =
        new java.util.concurrent.atomic.AtomicInteger();
    private volatile org.apache.hadoop.hdfs.protocol.ExtendedBlock duplicateUpdatedBlock;
    private boolean holdRecoveryRequest;
    private boolean releaseRequestBeforeTimeout;
    private boolean concurrentUpdates;
    private boolean lengthMatrix;
    private boolean dirtyTail;
    private boolean snapshotTail;
    private boolean copyTruncate;
    private boolean copyInFlight;
    private boolean copyReplyHold;
    private boolean checkpointUncommittedCopy;
    private boolean checkpointAfterCopyReply;
    private boolean deleteSnapshotBeforeCopyImage;
    private boolean deleteSnapshotAfterCopyImage;
    private boolean snapshotDeletedDuringCopy;
    private byte[] pendingCopySourceBytes;
    private final java.util.Map<String, String> pendingCopySourcePeers =
        new java.util.LinkedHashMap<>();
    private final java.util.concurrent.CountDownLatch copyInitEntered =
        new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch releaseCopyInit =
        new java.util.concurrent.CountDownLatch(1);
    private boolean multipleSnapshots;
    private boolean snapshotColdImage;
    private boolean cachedSnapshotConnectionProbe;
    private long coldSnapshotPid;
    private boolean newestSnapshotFirst;
    private Path sharedSourceSnapshot;
    private volatile boolean copyInFlightArmed;
    private long copySourceId;
    private volatile long copyTargetId;
    private volatile long copyOldRecoveryId;
    private volatile String copyPeerUuid;
    private volatile LoopbackPartitionProxy copyRequestPath;
    private final AtomicBoolean copyRequestCaptured = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicInteger copyStaleUpdatesApplied =
        new java.util.concurrent.atomic.AtomicInteger();
    private Path capturedSnapshot;
    private volatile boolean dirtyTailArmed;
    private volatile int dirtyMirrorPort;
    private final AtomicBoolean dirtyGateCaptured = new AtomicBoolean();
    private final java.util.concurrent.CountDownLatch dirtyGateEntered =
        new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch releaseDirtyTail =
        new java.util.concurrent.CountDownLatch(1);
    private java.util.concurrent.ExecutorService dirtyWriter;
    private org.apache.hadoop.hdfs.DFSOutputStream dirtyStream;
    private IOException dirtyWriterFailure;
    private long maxInputGeneration;
    private int prefixLength = 511;
    private int earlierBlockCount;
    private final List<org.apache.hadoop.hdfs.protocol.ExtendedBlock> earlierBlocks =
        new ArrayList<>();
    private final List<byte[]> earlierBytes = new ArrayList<>();
    private boolean sameCallMode;
    private boolean duplicateSameCall;
    private volatile int appliedCallId;
    private volatile int appliedRetryCount;
    private volatile byte[] appliedClientId;
    private final java.util.concurrent.CountDownLatch sameCallHookExited =
        new java.util.concurrent.CountDownLatch(1);
    private boolean retryFirst;
    private volatile long concurrentLength;
    private org.apache.hadoop.hdfs.protocol.ExtendedBlock requestOrigin;
    private final java.util.concurrent.CountDownLatch concurrentWinnerApplied =
        new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch releaseConcurrentWinner =
        new java.util.concurrent.CountDownLatch(1);
    private boolean holdNewRecoveryInit;
    private final java.util.concurrent.CountDownLatch newRecoveryInitEntered =
        new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch releaseNewRecoveryInit =
        new java.util.concurrent.CountDownLatch(1);
    private final AtomicBoolean requestCaptured = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicInteger requestUpdatesApplied =
        new java.util.concurrent.atomic.AtomicInteger();
    private volatile String requestPeerUuid;
    private volatile long requestOldGeneration;
    private volatile long requestRecoveryGeneration;
    private volatile LoopbackPartitionProxy heldRequestPath;
    private long requestHeldBytes;
    private boolean requestTimeoutConfirmed;
    private boolean roleChangeWhileHeld;
    private boolean releaseOldSuccess;
    private final java.util.concurrent.atomic.AtomicReference<Thread> oldRecoveryThread =
        new java.util.concurrent.atomic.AtomicReference<>();
    private GenericTestUtils.LogCapturer namesystemLog;
    private GenericTestUtils.LogCapturer datasetLog;
    private volatile long heldRecoveryGeneration;
    private long newRecoveryGeneration;
    private boolean oldWorkerJoined;
    private boolean lateSuccessForwarded;
    private final java.util.Map<String, LoopbackPartitionProxy> recoveryPaths =
        new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Map<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor,
        Integer> originalRecoveryIds =
        new java.util.LinkedHashMap<>();
    private org.apache.hadoop.hdfs.server.namenode.FSNamesystem recoveryNamesystem;
    private GenericTestUtils.LogCapturer recoveryLog;
    private volatile LoopbackPartitionProxy heldRecoveryPath;
    private volatile long responseHeldAt;
    private long heldRecoveryBytes;
    private long responseWaitMs;
    private boolean nativeTimeoutConfirmed;
    private final AtomicBoolean holdDeletion = new AtomicBoolean();
    private final java.util.concurrent.CountDownLatch deletionEntered =
        new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch releaseDeletion =
        new java.util.concurrent.CountDownLatch(1);
    private final AtomicBoolean replyCaptured = new AtomicBoolean();
    private volatile String failedReplyUuid;
    private volatile boolean reportObserved;

    private RecoveryFaults(boolean cleanupFailover, boolean loseReply, boolean lateReport,
        boolean failoverBeforeReport) {
      this.cleanupFailover = cleanupFailover;
      this.loseReply = loseReply;
      this.lateReport = lateReport;
      this.failoverBeforeReport = failoverBeforeReport;
    }

    private void installRecoveryPaths(int activeIndex) throws IOException {
      if (!holdRecoveryResponse && !holdRecoveryRequest) {
        return;
      }
      recoveryLog = GenericTestUtils.LogCapturer.captureLogs(
          org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol.LOG);
      if (roleChangeWhileHeld || copyReplyHold) {
        namesystemLog = GenericTestUtils.LogCapturer.captureLogs(
            org.apache.hadoop.hdfs.server.namenode.FSNamesystem.LOG);
      }
      if ((holdRecoveryRequest && roleChangeWhileHeld) || duplicateUpdate || concurrentUpdates
          || sameCallMode || copyInFlight) {
        datasetLog = GenericTestUtils.LogCapturer.captureLogs(
            org.slf4j.LoggerFactory.getLogger(
                "org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetImpl"));
      }
      recoveryNamesystem = cluster.getNamesystem(activeIndex);
      recoveryNamesystem.writeLock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL);
      try {
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          org.apache.hadoop.hdfs.protocol.DatanodeID id = dn.getDatanodeId();
          LoopbackPartitionProxy path = new LoopbackPartitionProxy(
              new InetSocketAddress("127.0.0.1", id.getIpcPort()));
          recoveryPaths.put(id.getDatanodeUuid(), path);
          org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor node =
              recoveryNamesystem.getBlockManager().getDatanodeManager().getDatanodeMap()
                  .get(id.getDatanodeUuid());
          assertNotNull(node);
          originalRecoveryIds.put(node, node.getIpcPort());
          boolean guard = node.isDatacenterMovementGuardEnabled();
          java.util.Map<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeStorageInfo, Long>
              reportCounts = new java.util.LinkedHashMap<>();
          for (org.apache.hadoop.hdfs.server.blockmanagement.DatanodeStorageInfo storage
              : node.getStorageInfos()) {
            reportCounts.put(storage, (long) storage.getBlockReportCount());
          }
          // updateRegInfo is intentionally not used: it resets capabilities and
          // block-report bookkeeping. Only this test's IPC route is changed.
          org.apache.hadoop.test.Whitebox.setInternalState(node, "ipcPort",
              path.address().getPort());
          assertEquals(guard, node.isDatacenterMovementGuardEnabled());
          for (var entry : reportCounts.entrySet()) {
            assertEquals(entry.getValue().longValue(), entry.getKey().getBlockReportCount());
          }
        }
      } finally {
        recoveryNamesystem.writeUnlock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL,
            "installRecoveryPaths");
      }
    }

    @Override
    public void afterReplicaRecoveryInit(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
        org.apache.hadoop.hdfs.server.protocol.BlockRecoveryCommand.RecoveringBlock block,
        org.apache.hadoop.hdfs.server.protocol.ReplicaRecoveryInfo info) {
      if (checkpointUncommittedCopy && copyInFlightArmed && info != null
          && block.getBlock().getBlockId() == copySourceId) {
        if (org.apache.hadoop.ipc.Server.isRpcInvocation()
            && copyRequestCaptured.compareAndSet(false, true)) {
          copyPeerUuid = dn.getDatanodeId().getDatanodeUuid();
          copyOldRecoveryId = block.getNewGenerationStamp();
          assertNotNull(block.getNewBlock());
          copyTargetId = block.getNewBlock().getBlockId();
          copyInitEntered.countDown();
          try {
            if (!releaseCopyInit.await(90, TimeUnit.SECONDS)) {
              throw new AssertionError("Timed out holding original COPY init reply");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
          }
        }
        return;
      }
      if (copyInFlightArmed && info != null
          && block.getBlock().getBlockId() == copySourceId
          && org.apache.hadoop.ipc.Server.isRpcInvocation()
          && copyRequestCaptured.compareAndSet(false, true)) {
        copyPeerUuid = dn.getDatanodeId().getDatanodeUuid();
        copyOldRecoveryId = block.getNewGenerationStamp();
        assertNotNull(block.getNewBlock());
        copyTargetId = block.getNewBlock().getBlockId();
        assertNotEquals(copySourceId, copyTargetId);
        copyRequestPath = recoveryPaths.get(copyPeerUuid);
        assertNotNull(copyRequestPath);
        if (!copyReplyHold) {
          copyRequestPath.holdRequests(true);
        }
        System.out.println("COPY_INFLIGHT_ARM prefix=" + prefixLength + " sourceId=" + copySourceId
            + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
            + " peer=" + copyPeerUuid + " initSucceeded=true");
        return;
      }
      if (duplicateUpdate && info != null && org.apache.hadoop.ipc.Server.isRpcInvocation()) {
        duplicateOrigins.put(dn.getDatanodeId().getDatanodeUuid(),
            new org.apache.hadoop.hdfs.protocol.ExtendedBlock(block.getBlock().getBlockPoolId(),
                new org.apache.hadoop.hdfs.protocol.Block(info)));
      }
      if (holdNewRecoveryInit && requestCaptured.get() && info != null
          && dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid)
          && block.getNewGenerationStamp() > requestRecoveryGeneration) {
        newRecoveryGeneration = block.getNewGenerationStamp();
        newRecoveryInitEntered.countDown();
        try {
          if (!releaseNewRecoveryInit.await(20, TimeUnit.SECONDS)) {
            throw new AssertionError("Timed out holding newer init reply");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new AssertionError(interrupted);
        }
        return;
      }
      if (!holdRecoveryRequest || info == null || !org.apache.hadoop.ipc.Server.isRpcInvocation()
          || info.getOriginalReplicaState() != org.apache.hadoop.hdfs.server.common.
              HdfsServerConstants.ReplicaState.RBW
          || !requestCaptured.compareAndSet(false, true)) {
        return;
      }
      requestPeerUuid = dn.getDatanodeId().getDatanodeUuid();
      requestOldGeneration = info.getGenerationStamp();
      requestOrigin = new org.apache.hadoop.hdfs.protocol.ExtendedBlock(
          block.getBlock().getBlockPoolId(), new org.apache.hadoop.hdfs.protocol.Block(info));
      requestRecoveryGeneration = block.getNewGenerationStamp();
      if (roleChangeWhileHeld) {
        heldRecoveryGeneration = requestRecoveryGeneration;
      }
      heldRequestPath = recoveryPaths.get(requestPeerUuid);
      assertNotNull(heldRequestPath);
      if (sameCallMode) {
        heldRequestPath.captureNextHeldRpc(duplicateSameCall);
      }
      heldRequestPath.holdRequests(true); // The init reply is still delivered normally.
      System.out.println("RECOVERY_REQUEST_ARM initSuccess=true uuid=" + requestPeerUuid
          + " oldGeneration=" + requestOldGeneration + " recoveryGeneration="
              + requestRecoveryGeneration);
    }

    private void verifyRequestStillUnapplied(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock block) throws Exception {
      GenericTestUtils.waitFor(() -> heldRequestPath != null
          && heldRequestPath.heldRequestBytes() > 0, 20, 5000);
      assertEquals(0, requestUpdatesApplied.get());
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), block.getBlockPoolId(), block.getBlockId());
      assertNotNull(replica);
      assertEquals(requestOldGeneration, replica.getGenerationStamp());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.RUR,
          replica.getState());
      assertEquals(0, heldRequestPath.forwardedHeldRequestBytes());
      System.out.println("RECOVERY_REQUEST_HELD updateApplied=false oldGeneration="
          + requestOldGeneration + " intendedGeneration=" + requestRecoveryGeneration
          + " heldBytes=" + heldRequestPath.heldRequestBytes());
      if (releaseRequestBeforeTimeout) {
        heldRequestPath.holdRequests(false);
      }
    }

    private boolean originalConcurrentRequestRejected() {
      String output = recoveryLog.getOutput();
      return output.contains("Failed to updateBlock")
          && output.contains("replica.getState() != RUR")
          && output.contains("newblock=" + requestOrigin.getBlockPoolId() + ":blk_"
              + requestOrigin.getBlockId() + "_" + requestRecoveryGeneration);
    }

    private void raceConcurrentRecoveryUpdates(byte[] prefix) throws Exception {
      if (!concurrentUpdates) {
        return;
      }
      concurrentLength = prefix.length;
      assertNotNull(requestOrigin);
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid))
          .findFirst().orElseThrow();
      java.util.concurrent.atomic.AtomicInteger successes =
          new java.util.concurrent.atomic.AtomicInteger();
      java.util.concurrent.atomic.AtomicInteger rejected =
          new java.util.concurrent.atomic.AtomicInteger();
      java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(2);
      java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
      java.util.concurrent.ExecutorService callers =
          java.util.concurrent.Executors.newFixedThreadPool(2);
      java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
      datasetLog.clearOutput();
      recoveryLog.clearOutput();
      try {
        for (int i = 0; i < 2; i++) {
          futures.add(callers.submit(() -> {
            org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol retry =
                org.apache.hadoop.hdfs.server.datanode.DataNode.createInterDataNodeProtocolProxy(
                    peer.getDatanodeId(), conf, 15000, false);
            ready.countDown();
            try {
              assertTrue(go.await(5, TimeUnit.SECONDS));
              try {
                retry.updateReplicaUnderRecovery(requestOrigin, requestRecoveryGeneration,
                    requestOrigin.getBlockId(), concurrentLength);
                successes.incrementAndGet();
              } catch (IOException failure) {
                assertTrue(failure.toString().contains("replica.getState() != RUR"),
                    failure.toString());
                assertFalse(failure.toString().contains("SocketTimeoutException"),
                    failure.toString());
                rejected.incrementAndGet();
              }
              return null;
            } finally {
              RPC.stopProxy(retry);
            }
          }));
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        go.countDown();
        if (retryFirst) {
          assertTrue(concurrentWinnerApplied.await(5, TimeUnit.SECONDS));
          assertEquals(0, heldRequestPath.forwardedHeldRequestBytes());
        }
        heldRequestPath.holdRequests(false);
        assertTrue(concurrentWinnerApplied.await(5, TimeUnit.SECONDS));
        GenericTestUtils.waitFor(() -> rejected.get()
            + (originalConcurrentRequestRejected() ? 1 : 0) == 2, 20, 5000);
        assertEquals(1, requestUpdatesApplied.get());
        assertEquals(1, releaseConcurrentWinner.getCount());
        assertEquals(0, successes.get(), "Winner reply must still be held");
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo winner =
            org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                fetchReplicaInfo(peer.getFSDataset(), requestOrigin.getBlockPoolId(),
                    requestOrigin.getBlockId());
        assertNotNull(winner);
        assertEquals(requestRecoveryGeneration, winner.getGenerationStamp());
        assertEquals(concurrentLength, winner.getBytesOnDisk());
        assertEquals(HdfsServerConstants.ReplicaState.FINALIZED,
            winner.getState());
        GenericTestUtils.waitFor(() -> datasetLog.getOutput().lines().filter(line ->
            line.contains("on default port " + peer.getIpcPort() + "]")
                && line.contains("updateReplica: " + requestOrigin + ", recoveryId="
                    + requestRecoveryGeneration + ", length=" + concurrentLength + ", replica="))
            .count() == 3, 20, 2000);
        java.util.List<String> entries = datasetLog.getOutput().lines().filter(line ->
            line.contains("on default port " + peer.getIpcPort() + "]")
                && line.contains("updateReplica: " + requestOrigin + ", recoveryId="
                + requestRecoveryGeneration + ", length=" + concurrentLength + ", replica="))
            .collect(java.util.stream.Collectors.toList());
        assertEquals(3, entries.size(), datasetLog.getOutput());
        assertEquals(1, entries.stream().filter(line ->
            line.contains("replica=ReplicaUnderRecovery,")).count());
        assertEquals(2, entries.stream().filter(line -> line.contains("FINALIZED")).count());
        assertTrue(entries.stream().map(line -> line.substring(line.indexOf('['),
            line.indexOf(']') + 1))
            .distinct().count() >= 2, "Concurrent native handlers must overlap the held winner");
        boolean originalRejected = originalConcurrentRequestRejected();
        releaseConcurrentWinner.countDown();
        for (java.util.concurrent.Future<?> future : futures) {
          future.get(10, TimeUnit.SECONDS);
        }
        Thread oldWorker = oldRecoveryThread.get();
        assertNotNull(oldWorker);
        oldWorker.join(10000);
        assertFalse(oldWorker.isAlive());
        oldWorkerJoined = true;
        assertEquals(1, successes.get() + (originalRejected ? 0 : 1));
        if (retryFirst) {
          assertEquals(1, successes.get());
        }
        assertEquals(1, requestUpdatesApplied.get());
        assertTrue(heldRequestPath.forwardedHeldRequestBytes() > 0);
        assertFalse(recoveryLog.getOutput().contains("SocketTimeoutException"));
        System.out.println("RECOVERY_CONCURRENT_UPDATE attempts=3 nativeEntries=3 "
            + "successfulUpdates=1"
            + " rejected=2 overlappingHandlers=true winnerReplyHeldDuringRejections=true"
            + " retryFirst=" + retryFirst + " retrySuccesses=" + successes.get()
            + " originalRejected=" + originalRejected + " forwardedOriginalBytes="
            + heldRequestPath.forwardedHeldRequestBytes()
            + " oldWorkerJoined=true socketTimeout=false uuid=" + requestPeerUuid);
      } finally {
        go.countDown();
        releaseConcurrentWinner.countDown();
        callers.shutdownNow();
        assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
      }
    }

    private void replayCapturedSameCall(byte[] prefix) throws Exception {
      if (!sameCallMode) {
        return;
      }
      concurrentLength = prefix.length;
      assertEquals("updateReplicaUnderRecovery", heldRequestPath.capturedMethod());
      Files.write(processLogDirectory.resolve("same-call-update.frame"),
          heldRequestPath.capturedRpcFrame());
      int callId = heldRequestPath.capturedCallId();
      byte[] clientId = heldRequestPath.capturedClientId();
      assertTrue(callId >= 0);
      assertEquals(16, clientId.length);
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid))
          .findFirst().orElseThrow();
      Thread original = oldRecoveryThread.get();
      assertNotNull(original);
      assertTrue(original.isAlive());
      datasetLog.clearOutput();
      recoveryLog.clearOutput();
      heldRequestPath.holdRequests(false);
      assertTrue(concurrentWinnerApplied.await(5, TimeUnit.SECONDS));
      assertEquals(callId, appliedCallId);
      assertEquals(heldRequestPath.capturedRetryCount(), appliedRetryCount);
      assertArrayEquals(clientId, appliedClientId);
      int copies = duplicateSameCall ? 2 : 1;
      GenericTestUtils.waitFor(() -> heldRequestPath.forwardedRpcCopies() == copies, 20, 5000);
      if (duplicateSameCall) {
        GenericTestUtils.waitFor(this::originalConcurrentRequestRejected, 20, 5000);
        original.join(10000);
        assertFalse(original.isAlive(), "Replayed failure must finish the original caller");
      } else {
        assertTrue(original.isAlive(), "Single delivery caller must await its held success");
        assertFalse(originalConcurrentRequestRejected());
      }
      java.util.List<String> entries = datasetLog.getOutput().lines().filter(line ->
          line.contains("on default port " + peer.getIpcPort() + "]")
              && line.contains("updateReplica: " + requestOrigin + ", recoveryId="
                  + requestRecoveryGeneration + ", length=" + concurrentLength + ", replica="))
          .collect(java.util.stream.Collectors.toList());
      assertEquals(copies, entries.size(), datasetLog.getOutput());
      assertEquals(1, entries.stream().filter(line ->
          line.contains("replica=ReplicaUnderRecovery,")).count());
      assertEquals(copies - 1,
          entries.stream().filter(line -> line.contains("FINALIZED")).count());
      assertEquals(1, requestUpdatesApplied.get());
      assertEquals(1, releaseConcurrentWinner.getCount());
      releaseConcurrentWinner.countDown();
      assertTrue(sameCallHookExited.await(5, TimeUnit.SECONDS));
      original.join(10000);
      assertFalse(original.isAlive());
      oldWorkerJoined = true;
      assertFalse(recoveryLog.getOutput().contains("SocketTimeoutException"));
      assertEquals(1, requestUpdatesApplied.get());
      System.out.println("RECOVERY_SAME_CALL replay=" + duplicateSameCall + " frameCopies=" + copies
          + " frameBytes=" + heldRequestPath.capturedRpcBytes() + " callId=" + callId
          + " retryCount=" + appliedRetryCount + " clientId="
          + org.apache.hadoop.util.StringUtils.byteToHexString(clientId)
          + " nativeIdentityMatched=true nativeEntries=" + entries.size()
          + " successfulUpdates=1 originalRejected=" + duplicateSameCall
          + " winnerHookExited=true oldWorkerJoined=true socketTimeout=false uuid="
              + requestPeerUuid);
    }

    private void verifyRecoveryRequestOutcome() {
      if (!holdRecoveryRequest || roleChangeWhileHeld || concurrentUpdates || sameCallMode) {
        return;
      }
      requestHeldBytes = heldRequestPath.heldRequestBytes();
      assertTrue(requestHeldBytes > 0);
      if (releaseRequestBeforeTimeout) {
        assertEquals(1, requestUpdatesApplied.get());
        assertTrue(heldRequestPath.forwardedHeldRequestBytes() > 0);
        assertFalse(recoveryLog.getOutput().contains("SocketTimeoutException"));
      } else {
        String output = recoveryLog.getOutput();
        assertTrue(output.contains("Failed to updateBlock")
            && output.contains("SocketTimeoutException")
            && output.contains(":" + heldRequestPath.address().getPort()), output);
        assertEquals(0, requestUpdatesApplied.get());
        assertEquals(0, heldRequestPath.forwardedHeldRequestBytes());
        // A held request pump cannot read peer EOF while parked. Close both sockets
        // before clearing the gate, so the expired request can never be delivered.
        heldRequestPath.setAvailable(false);
        heldRequestPath.holdRequests(false);
        heldRequestPath.setAvailable(true);
        requestTimeoutConfirmed = true;
      }
      System.out.println("RECOVERY_REQUEST_OUTCOME timeout=" + requestTimeoutConfirmed
          + " updatesApplied=" + requestUpdatesApplied.get() + " heldBytes=" + requestHeldBytes
          + " forwardedBytes=" + heldRequestPath.forwardedHeldRequestBytes()
          + " releaseBeforeTimeout=" + releaseRequestBeforeTimeout);
    }

    private void armRecoveryResponseHold() {
      heldRecoveryPath = recoveryPaths.get(failedReplyUuid);
      assertNotNull(heldRecoveryPath, "Peer recovery must use its routed IPC endpoint");
      responseHeldAt = Time.monotonicNow();
      heldRecoveryPath.holdResponses(true);
      System.out.println("RECOVERY_RESPONSE_HOLD serverMutation=true serverSuccess=true"
          + " reportObserved=" + reportObserved + " uuid=" + failedReplyUuid
          + " proxyPort=" + heldRecoveryPath.address().getPort());
    }

    private void verifyNativeRecoveryTimeout() {
      if (!holdRecoveryResponse) {
        return;
      }
      assertNotNull(heldRecoveryPath);
      heldRecoveryBytes = heldRecoveryPath.heldResponseBytes();
      assertTrue(heldRecoveryBytes > 0, "A real serialized peer reply must have been held");
      String output = recoveryLog.getOutput();
      assertTrue(output.contains("Failed to updateBlock")
          && output.contains("SocketTimeoutException")
          && output.contains(":" + heldRecoveryPath.address().getPort()), output);
      assertFalse(output.contains("Injected lost success reply"), output);
      nativeTimeoutConfirmed = true;
      responseWaitMs = Time.monotonicNow() - responseHeldAt;
      heldRecoveryPath.holdResponses(false); // The timed-out call may no longer accept this reply.
      System.out.println("RECOVERY_RESPONSE_TIMEOUT nativeSocketTimeout=true"
          + " heldBytes=" + heldRecoveryBytes + " responseWaitMs=" + responseWaitMs
          + " serverSuccess=true currentIbrBeforeCommit=" + reportObserved);
    }

    @Override
    public void delay() {
      if ((!roleChangeWhileHeld && !concurrentUpdates && !sameCallMode && !copyInFlightArmed)
          || oldRecoveryThread.get() != null) {
        return;
      }
      for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
        if (frame.getClassName().contains(".BlockRecoveryWorker$")
            && frame.getMethodName().equals("recover")) {
          oldRecoveryThread.compareAndSet(null, Thread.currentThread());
          return;
        }
      }
    }

    private int finishRecoveryAcrossRoleChange(DistributedFileSystem client, Path file,
        byte[] prefix, int firstActive, int newActive) throws Exception {
      org.apache.hadoop.hdfs.protocol.ExtendedBlock closed =
          client.getClient().getLocatedBlocks(file.toString(), 0).get(0).getBlock();
      newRecoveryGeneration = closed.getGenerationStamp();
      assertTrue(newRecoveryGeneration > heldRecoveryGeneration,
          "New active must complete a newer recovery before the old reply is released");
      assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      int finalActive = newActive;
      if (releaseOldSuccess) {
        assertTrue(oldWorker.isAlive(),
            "Old caller must still be waiting for its successful reply");
        promoteCleanupNameNode(firstActive);
        finalActive = firstActive;
        assertEquals(HAServiceState.STANDBY, state(newActive));
        namesystemLog.clearOutput();
        heldRecoveryPath.holdResponses(false);
        oldWorker.join(15000);
        assertFalse(oldWorker.isAlive());
        assertTrue(heldRecoveryPath.forwardedHeldResponseBytes() > 0);
        String output = recoveryLog.getOutput();
        assertFalse(output.contains("SocketTimeoutException"), output);
        assertTrue(namesystemLog.getOutput().contains("newgenerationstamp="
            + heldRecoveryGeneration + ","), "Old commit must reach the re-promoted NN");
        lateSuccessForwarded = true;
        System.out.println("RECOVERY_RESPONSE_LATE_SUCCESS forwardedBytes="
            + heldRecoveryPath.forwardedHeldResponseBytes() + " oldCommitSeen=true"
            + " oldGeneration=" + heldRecoveryGeneration + " newGeneration="
                + newRecoveryGeneration);
      } else {
        GenericTestUtils.waitFor(() -> recoveryLog.getOutput().contains("SocketTimeoutException")
            && recoveryLog.getOutput().contains(":" + heldRecoveryPath.address().getPort()),
            20, 15000);
        verifyNativeRecoveryTimeout();
        oldWorker.join(15000);
        assertFalse(oldWorker.isAlive());
      }
      oldWorkerJoined = true;
      org.apache.hadoop.hdfs.protocol.ExtendedBlock after =
          client.getClient().getLocatedBlocks(file.toString(), 0).get(0).getBlock();
      assertEquals(closed.getBlockId(), after.getBlockId());
      assertEquals(newRecoveryGeneration, after.getGenerationStamp());
      assertEquals(closed.getNumBytes(), after.getNumBytes());
      assertTrue(client.isFileClosed(file));
      assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
      System.out.println("RECOVERY_RESPONSE_ROLE_CHANGE firstActive=" + firstActive
          + " newActive=" + newActive + " finalActive=" + finalActive
          + " oldGeneration=" + heldRecoveryGeneration + " newGeneration=" + newRecoveryGeneration
          + " lateSuccess=" + releaseOldSuccess + " oldWorkerJoined=true rollback=false");
      return finalActive;
    }

    private void rejectOldRequestDuringNewRecovery(DistributedFileSystem client, Path file,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock original) throws Exception {
      assertTrue(newRecoveryInitEntered.await(10, TimeUnit.SECONDS));
      assertTrue(newRecoveryGeneration > requestRecoveryGeneration);
      assertFalse(client.isFileClosed(file), "New recovery must still be uncommitted");
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), original.getBlockPoolId(),
                  original.getBlockId());
      assertNotNull(replica);
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.RUR,
          replica.getState());
      assertEquals(newRecoveryGeneration, replica.getRecoveryID());
      long beforeGeneration = replica.getGenerationStamp();
      long beforeLength = replica.getBytesOnDisk();
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      assertTrue(oldWorker.isAlive());
      assertEquals(0, requestUpdatesApplied.get());
      assertEquals(0, heldRequestPath.forwardedHeldRequestBytes());
      datasetLog.clearOutput();
      recoveryLog.clearOutput();
      heldRequestPath.holdRequests(false);
      oldWorker.join(10000);
      assertFalse(oldWorker.isAlive());
      oldWorkerJoined = true;
      assertTrue(heldRequestPath.forwardedHeldRequestBytes() > 0);
      assertEquals(0, requestUpdatesApplied.get());
      String server = datasetLog.getOutput();
      assertTrue(server.lines().anyMatch(line -> line.contains("updateReplica: ")
          && line.contains(", recoveryId=" + requestRecoveryGeneration + ",")
          && line.contains("ReplicaUnderRecovery")), server);
      String caller = recoveryLog.getOutput();
      assertTrue(caller.contains("Failed to updateBlock")
          && caller.contains("rur.getRecoveryID() != recoveryId = " + requestRecoveryGeneration),
          caller);
      assertFalse(caller.contains("SocketTimeoutException"), caller);
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo after =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), original.getBlockPoolId(),
                  original.getBlockId());
      assertNotNull(after);
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.RUR,
          after.getState());
      assertEquals(newRecoveryGeneration, after.getRecoveryID());
      assertEquals(beforeGeneration, after.getGenerationStamp());
      assertEquals(beforeLength, after.getBytesOnDisk());
      assertFalse(client.isFileClosed(file));
      System.out.println("RECOVERY_REQUEST_RUR oldRecoveryId=" + requestRecoveryGeneration
          + " newRecoveryId=" + newRecoveryGeneration + " replicaGeneration=" + beforeGeneration
          + " forwardedBytes=" + heldRequestPath.forwardedHeldRequestBytes()
          + " serverEntered=true nativeIdRejection=true oldUpdatesApplied=0"
          + " socketTimeout=false oldWorkerJoined=true newRecoveryUncommitted=true"
          + " replicaStateAndLengthUnchanged=true");
      releaseNewRecoveryInit.countDown();
    }

    private int finishLateRecoveryRequest(DistributedFileSystem client, Path file,
        byte[] prefix, int newActive) throws Exception {
      org.apache.hadoop.hdfs.protocol.ExtendedBlock closed =
          client.getClient().getLocatedBlocks(file.toString(), 0).get(0).getBlock();
      if (holdNewRecoveryInit) {
        assertEquals(newRecoveryGeneration, closed.getGenerationStamp());
        assertTrue(oldWorkerJoined);
        assertTrue(client.isFileClosed(file));
        assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
        System.out.println("RECOVERY_REQUEST_RUR_CLOSED generation=" + newRecoveryGeneration
            + " newerRecoveryCompleted=true confirmedDataPreserved=true");
        return newActive;
      }
      newRecoveryGeneration = closed.getGenerationStamp();
      assertTrue(newRecoveryGeneration > requestRecoveryGeneration);
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid))
          .findFirst().orElseThrow();
      GenericTestUtils.waitFor(() -> {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo candidate =
            org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                fetchReplicaInfo(peer.getFSDataset(), closed.getBlockPoolId(), closed.getBlockId());
        return candidate != null && candidate.getGenerationStamp() == newRecoveryGeneration
            && candidate.getState() == org.apache.hadoop.hdfs.server.common.
                HdfsServerConstants.ReplicaState.FINALIZED;
      }, 50, 15000);
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), closed.getBlockPoolId(), closed.getBlockId());
      assertNotNull(replica);
      assertEquals(newRecoveryGeneration, replica.getGenerationStamp());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          replica.getState());
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      assertTrue(oldWorker.isAlive(), "Old update must still be pending after the newer close");
      assertEquals(0, requestUpdatesApplied.get());
      assertEquals(0, heldRequestPath.forwardedHeldRequestBytes());
      datasetLog.clearOutput();
      recoveryLog.clearOutput();
      heldRequestPath.holdRequests(false);
      oldWorker.join(15000);
      assertFalse(oldWorker.isAlive());
      oldWorkerJoined = true;
      assertTrue(heldRequestPath.forwardedHeldRequestBytes() > 0);
      assertEquals(0, requestUpdatesApplied.get(),
          "Old update must not succeed after newer recovery");
      String server = datasetLog.getOutput();
      assertTrue(server.lines().anyMatch(line -> line.contains("updateReplica: ")
          && line.contains(", recoveryId=" + requestRecoveryGeneration + ",")
          && line.contains("blk_" + closed.getBlockId() + "_" + newRecoveryGeneration)), server);
      String caller = recoveryLog.getOutput();
      assertTrue(caller.contains("Failed to updateBlock")
          && caller.contains("replica.getState() != RUR"), caller);
      assertFalse(caller.contains("SocketTimeoutException"), caller);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock after =
          client.getClient().getLocatedBlocks(file.toString(), 0).get(0).getBlock();
      assertEquals(closed.getBlockId(), after.getBlockId());
      assertEquals(newRecoveryGeneration, after.getGenerationStamp());
      assertEquals(closed.getNumBytes(), after.getNumBytes());
      assertTrue(client.isFileClosed(file));
      assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
      System.out.println("RECOVERY_REQUEST_LATE oldGeneration=" + requestRecoveryGeneration
          + " newGeneration=" + newRecoveryGeneration + " forwardedBytes="
          + heldRequestPath.forwardedHeldRequestBytes() + " serverEntered=true"
          + " nativeStateRejection=true oldUpdatesApplied=0 socketTimeout=false"
          + " oldWorkerJoined=true rollback=false");
      return newActive;
    }

    private void pauseDeletionAcknowledgement(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica) throws Exception {
      if (!holdDeletionAck) {
        return;
      }
      ackPausedDn = dn;
      deletionData = replica.getBlockURI();
      deletionMeta = replica.getMetadataURI();
      org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.pauseIBR(dn);
      if (permanentAckLoss) {
        deletionDropper = new org.apache.hadoop.hdfs.server.datanode.DeletionReportLossTestUtil(dn,
            new org.apache.hadoop.hdfs.protocol.ExtendedBlock(
                cluster.getNamesystem(1).getBlockPoolId(),
                new org.apache.hadoop.hdfs.protocol.Block(replica)), periodicAckReport);
      }
    }

    private int verifyHeldDeletionAcknowledgement(DistributedFileSystem client, Path file,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock old, byte[] prefix,
        int active) throws Exception {
      if (!holdDeletionAck) {
        return active;
      }
      org.apache.hadoop.hdfs.server.datanode.DataNode dn = ackPausedDn;
      String uuid = dn.getDatanodeId().getDatanodeUuid();
      InetSocketAddress firstLiveAddress = cluster.getNameNode(active).getNameNodeAddress();
      InetSocketAddress secondLiveAddress = cluster.getNameNode(3 - active).getNameNodeAddress();
      GenericTestUtils.waitFor(() -> {
        try {
          return org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(dn.getFSDataset(), old.getBlockPoolId(), old.getBlockId()) == null
              && !Files.exists(java.nio.file.Paths.get(deletionData))
              && !Files.exists(java.nio.file.Paths.get(deletionMeta))
              && noFileDataReplicaFiles(dn, old)
              && (org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.
                  countPendingDeletionReports(dn, old) >= 2
                  || (periodicAckReport && deletionDropper.droppedAt(firstLiveAddress) > 0
                      && deletionDropper.droppedAt(secondLiveAddress) > 0));
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 50, 10000);
      assertTrue(org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
          hasRetainedCorruptStorage(cluster.getNamesystem(active), old, uuid));
      if (failoverAfterDelete) {
        active = 3 - active;
        promoteCleanupNameNode(active);
        assertTrue(org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
            hasRetainedCorruptStorage(cluster.getNamesystem(active), old, uuid));
      }
      assertTrue(client.isFileClosed(file));
      assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
      assertFalse(java.util.Arrays.stream(client.getClient().getLocatedBlocks(file.toString(), 0)
          .get(0).getLocations()).anyMatch(location -> location.getDatanodeUuid().equals(uuid)));
      int queued = org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.
          countPendingDeletionReports(dn, old);
      assertTrue(queued >= 2 || (periodicAckReport
          && deletionDropper.droppedAt(firstLiveAddress) > 0
          && deletionDropper.droppedAt(secondLiveAddress) > 0),
          "Exact notices must still be queued or be proven dropped on both live routes");
      assertNull(org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
          fetchReplicaInfo(dn.getFSDataset(), old.getBlockPoolId(), old.getBlockId()));
      if (periodicAckReport) {
        System.out.println("DELETION_ACK_NOTICES physicalDeleted=true mapAbsent=true queuedReports="
            + queued + " droppedFirst=" + deletionDropper.droppedAt(firstLiveAddress)
            + " droppedSecond=" + deletionDropper.droppedAt(secondLiveAddress)
            + " exclusionRetained=true advertised=false confirmedDataReadable=true"
            + " failoverAfterDelete=" + failoverAfterDelete + " active=" + active);
      } else {
        System.out.println("DELETION_ACK_HELD physicalDeleted=true mapAbsent=true queuedReports="
            + queued + " exclusionRetained=true advertised=false confirmedDataReadable=true"
            + " failoverAfterDelete=" + failoverAfterDelete + " active=" + active);
      }
      if (restartAfterDelete) {
        restartWithLostDeletionQueue(client, file, old, prefix, active, dn, queued);
        return active;
      }
      org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.resumeIBR(dn);
      ackPausedDn = null;
      final int observedActive = active;
      if (permanentAckLoss) {
        InetSocketAddress activeAddress = cluster.getNameNode(active).getNameNodeAddress();
        InetSocketAddress otherAddress = cluster.getNameNode(3 - active).getNameNodeAddress();
        GenericTestUtils.waitFor(() -> deletionDropper.droppedAt(activeAddress) > 0
            && deletionDropper.droppedAt(otherAddress) > 0, 50, 10000);
        assertTrue(org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
            hasRetainedCorruptStorage(cluster.getNamesystem(active), old, uuid));
        long reports = org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
            storageBlockReportCount(cluster.getNamesystem(active), uuid);
        assertTrue(reports > 0);
        System.out.println("DELETION_ACK_LOST activeDrops="
            + deletionDropper.droppedAt(activeAddress)
            + " otherDrops=" + deletionDropper.droppedAt(otherAddress)
            + " exclusionBeforeFullReport=true fullReportsBefore=" + reports);
        long periodicStart = 0;
        if (periodicAckReport) {
          int suppressed = deletionDropper.suppressedFullAt(activeAddress);
          GenericTestUtils.waitFor(() ->
              deletionDropper.suppressedFullAt(activeAddress) > suppressed,
              50, 10000);
          assertEquals(0, deletionDropper.forwardedFullAt(activeAddress));
          assertEquals(reports, org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
              storageBlockReportCount(cluster.getNamesystem(active), uuid));
          assertTrue(org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
              hasRetainedCorruptStorage(cluster.getNamesystem(active), old, uuid));
          System.out.println("DELETION_ACK_PERIODIC_BLOCKED suppressedAfterLoss=true forwarded=0"
              + " exclusionRetained=true countsUnchanged=true");
          periodicStart = Time.monotonicNow();
          periodicGateOpenedAt = periodicStart;
          deletionDropper.allowFullReports(); // No scheduler trigger or DN restart.
        } else {
          dn.triggerBlockReport(new org.apache.hadoop.hdfs.client.BlockReportOptions.Factory()
              .setNamenodeAddr(activeAddress).build());
        }
        GenericTestUtils.waitFor(() -> org.apache.hadoop.hdfs.server.blockmanagement.
            BlockManagerTestUtil.storageBlockReportCount(cluster.getNamesystem(observedActive),
                uuid)
                > reports && (!periodicAckReport
                    || deletionDropper.forwardedFullAt(activeAddress) > 0),
            50, 10000);
        if (periodicAckReport) {
          periodicReportWaitMs = Time.monotonicNow() - periodicStart;
          System.out.println("DELETION_ACK_PERIODIC intervalMs=2000 reportWaitMs="
              + periodicReportWaitMs + " forwarded="
              + deletionDropper.forwardedFullAt(activeAddress)
              + " forcedReport=false dnRestart=false oldDeletedStillDropped=true");
        }
        assertTrue(deletionDropper.droppedAt(activeAddress) > 0);
        assertTrue(deletionDropper.droppedAt(otherAddress) > 0);
        System.out.println("DELETION_ACK_FULL_REPORT nativeReportProcessed=true before=" + reports
            + " after=" + org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                storageBlockReportCount(cluster.getNamesystem(active), uuid)
            + " oldDeletedNotificationsStillDropped=true");
      }
      GenericTestUtils.waitFor(() -> !org.apache.hadoop.hdfs.server.blockmanagement.
          BlockManagerTestUtil.hasRetainedCorruptStorage(cluster.getNamesystem(observedActive),
              old, uuid), 50, 15000);
      System.out.println((permanentAckLoss ? "DELETION_ACK_RECOVERED" : "DELETION_ACK_RESUMED")
          + " exclusionCleared=true oldGeneration="
          + old.getGenerationStamp());
      return active;
    }

    private void restartWithLostDeletionQueue(DistributedFileSystem client, Path file,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock old, byte[] prefix, int active,
        org.apache.hadoop.hdfs.server.datanode.DataNode dn, int queued) throws Exception {
      String uuid = dn.getDatanodeId().getDatanodeUuid();
      assertTrue(queued >= 2);
      int index = cluster.getDataNodes().indexOf(dn);
      assertTrue(index >= 0);
      GenericTestUtils.LogCapturer registrationLog = GenericTestUtils.LogCapturer.captureLogs(
          org.slf4j.LoggerFactory.getLogger(org.apache.hadoop.hdfs.server.datanode.DataNode.class));
      GenericTestUtils.LogCapturer reportLog = GenericTestUtils.LogCapturer.captureLogs(
          org.slf4j.LoggerFactory.getLogger("BlockStateChange"));
      try {
        org.apache.hadoop.hdfs.MiniDFSCluster.DataNodeProperties stopped =
            cluster.stopDataNode(index);
        assertNotNull(stopped);
        assertFalse(dn.isDatanodeUp());
        // Never resume this instance's queued DELETED. A fresh DN has new actors/queues.
        ackPausedDn = null;
        registrationLog.clearOutput();
        reportLog.clearOutput();
        assertTrue(cluster.restartDataNode(stopped, true));
        org.apache.hadoop.hdfs.server.datanode.DataNode fresh = cluster.getDataNodes()
            .get(cluster.getDataNodes().size() - 1);
        assertNotSame(dn, fresh);
        GenericTestUtils.waitFor(() -> fresh.getDatanodeId() != null, 50, 10000);
        assertEquals(uuid, fresh.getDatanodeId().getDatanodeUuid());
        int activePort = cluster.getNameNode(active).getNameNodeAddress().getPort();
        GenericTestUtils.waitFor(() -> registrationLog.getOutput().lines().anyMatch(line ->
            line.contains("(Datanode Uuid " + uuid + ")")
                && line.contains("successfully registered with NN: ")
                && line.contains(":" + activePort))
            && reportLog.getOutput().lines().anyMatch(line -> line.contains("BLOCK* processReport")
                && line.contains("datanodeUuid=" + uuid))
            && org.apache.hadoop.test.MetricsAsserts.getLongCounter("BlockReportsNumOps",
                org.apache.hadoop.test.MetricsAsserts.getMetrics(fresh.getMetrics().name())) > 0
            && org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                storageBlockReportCount(cluster.getNamesystem(active), uuid) > 0
            && !org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                hasRetainedCorruptStorage(cluster.getNamesystem(active), old, uuid), 50, 15000);
        long fullReports = MetricsAsserts.getLongCounter("BlockReportsNumOps",
            org.apache.hadoop.test.MetricsAsserts.getMetrics(fresh.getMetrics().name()));
        assertTrue(client.isFileClosed(file));
        assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, file));
        System.out.println("DELETION_ACK_DN_RESTART oldInstanceStopped=true newInstance=true"
            + " uuidPreserved=true queuedBeforeStop=" + queued
            + " originalIbrNeverResumed=true nativeRegistration=true nativeProcessReport=true"
            + " autoFullReports=" + fullReports
            + " forcedFullReport=false exclusionCleared=true confirmedDataReadable=true"
            + " newQueuedOldReports=" + org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.
                countPendingDeletionReports(fresh, old) + " uuid=" + uuid);
      } finally {
        registrationLog.stopCapturing();
        reportLog.stopCapturing();
      }
    }

    @Override
    public void stopSendingPacketDownstream(String mirror) throws IOException {
      if (!dirtyTailArmed || !mirror.endsWith(":" + dirtyMirrorPort)
          || !dirtyGateCaptured.compareAndSet(false, true)) {
        return;
      }
      dirtyGateEntered.countDown();
      try {
        if (!releaseDirtyTail.await(30, TimeUnit.SECONDS)) {
          throw new IOException("Timed out at unacknowledged-tail mirror gate");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted unacknowledged-tail mirror gate", interrupted);
      }
      throw new IOException("Test mirror cut after observed unacknowledged tail");
    }

    private void createUnacknowledgedTail(org.apache.hadoop.fs.FSDataOutputStream output,
        org.apache.hadoop.hdfs.DFSOutputStream stream,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock block, byte[] tail) throws Exception {
      org.apache.hadoop.hdfs.protocol.DatanodeInfo[] pipeline = stream.getPipeline();
      assertNotNull(pipeline);
      assertEquals(3, pipeline.length);
      String headUuid = pipeline[0].getDatanodeUuid();
      String lastUuid = pipeline[2].getDatanodeUuid();
      org.apache.hadoop.hdfs.server.datanode.DataNode head = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(headUuid)).findFirst()
          .orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.DataNode last = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(lastUuid)).findFirst()
          .orElseThrow();
      dirtyMirrorPort = pipeline[2].getXferPort();
      dirtyStream = stream;
      dirtyWriter = java.util.concurrent.Executors.newSingleThreadExecutor();
      dirtyTailArmed = true;
      java.util.concurrent.Future<IOException> attempt = dirtyWriter.submit(() -> {
        try {
          output.write(tail);
          ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
              java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                  SyncFlag.UPDATE_LENGTH));
          return null;
        } catch (IOException failure) {
          return failure;
        }
      });
      assertTrue(dirtyGateEntered.await(10, TimeUnit.SECONDS));
      GenericTestUtils.waitFor(() -> {
        try {
          org.apache.hadoop.hdfs.server.datanode.ReplicaInfo first =
              org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                  fetchReplicaInfo(head.getFSDataset(), block.getBlockPoolId(), block.getBlockId());
          org.apache.hadoop.hdfs.server.datanode.ReplicaInfo end =
              org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                  fetchReplicaInfo(last.getFSDataset(), block.getBlockPoolId(), block.getBlockId());
          return first != null && end != null && first.getBytesOnDisk() > prefixLength
              && end.getBytesOnDisk() == prefixLength
              && Files.size(java.nio.file.Paths.get(first.getBlockURI())) >= first.getBytesOnDisk();
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 20, 5000);
      assertFalse(attempt.isDone(), "Tail must still lack a successful ACK");
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo first =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(head.getFSDataset(), block.getBlockPoolId(), block.getBlockId());
      System.out.println("RECOVERY_DIRTY_TAIL_GATE prefix=" + prefixLength + " headDisk="
          + first.getBytesOnDisk() + " headFileBytes="
          + Files.size(java.nio.file.Paths.get(first.getBlockURI())) + " lastDisk=" + prefixLength
          + " writerPending=true headUuid=" + headUuid + " lastUuid=" + lastUuid);
      org.apache.hadoop.hdfs.DFSTestUtil.abortStream(stream);
      dirtyWriterFailure = attempt.get(10, TimeUnit.SECONDS);
      assertNotNull(dirtyWriterFailure, "Unacknowledged tail writer must fail on client abort");
      dirtyWriter.shutdown();
      assertTrue(dirtyWriter.awaitTermination(5, TimeUnit.SECONDS));
      System.out.println("RECOVERY_DIRTY_WRITER prefix=" + prefixLength
          + " acknowledged=false clientAborted=true writerJoined=true");
    }

    private void cleanupDirtyTail() {
      dirtyTailArmed = false;
      releaseDirtyTail.countDown();
      if (dirtyStream != null) {
        try {
          org.apache.hadoop.hdfs.DFSTestUtil.abortStream(dirtyStream);
        } catch (IOException ignored) { }
      }
      if (dirtyWriter != null) {
        dirtyWriter.shutdownNow();
        try {
          assertTrue(dirtyWriter.awaitTermination(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new AssertionError(interrupted);
        }
      }
    }

    private void recordReplicaLengthsBeforeRecovery(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock old) {
      if (!lengthMatrix) {
        return;
      }
      java.util.Set<Long> lengths = new java.util.HashSet<>();
      int replicas = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
            org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                fetchReplicaInfo(dn.getFSDataset(), old.getBlockPoolId(), old.getBlockId());
        if (replica == null) {
          continue;
        }
        replicas++;
        if (dirtyTail) {
          assertTrue(replica.getGenerationStamp() >= old.getGenerationStamp());
        } else {
          assertEquals(old.getGenerationStamp(), replica.getGenerationStamp());
        }
        maxInputGeneration = Math.max(maxInputGeneration, replica.getGenerationStamp());
        assertTrue(replica.getBytesOnDisk() >= prefixLength);
        assertTrue(replica.getBytesOnDisk() <= 4096);
        lengths.add(replica.getBytesOnDisk());
        System.out.println("RECOVERY_LENGTH_REPLICA prefix=" + prefixLength
            + " uuid=" + dn.getDatanodeId().getDatanodeUuid() + " state=" + replica.getState()
            + " generation=" + replica.getGenerationStamp() + " bytesOnDisk="
            + replica.getBytesOnDisk() + " visible=" + replica.getVisibleLength());
      }
      assertTrue(replicas >= 3);
      if (dirtyTail) {
        assertTrue(lengths.size() > 1, "Actual lease-recovery input must remain unequal");
      }
      System.out.println("RECOVERY_LENGTH_INPUT prefix=" + prefixLength + " blockSize=4096"
          + " replicas=" + replicas + " distinctDiskLengths=" + lengths.size()
          + " fullBlock=" + (prefixLength == 4096));
    }

    private void verifyCapturedSnapshot(DistributedFileSystem client, byte[] expected,
        String stage) throws Exception {
      if (!snapshotTail) {
        return;
      }
      assertNotNull(capturedSnapshot);
      if (snapshotDeletedDuringCopy) {
        assertFalse(client.exists(capturedSnapshot));
        System.out.println("COPY_SNAPSHOT_ABSENT stage=" + stage + " prefix=" + prefixLength);
        return;
      }
      assertEquals(expected.length, client.getFileStatus(capturedSnapshot).getLen());
      // Ordinary DFS reads validate the data checksums on the selected DataNode.
      assertArrayEquals(expected,
          org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, capturedSnapshot));
      System.out.println("RECOVERY_SNAPSHOT prefix=" + prefixLength + " stage=" + stage
          + " length=" + expected.length + " capturedOpenFile=true bytesVerified=true");
    }

    private void verifyDirtyTailChecksums(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock current) throws Exception {
      verifyDirtyTailChecksums(current, 3);
    }

    private void verifyDirtyTailChecksums(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock current, int minimumCopies) throws Exception {
      if (!dirtyTail) {
        return;
      }
      int checked = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
            org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                fetchReplicaInfo(dn.getFSDataset(), current.getBlockPoolId(), current.getBlockId());
        if (replica == null || replica.getState() != org.apache.hadoop.hdfs.server.common.
            HdfsServerConstants.ReplicaState.FINALIZED) {
          continue;
        }
        assertEquals(current.getGenerationStamp(), replica.getGenerationStamp());
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(replica.getBlockURI()));
        assertEquals(current.getNumBytes(), data.length);
        try (java.io.DataInputStream metadata = new java.io.DataInputStream(
            Files.newInputStream(java.nio.file.Paths.get(replica.getMetadataURI())))) {
          org.apache.hadoop.util.DataChecksum checksum =
              org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.readHeader(metadata)
                  .getChecksum();
          assertTrue(checksum.getBytesPerChecksum() > 0);
          assertTrue(checksum.getChecksumSize() > 0);
          long expected = org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.getHeaderSize()
              + ((current.getNumBytes() + checksum.getBytesPerChecksum() - 1)
                  / checksum.getBytesPerChecksum()) * checksum.getChecksumSize();
          assertEquals(expected, Files.size(java.nio.file.Paths.get(replica.getMetadataURI())));
          byte[] sums = metadata.readAllBytes();
          checksum.verifyChunkedSums(java.nio.ByteBuffer.wrap(data), java.nio.ByteBuffer.wrap(sums),
              replica.getBlockURI().toString(), 0);
          System.out.println("RECOVERY_DIRTY_CHECKSUM_REPLICA prefix=" + prefixLength
              + " uuid=" + dn.getDatanodeId().getDatanodeUuid() + " dataLength=" + data.length
              + " metadataLength=" + expected + " bytesPerChecksum="
                  + checksum.getBytesPerChecksum()
              + " checksumSize=" + checksum.getChecksumSize() + " allChunksVerified=true");
        }
        checked++;
      }
      assertTrue(checked >= minimumCopies);
      System.out.println("RECOVERY_DIRTY_CHECKSUMS prefix=" + prefixLength + " replicas=" + checked
          + " dataAndMetadataReadOnly=true exactMetadataLength=true "
          + "allChunkChecksumsVerified=true");
    }

    private org.apache.hadoop.hdfs.protocol.ExtendedBlock[] withEarlierBlocks(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock... lastBlocks) {
      List<org.apache.hadoop.hdfs.protocol.ExtendedBlock> allowed = new ArrayList<>(earlierBlocks);
      java.util.Collections.addAll(allowed, lastBlocks);
      return allowed.toArray(new org.apache.hadoop.hdfs.protocol.ExtendedBlock[0]);
    }

    private byte[] lastBlockBytes(byte[] fileBytes) {
      return java.util.Arrays.copyOfRange(fileBytes, earlierBlockCount * 4096, fileBytes.length);
    }

    private void verifyEarlierBlocks(DistributedFileSystem client, Path file, String stage)
        throws Exception {
      if (earlierBlockCount == 0) {
        return;
      }
      GenericTestUtils.waitFor(() -> {
        try {
          List<org.apache.hadoop.hdfs.protocol.LocatedBlock> blocks = client.getClient()
              .getLocatedBlocks(file.toString(), 0).getLocatedBlocks();
          if (blocks.size() != earlierBlockCount + 1) {
            return false;
          }
          for (int i = 0; i < earlierBlockCount; i++) {
            org.apache.hadoop.hdfs.protocol.DatanodeInfo[] locations = blocks.get(i).getLocations();
            if (locations.length != 3 || java.util.Arrays.stream(locations)
                .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count() != 2
                || java.util.Arrays.stream(locations)
                    .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count() != 1) {
              return false;
            }
          }
          return true;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> live = client.getClient()
          .getLocatedBlocks(file.toString(), 0).getLocatedBlocks();
      assertEquals(earlierBlockCount + 1, live.size());
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> snapshot = capturedSnapshot != null
          && client.exists(capturedSnapshot) ? client.getClient()
              .getLocatedBlocks(capturedSnapshot.toString(), 0).getLocatedBlocks() : null;
      for (int i = 0; i < earlierBlockCount; i++) {
        org.apache.hadoop.hdfs.protocol.ExtendedBlock saved = earlierBlocks.get(i);
        assertEquals(saved, live.get(i).getBlock());
        assertEquals(4096, live.get(i).getBlockSize());
        assertEquals(i * 4096L, live.get(i).getStartOffset());
        assertTrue(live.get(i).isProfileMovementRequired());
        if (snapshot != null) {
          assertEquals(saved, snapshot.get(i).getBlock());
        }
        int replicas = 0;
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
              org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                  fetchReplicaInfo(dn.getFSDataset(), saved.getBlockPoolId(), saved.getBlockId());
          if (replica == null) {
            continue;
          }
          assertEquals(HdfsServerConstants.ReplicaState.FINALIZED,
              replica.getState());
          assertEquals(saved.getGenerationStamp(), replica.getGenerationStamp());
          assertEquals(4096, replica.getNumBytes());
          assertArrayEquals(earlierBytes.get(i),
              Files.readAllBytes(java.nio.file.Paths.get(replica.getBlockURI())));
          replicas++;
        }
        assertEquals(3, replicas);
        verifyDirtyTailChecksums(saved);
        System.out.println("MULTIBLOCK_EARLIER lastPrefix=" + prefixLength + " stage=" + stage
            + " index=" + i + " blockId=" + saved.getBlockId()
            + " generation=" + saved.getGenerationStamp() + " bytes=4096 replicas=3"
            + " idsGenerationsDataAllCrcAndGeoUnchanged=true");
      }
    }

    private void verifyOnlyFixtureBlockFiles(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock current) throws Exception {
      if (!lengthMatrix) {
        return;
      }
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(current));
      if (earlierBlockCount > 0) {
        System.out.println("MULTIBLOCK_VOLUME_SWEEP lastPrefix=" + prefixLength
            + " blocks=" + (earlierBlockCount + 1) + " onlyExpectedIdsAndGenerations=true");
        return;
      }
      System.out.println("RECOVERY_LENGTH_VOLUME_SWEEP prefix=" + prefixLength
          + " onlyExpectedBlockIdAndGeneration=true emptyTailBlockFilesAbsent=true");
    }

    private void verifyAllowedFixtureBlockFiles(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock... blocks) throws Exception {
      java.util.Set<String> allowed = new java.util.HashSet<>();
      java.util.Set<String> unexpectedSeen = new java.util.HashSet<>();
      for (org.apache.hadoop.hdfs.protocol.ExtendedBlock block : blocks) {
        String data = block.getLocalBlock().getBlockName();
        allowed.add(data);
        allowed.add(data + "_" + block.getGenerationStamp() + ".meta");
      }
      GenericTestUtils.waitFor(() -> {
        try {
          for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
            try (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences
                volumes = dn.getFSDataset().getFsVolumeReferences()) {
              for (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi volume : volumes) {
                try (java.util.stream.Stream<java.nio.file.Path> paths =
                    Files.walk(java.nio.file.Paths.get(volume.getBaseURI()))) {
                  if (paths.anyMatch(path -> Files.isRegularFile(path)
                      && path.getFileName().toString().startsWith("blk_")
                      && !allowed.contains(path.getFileName().toString())
                      && recordUnexpectedFixtureFile(dn, path, unexpectedSeen))) {
                    return false;
                  }
                }
              }
            }
          }
          return true;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);

    }

    private boolean recordUnexpectedFixtureFile(
        org.apache.hadoop.hdfs.server.datanode.DataNode dn, java.nio.file.Path path,
        java.util.Set<String> seen) {
      if (seen.add(path.toString())) {
        System.out.println("COPY_VOLUME_UNEXPECTED prefix=" + prefixLength + " uuid="
            + dn.getDatanodeId().getDatanodeUuid() + " path=" + path);
      }
      return true;
    }

    private void verifyRetainedCopyBlock(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock block, byte[] expected, String stage)
        throws Exception {
      verifyRetainedCopyBlock(block, expected, stage, 3);
    }

    private void verifyRetainedCopyBlock(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock block, byte[] expected, String stage,
        int minimumCopies) throws Exception {
      int checked = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
            org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                fetchReplicaInfo(dn.getFSDataset(), block.getBlockPoolId(), block.getBlockId());
        if (replica == null) {
          continue;
        }
        assertEquals(HdfsServerConstants.ReplicaState.FINALIZED,
            replica.getState());
        assertEquals(block.getGenerationStamp(), replica.getGenerationStamp());
        assertArrayEquals(expected,
            Files.readAllBytes(java.nio.file.Paths.get(replica.getBlockURI())));
        checked++;
      }
      assertTrue(checked >= minimumCopies && checked <= 3);
      verifyDirtyTailChecksums(block, minimumCopies);
      System.out.println("RECOVERY_COPY_BLOCK prefix=" + prefixLength + " stage=" + stage
          + " blockId=" + block.getBlockId() + " generation=" + block.getGenerationStamp()
          + " physicalLength=" + expected.length + " replicas=" + checked
          + " directDataAndAllChunksVerified=true");
    }

    private int finishInFlightCopyReply(DistributedFileSystem client, Path file,
        byte[] prefix, org.apache.hadoop.hdfs.protocol.ExtendedBlock retained, int firstActive)
        throws Exception {
      GenericTestUtils.waitFor(() -> copyRequestPath != null
          && copyRequestPath.heldResponseBytes() > 0, 20, 5000);
      assertEquals(0, copyRequestPath.forwardedHeldResponseBytes());
      assertEquals(1, copyStaleUpdatesApplied.get());
      assertFalse(client.isFileClosed(file));
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      assertTrue(oldWorker.isAlive());
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(copyPeerUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo source =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              peer.getFSDataset(), retained.getBlockPoolId(), copySourceId);
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo target =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              peer.getFSDataset(), retained.getBlockPoolId(), copyTargetId);
      assertNotNull(source);
      assertNotNull(target);
      assertEquals(retained.getGenerationStamp(), source.getGenerationStamp());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          source.getState());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          target.getState());
      assertEquals(copyOldRecoveryId, target.getGenerationStamp());
      assertEquals(prefixLength - 1, target.getNumBytes());
      verifyCapturedSnapshot(client, prefix, "copy-reply-held");
      verifyEarlierBlocks(client, file, "copy-reply-held");
      System.out.println("COPY_REPLY_HELD prefix=" + prefixLength + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " sourceGeneration=" + source.getGenerationStamp()
          + " recoveryId=" + copyOldRecoveryId + " heldBytes=" + copyRequestPath.heldResponseBytes()
          + " targetFinalized=true sourcePreserved=true peerMutations=1 fileOpen=true "
          + "oldWorkerAlive=true");
      if (checkpointAfterCopyReply) {
        return finishUncommittedCopyImage(client, file, prefix, retained, true, firstActive);
      }
      int next = firstActive == 1 ? 2 : 1;
      promoteCleanupNameNode(next);
      assertEquals(HAServiceState.STANDBY, state(firstActive));
      assertTrue(oldWorker.isAlive());
      assertFalse(client.isFileClosed(file));
      verifyCapturedSnapshot(client, prefix, "copy-reply-new-active-open");
      verifyEarlierBlocks(client, file, "copy-reply-new-active-open");
      GenericTestUtils.waitFor(() -> {
        try {
          return client.recoverLease(file);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      assertTrue(client.isFileClosed(file));
      org.apache.hadoop.hdfs.protocol.ExtendedBlock closed = lastFileDataBlock(client, file);
      assertEquals(copyTargetId, closed.getBlockId());
      assertTrue(closed.getGenerationStamp() > copyOldRecoveryId);
      assertTrue(oldWorker.isAlive());
      assertEquals(0, copyRequestPath.forwardedHeldResponseBytes());
      assertEquals(1, copyStaleUpdatesApplied.get());
      verifyCapturedSnapshot(client, prefix, "copy-reply-new-active-closed");
      verifyEarlierBlocks(client, file, "copy-reply-new-active-closed");
      // Route the old worker's eventual commit to an ACTIVE service, rather
      // than relying on a StandbyException to make the delayed result harmless.
      promoteCleanupNameNode(firstActive);
      assertEquals(HAServiceState.STANDBY, state(next));
      assertTrue(client.isFileClosed(file));
      assertTrue(oldWorker.isAlive());
      assertEquals(closed, lastFileDataBlock(client, file));
      namesystemLog.clearOutput();
      recoveryLog.clearOutput();
      copyRequestPath.holdResponses(false);
      oldWorker.join(15000);
      assertFalse(oldWorker.isAlive());
      assertTrue(copyRequestPath.forwardedHeldResponseBytes() > 0);
      assertEquals(1, copyStaleUpdatesApplied.get());
      assertFalse(recoveryLog.getOutput().contains("SocketTimeoutException"),
          recoveryLog.getOutput());
      assertTrue(namesystemLog.getOutput().lines().anyMatch(line ->
          line.contains("commitBlockSynchronization(oldBlock=" + retained.getBlockPoolId()
              + ":blk_" + copySourceId + "_" + retained.getGenerationStamp())
          && line.contains("newgenerationstamp=" + copyOldRecoveryId + ",")),
          "Late old commit must reach the re-promoted active");
      org.apache.hadoop.hdfs.protocol.ExtendedBlock after = lastFileDataBlock(client, file);
      assertEquals(closed, after);
      assertEquals(closed.getNumBytes(), after.getNumBytes());
      assertTrue(client.isFileClosed(file));
      verifyCapturedSnapshot(client, prefix, "copy-reply-late-commit");
      verifyEarlierBlocks(client, file, "copy-reply-late-commit");
      copyInFlightArmed = false;
      System.out.println("COPY_REPLY_DONE prefix=" + prefixLength + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
          + " newRecoveryId=" + closed.getGenerationStamp() + " forwardedBytes="
          + copyRequestPath.forwardedHeldResponseBytes()
          + " oldCommitReachedActive=true peerMutations=1 oldWorkerJoined=true"
          + " socketTimeout=false newerCloseBeforeRelease=true rollback=false");
      return firstActive;
    }

    private void assertNoUncommittedCopyTarget(String stage,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock source) throws Exception {
      org.apache.hadoop.hdfs.protocol.ExtendedBlock target = new org.apache.hadoop.hdfs.protocol.
          ExtendedBlock(source.getBlockPoolId(), copyTargetId, prefixLength - 1, copyOldRecoveryId);
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        assertTrue(noFileDataReplicaFiles(dn, target),
            "No target replica may mask missing truncate-source metadata at " + stage);
      }
      System.out.println("UC_COPY_TARGET_ABSENT stage=" + stage + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " allDatanodeMapsAndFilesAbsent=true");
    }

    private void assertPendingCopyTarget(String stage,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock retained, byte[] prefix) throws Exception {
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(copyPeerUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo target =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              peer.getFSDataset(), retained.getBlockPoolId(), copyTargetId);
      assertNotNull(target);
      assertEquals(copyOldRecoveryId, target.getGenerationStamp());
      assertEquals(prefixLength - 1, target.getNumBytes());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          target.getState());
      verifyRetainedCopyBlock(new org.apache.hadoop.hdfs.protocol.ExtendedBlock(
          retained.getBlockPoolId(), copyTargetId, prefixLength - 1, copyOldRecoveryId),
          lastBlockBytes(java.util.Arrays.copyOf(prefix, prefix.length - 1)), stage, 1);
      assertEquals(1, copyStaleUpdatesApplied.get());
      assertEquals(0, copyRequestPath.forwardedHeldResponseBytes());
      assertTrue(copyRequestPath.heldResponseBytes() > 0);
      System.out.println("PENDING_COPY_TARGET stage=" + stage + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
          + " targetFinalized=true originalReplyHeld=true dataAndCrcVerified=true");
    }

    private void verifyPendingCopySource(String stage,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock retained, byte[] prefix,
        boolean completedCopy) throws Exception {
      int count = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        String uuid = dn.getDatanodeId().getDatanodeUuid();
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo source =
            FsDatasetTestUtil.fetchReplicaInfo(
                dn.getFSDataset(), retained.getBlockPoolId(), copySourceId);
        if (source == null) {
          continue;
        }
        assertTrue(pendingCopySourcePeers.containsKey(uuid));
        assertEquals(retained.getGenerationStamp(), source.getGenerationStamp());
        assertTrue(source.getState() == org.apache.hadoop.hdfs.server.common.HdfsServerConstants.
            ReplicaState.FINALIZED || source.getState() == org.apache.hadoop.hdfs.server.common.
            HdfsServerConstants.ReplicaState.RUR);
        byte[] data = Files.readAllBytes(java.nio.file.Paths.get(source.getBlockURI()));
        assertArrayEquals(pendingCopySourceBytes, data);
        try (java.io.DataInputStream metadata = new java.io.DataInputStream(
            Files.newInputStream(java.nio.file.Paths.get(source.getMetadataURI())))) {
          org.apache.hadoop.util.DataChecksum checksum =
              org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.readHeader(metadata)
                  .getChecksum();
          long expected = org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.getHeaderSize()
              + ((data.length + checksum.getBytesPerChecksum() - 1)
                  / checksum.getBytesPerChecksum()) * checksum.getChecksumSize();
          assertEquals(expected, Files.size(java.nio.file.Paths.get(source.getMetadataURI())));
          checksum.verifyChunkedSums(java.nio.ByteBuffer.wrap(data),
              java.nio.ByteBuffer.wrap(metadata.readAllBytes()), source.getBlockURI().toString(),
              0);
        }
        count++;
      }
      assertEquals(3, count);
      if (completedCopy) {
        assertPendingCopyTarget(stage, retained, prefix);
      } else {
        assertNoUncommittedCopyTarget(stage, retained);
      }
      String marker = snapshotDeletedDuringCopy
          ? "COPY_SOURCE_WITHOUT_SNAPSHOT" : "COPY_SOURCE_WITH_SNAPSHOT";
      System.out.println(marker + " stage=" + stage + " prefix=" + prefixLength
          + " sourceId=" + copySourceId + " targetId=" + copyTargetId
          + " physicalCopies=3 originalPeerSet=true dataAndAllCrc=true targetAbsent="
          + !completedCopy + " targetCopies=" + (completedCopy ? 1 : 0));
    }

    private void deletePendingCopySnapshot(DistributedFileSystem client, Path file,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock retained, byte[] prefix,
        boolean completedCopy, String stage) throws Exception {
      assertFalse(snapshotDeletedDuringCopy);
      assertTrue(client.exists(capturedSnapshot));
      client.deleteSnapshot(file.getParent(), "acknowledged");
      snapshotDeletedDuringCopy = true;
      assertFalse(client.exists(capturedSnapshot));
      assertFalse(client.isFileClosed(file));
      verifyPendingCopySource(stage, retained, prefix, completedCopy);
    }

    private int finishDeletedSnapshotCopy(DistributedFileSystem client, Path file,
        byte[] truncated, org.apache.hadoop.hdfs.protocol.ExtendedBlock retained,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock current, int activeIndex) throws Exception {
      assertTrue(snapshotDeletedDuringCopy);
      assertFalse(client.exists(capturedSnapshot));
      assertFileDataReplicas(client, file, truncated, awaitFileDataReplicas(client, file, true));
      int next = activeIndex == 1 ? 2 : 1;
      promoteCleanupNameNode(next);
      assertFalse(client.exists(capturedSnapshot));
      assertTrue(client.isFileClosed(file));
      assertFileDataReplicas(client, file, truncated, awaitFileDataReplicas(client, file, true));
      GenericTestUtils.waitFor(() -> {
        try {
          for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
            if (!noFileDataReplicaFiles(dn, retained)) {
              return false;
            }
          }
          return true;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(current));
      verifyRetainedCopyBlock(current, lastBlockBytes(truncated), "no-snapshot-live-after-gc");
      verifyEarlierBlocks(client, file, "no-snapshot-after-gc");
      System.out.println("COPY_LAST_SNAPSHOT_DONE prefix=" + prefixLength
          + " sourceId=" + copySourceId + " targetId=" + copyTargetId
          + " snapshotDeletedBeforeImage=" + deleteSnapshotBeforeCopyImage
          + " snapshotDeletedAfterImage=" + deleteSnapshotAfterCopyImage
          + " sourceKeptUntilRecovery=true coldRecovery=true"
          + " oldInitReleasedAfterClose=" + !checkpointAfterCopyReply
          + " lateSuccessReplyReleasedAfterClose=" + checkpointAfterCopyReply
          + " noSourceResurrection=true rf3Geo2plus1=true"
          + " secondFailover=true allVolumesSwept=true earlierBlocksPreserved=true");
      return next;
    }

    // Keep the ordered setup, fault injection, verification and teardown together.
    @SuppressWarnings("checkstyle:MethodLength")
    private int finishUncommittedCopyImage(DistributedFileSystem client, Path file,
        byte[] prefix, org.apache.hadoop.hdfs.protocol.ExtendedBlock retained,
        boolean completedCopy, int originalActive) throws Exception {
      if (completedCopy) {
        promoteCleanupNameNode(0);
      } else {
        assertTrue(copyInitEntered.await(5, TimeUnit.SECONDS));
      }
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      assertTrue(oldWorker.isAlive());
      assertEquals(completedCopy ? 1 : 0, copyStaleUpdatesApplied.get());
      assertFalse(client.isFileClosed(file));
      if (completedCopy) {
        assertPendingCopyTarget("before-checkpoint", retained, prefix);
      } else {
        assertNoUncommittedCopyTarget("before-checkpoint", retained);
      }
      assertFalse(deleteSnapshotBeforeCopyImage && deleteSnapshotAfterCopyImage);
      if (deleteSnapshotBeforeCopyImage || deleteSnapshotAfterCopyImage) {
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> sourceBlocks =
            awaitFileDataReplicas(client, capturedSnapshot, true);
        assertEquals(retained.getBlockId(),
            lastFileDataBlock(sourceBlocks).getBlock().getBlockId());
        for (org.apache.hadoop.hdfs.protocol.DatanodeInfo dn :
            lastFileDataBlock(sourceBlocks).getLocations()) {
          pendingCopySourcePeers.put(dn.getDatanodeUuid(), dn.getNetworkLocation());
        }
        assertEquals(3, pendingCopySourcePeers.size());
        if (deleteSnapshotBeforeCopyImage) {
          deletePendingCopySnapshot(client, file, retained, prefix, completedCopy,
              "snapshot-deleted-before-image");
        } else {
          assertTrue(client.exists(capturedSnapshot));
          verifyPendingCopySource("snapshot-present-before-image", retained, prefix, completedCopy);
        }
      }
      verifyCapturedSnapshot(client, prefix, "uc-copy-init-held");
      verifyEarlierBlocks(client, file, "uc-copy-init-held");
      long previous = imageTxId(newestProcessImage());
      long txid;
      long snapshotDeleteTxid = -1;
      java.nio.file.Path preserved;
      try (DistributedFileSystem warm = isolatedSnapshotProcessClient()) {
        assertEquals(HAServiceState.ACTIVE, warm.getClient().getNamenode().getHAServiceState());
        assertFalse(warm.isFileClosed(file));
        assertTrue(warm.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.
            SafeModeAction.SAFEMODE_ENTER));
        try {
          warm.saveNamespace();
        } finally {
          warm.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
        }
        java.nio.file.Path image = newestProcessImage();
        txid = imageTxId(image);
        assertTrue(txid > previous);
        preserved = processLogDirectory.resolve("uc-copy-image-" + txid + ".fsimage");
        Files.copy(image, preserved, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        assertFalse(warm.isFileClosed(file));
        if (deleteSnapshotAfterCopyImage) {
          assertTrue(warm.exists(capturedSnapshot),
              "The saved image must still retain the snapshot");
          deletePendingCopySnapshot(warm, file, retained, prefix, completedCopy,
              "snapshot-deleted-after-image");
          snapshotDeleteTxid = warm.getClient().getNamenode().getCurrentEditLogTxid();
          assertTrue(snapshotDeleteTxid > txid);
          assertEquals(txid, imageTxId(newestProcessImage()));
          assertEquals(-1L, Files.mismatch(preserved, newestProcessImage()));
          System.out.println("COPY_DELETE_AFTER_IMAGE savedTxid=" + txid
              + " deleteBoundaryTxid=" + snapshotDeleteTxid
              + " snapshotInImage=true snapshotAbsentNow=true imageUnchanged=true"
              + " targetCopies=" + (completedCopy ? 1 : 0));
        }
      }
      String hash = org.apache.hadoop.util.StringUtils.byteToHexString(java.security.MessageDigest
          .getInstance("SHA-256").digest(Files.readAllBytes(preserved)));
      Process warm = nameNodeProcess;
      long session = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
      System.out.println("UC_COPY_IMAGE_SAVED lastPrefix=" + prefixLength + " previousTxid="
          + previous
          + " savedTxid=" + txid + " warmPid=" + warm.pid() + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
          + " fileOpen=true completedCopy=" + completedCopy + " imageSha256=" + hash + " artifact="
              + preserved);
      warm.destroyForcibly();
      assertTrue(warm.waitFor(5, TimeUnit.SECONDS));
      assertNotEquals(0, warm.exitValue());
      int takeover = nextActive(0);
      assertFalse(client.isFileClosed(file));
      if (completedCopy) {
        assertPendingCopyTarget("hot-takeover", retained, prefix);
      } else {
        assertNoUncommittedCopyTarget("hot-takeover", retained);
      }
      if (snapshotDeletedDuringCopy) {
        verifyPendingCopySource("hot-takeover-without-snapshot", retained, prefix, completedCopy);
      }
      verifyCapturedSnapshot(client, prefix, "uc-copy-after-crash");
      healOldJournalPathsAndRestart(warm);
      healActiveSideZooKeeper(session);
      assertNotEquals(warm.pid(), nameNodeProcess.pid());
      java.nio.file.Path logPath = processLogDirectory.resolve("namenode-process-" + processLaunches
          + ".log");
      assertTrue(Files.readString(logPath).contains("Loaded image for txid " + txid + " from "));
      promoteCleanupNameNode(0);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock closed;
      try (DistributedFileSystem cold = isolatedSnapshotProcessClient()) {
        assertEquals(HAServiceState.ACTIVE, cold.getClient().getNamenode().getHAServiceState());
        assertFalse(cold.isFileClosed(file));
        awaitFileDataStorage(cold, 5);
        if (snapshotDeletedDuringCopy) {
          verifyPendingCopySource("cold-image-without-snapshot", retained, prefix, completedCopy);
          assertFalse(cold.exists(capturedSnapshot));
        } else {
          awaitFileDataReplicas(cold, capturedSnapshot, true);
        }
        if (deleteSnapshotAfterCopyImage) {
          long applied = cold.getClient().getNamenode().getCurrentEditLogTxid();
          assertTrue(applied >= snapshotDeleteTxid);
          assertFalse(cold.exists(capturedSnapshot));
          System.out.println("COPY_DELETE_REPLAYED savedTxid=" + txid
              + " deleteBoundaryTxid=" + snapshotDeleteTxid + " appliedTxid=" + applied
              + " snapshotAbsent=true source3Preserved=true targetCopies="
              + (completedCopy ? 1 : 0));
        }
        verifyCapturedSnapshot(cold, prefix, "uc-copy-cold-open");
        verifyEarlierBlocks(cold, file, "uc-copy-cold-open");
        if (completedCopy) {
          assertPendingCopyTarget("cold-before-recovery", retained, prefix);
        } else {
          assertNoUncommittedCopyTarget("cold-before-recovery", retained);
        }
        System.out.println("UC_COPY_IMAGE_COLD savedTxid=" + txid + " warmPid=" + warm.pid()
            + " coldPid=" + nameNodeProcess.pid() + " directRpcPort=" + cold.getUri().getPort()
            + " takeover=" + takeover + " fileStillOpen=true completedCopy=" + completedCopy
                + " imageLoadSeen=true"
            + " log=" + logPath);
        GenericTestUtils.waitFor(() -> {
          try {
            return cold.recoverLease(file);
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 20000);
        assertTrue(cold.isFileClosed(file));
        closed = lastFileDataBlock(cold, file);
        assertEquals(copyTargetId, closed.getBlockId());
        assertEquals(prefixLength - 1, closed.getNumBytes());
        assertTrue(closed.getGenerationStamp() > copyOldRecoveryId);
        assertArrayEquals(java.util.Arrays.copyOf(prefix, prefix.length - 1),
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(cold, file));
        verifyCapturedSnapshot(cold, prefix, "uc-copy-cold-closed");
        verifyEarlierBlocks(cold, file, "uc-copy-cold-closed");
      }
      assertTrue(oldWorker.isAlive());
      assertEquals(completedCopy ? 1 : 0, copyStaleUpdatesApplied.get());
      recoveryLog.clearOutput();
      if (completedCopy) {
        promoteCleanupNameNode(originalActive);
        namesystemLog.clearOutput();
        copyRequestPath.holdResponses(false);
      } else {
        releaseCopyInit.countDown();
      }
      oldWorker.join(15000);
      assertFalse(oldWorker.isAlive());
      assertEquals(completedCopy ? 1 : 0, copyStaleUpdatesApplied.get());
      assertFalse(recoveryLog.getOutput().contains("SocketTimeoutException"),
          recoveryLog.getOutput());
      assertEquals(closed, lastFileDataBlock(client, file));
      if (completedCopy) {
        assertTrue(copyRequestPath.forwardedHeldResponseBytes() > 0);
        assertTrue(namesystemLog.getOutput().lines().anyMatch(line ->
            line.contains("commitBlockSynchronization(oldBlock=" + retained.getBlockPoolId()
                + ":blk_" + copySourceId + "_" + retained.getGenerationStamp())
                && line.contains("newgenerationstamp=" + copyOldRecoveryId + ",")),
            "Late successful COPY must reach the re-promoted original active");
        assertTrue(client.isFileClosed(file));
        assertEquals(closed, lastFileDataBlock(client, file));
        verifyCapturedSnapshot(client, prefix, "copy-image-late-reply");
        verifyEarlierBlocks(client, file, "copy-image-late-reply");
      }
      copyInFlightArmed = false;
      System.out.println("UC_COPY_IMAGE_DONE lastPrefix=" + prefixLength + " sourceId="
          + copySourceId
          + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
          + " newRecoveryId=" + closed.getGenerationStamp()
          + " completedCopy=" + completedCopy
          + " coldRecoveredBeforeRelease=true oldWorkerJoined=true noRollback=true");
      return completedCopy ? originalActive : 0;
    }

    private int finishInFlightCopyTruncate(DistributedFileSystem client, Path file,
        byte[] prefix, org.apache.hadoop.hdfs.protocol.ExtendedBlock retained, int firstActive)
        throws Exception {
      if (checkpointUncommittedCopy) {
        return finishUncommittedCopyImage(client, file, prefix, retained, false, firstActive);
      }
      if (copyReplyHold) {
        return finishInFlightCopyReply(client, file, prefix, retained, firstActive);
      }
      GenericTestUtils.waitFor(() -> copyRequestPath != null
          && copyRequestPath.heldRequestBytes() > 0, 20, 5000);
      assertEquals(0, copyRequestPath.forwardedHeldRequestBytes());
      assertEquals(0, copyStaleUpdatesApplied.get());
      assertFalse(client.isFileClosed(file));
      Thread oldWorker = oldRecoveryThread.get();
      assertNotNull(oldWorker);
      assertTrue(oldWorker.isAlive());
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(copyPeerUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo source =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              peer.getFSDataset(), retained.getBlockPoolId(), copySourceId);
      assertNotNull(source);
      assertEquals(retained.getGenerationStamp(), source.getGenerationStamp());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.RUR,
          source.getState());
      assertNull(org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
          fetchReplicaInfo(peer.getFSDataset(), retained.getBlockPoolId(), copyTargetId));
      verifyCapturedSnapshot(client, prefix, "copy-request-held");
      verifyEarlierBlocks(client, file, "copy-request-held");
      System.out.println("COPY_INFLIGHT_HELD prefix=" + prefixLength + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " sourceGeneration=" + source.getGenerationStamp()
          + " recoveryId=" + copyOldRecoveryId + " heldBytes=" + copyRequestPath.heldRequestBytes()
          + " peerTargetAbsent=true fileOpen=true oldWorkerAlive=true");
      int next = firstActive == 1 ? 2 : 1;
      promoteCleanupNameNode(next);
      assertEquals(HAServiceState.STANDBY, state(firstActive));
      assertTrue(oldWorker.isAlive());
      assertFalse(client.isFileClosed(file));
      verifyCapturedSnapshot(client, prefix, "copy-new-active-open");
      verifyEarlierBlocks(client, file, "copy-new-active-open");
      GenericTestUtils.waitFor(() -> {
        try {
          return client.recoverLease(file);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      assertTrue(client.isFileClosed(file));
      org.apache.hadoop.hdfs.protocol.ExtendedBlock closed = lastFileDataBlock(client, file);
      assertEquals(copyTargetId, closed.getBlockId());
      assertTrue(closed.getGenerationStamp() > copyOldRecoveryId);
      assertTrue(oldWorker.isAlive(), "Old request must remain pending after newer close");
      assertEquals(0, copyRequestPath.forwardedHeldRequestBytes());
      assertEquals(0, copyStaleUpdatesApplied.get());
      verifyCapturedSnapshot(client, prefix, "copy-new-active-closed");
      verifyEarlierBlocks(client, file, "copy-new-active-closed");
      datasetLog.clearOutput();
      recoveryLog.clearOutput();
      copyRequestPath.holdRequests(false);
      oldWorker.join(15000);
      assertFalse(oldWorker.isAlive());
      assertTrue(copyRequestPath.forwardedHeldRequestBytes() > 0);
      assertEquals(0, copyStaleUpdatesApplied.get());
      String server = datasetLog.getOutput();
      assertTrue(server.lines().anyMatch(line -> line.contains("updateReplica: ")
          && line.contains(", recoveryId=" + copyOldRecoveryId + ",")
          && line.contains("blk_" + copySourceId + "_" + retained.getGenerationStamp())), server);
      String caller = recoveryLog.getOutput();
      assertTrue(caller.contains("Failed to updateBlock")
          && caller.contains("replica.getState() != RUR"), caller);
      assertFalse(caller.contains("SocketTimeoutException"), caller);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock after = lastFileDataBlock(client, file);
      assertEquals(closed, after);
      assertEquals(closed.getNumBytes(), after.getNumBytes());
      assertTrue(client.isFileClosed(file));
      verifyCapturedSnapshot(client, prefix, "copy-late-request-rejected");
      verifyEarlierBlocks(client, file, "copy-late-request-rejected");
      copyInFlightArmed = false;
      System.out.println("COPY_INFLIGHT_DONE prefix=" + prefixLength + " sourceId=" + copySourceId
          + " targetId=" + copyTargetId + " oldRecoveryId=" + copyOldRecoveryId
          + " newRecoveryId=" + closed.getGenerationStamp() + " forwardedBytes="
          + copyRequestPath.forwardedHeldRequestBytes()
          + " nativeSourceStateRejection=true oldPeerUpdatesApplied=0"
          + " oldWorkerJoined=true socketTimeout=false newerCloseBeforeRelease=true "
          + "rollback=false");
      return next;
    }

    private int verifySnapshotCopyTruncate(DistributedFileSystem client, Path file,
        byte[] prefix, byte[] extended, int activeIndex) throws Exception {
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> before =
          awaitFileDataReplicas(client, file, true);
      assertEquals(earlierBlockCount + 1, before.size());
      org.apache.hadoop.hdfs.protocol.ExtendedBlock retained = lastFileDataBlock(before).getBlock();
      assertFileDataReplicas(client, file, extended, before);
      verifyEarlierBlocks(client, file, "after-append");
      org.apache.hadoop.fs.FileChecksum snapshotChecksum = client.getFileChecksum(capturedSnapshot);
      assertNotNull(snapshotChecksum);
      if (multipleSnapshots) {
        sharedSourceSnapshot = new Path(client.createSnapshot(file.getParent(), "shared-source"),
            file.getName());
        assertArrayEquals(extended,
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, sharedSourceSnapshot));
        assertEquals(retained, lastFileDataBlock(client, sharedSourceSnapshot));
      }
      int length = prefix.length - 1;
      byte[] truncated = java.util.Arrays.copyOf(extended, length);
      if (copyInFlight) {
        copySourceId = retained.getBlockId();
        if (deleteSnapshotBeforeCopyImage || deleteSnapshotAfterCopyImage) {
          pendingCopySourceBytes = lastBlockBytes(extended);
        }
        if (checkpointUncommittedCopy) {
          promoteCleanupNameNode(0);
          activeIndex = 0;
          try (DistributedFileSystem warm = isolatedSnapshotProcessClient()) {
            assertEquals(HAServiceState.ACTIVE,
                warm.getClient().getNamenode().getHAServiceState());
            GenericTestUtils.waitFor(() -> {
              try {
                return !warm.isInSafeMode();
              } catch (IOException failure) {
                throw new RuntimeException(failure);
              }
            }, 100, 20000);
            assertFileDataReplicas(warm, file, extended,
                awaitFileDataReplicas(warm, file, true));
          }
          recoveryLog = GenericTestUtils.LogCapturer.captureLogs(
              org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol.LOG);
          datasetLog = GenericTestUtils.LogCapturer.captureLogs(
              org.slf4j.LoggerFactory.getLogger(
                  "org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetImpl"));
        } else {
          holdRecoveryRequest = true;
          installRecoveryPaths(activeIndex);
        }
        copyInFlightArmed = true;
      }
      assertFalse(client.truncate(file, length), "Non-boundary truncate must use native recovery");
      if (copyInFlight) {
        activeIndex = finishInFlightCopyTruncate(client, file, prefix, retained, activeIndex);
      }
      GenericTestUtils.waitFor(() -> {
        try {
          return client.isFileClosed(file);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> after =
          awaitFileDataReplicas(client, file, true);
      assertEquals(earlierBlockCount + 1, after.size());
      org.apache.hadoop.hdfs.protocol.ExtendedBlock current = lastFileDataBlock(after).getBlock();
      assertNotEquals(retained.getBlockId(), current.getBlockId());
      assertTrue(current.getGenerationStamp() > retained.getGenerationStamp());
      assertEquals(length - earlierBlockCount * 4096, current.getNumBytes());
      assertTrue(lastFileDataBlock(after).isProfileMovementRequired());
      assertFileDataReplicas(client, file, truncated, after);
      if (snapshotDeletedDuringCopy) {
        return finishDeletedSnapshotCopy(client, file, truncated, retained, current, activeIndex);
      }
      verifyCapturedSnapshot(client, prefix, "after-copy-truncate");
      verifyEarlierBlocks(client, file, "after-copy-truncate");
      assertEquals(snapshotChecksum, client.getFileChecksum(capturedSnapshot));
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> snapshotBlocks =
          awaitFileDataReplicas(client, capturedSnapshot, true);
      assertEquals(earlierBlockCount + 1, snapshotBlocks.size());
      assertEquals(retained.getBlockId(),
          lastFileDataBlock(snapshotBlocks).getBlock().getBlockId());
      assertEquals(retained.getGenerationStamp(),
          lastFileDataBlock(snapshotBlocks).getBlock().getGenerationStamp());
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(retained, current));
      verifyRetainedCopyBlock(retained, lastBlockBytes(extended), "snapshot-retained");
      verifyRetainedCopyBlock(current, lastBlockBytes(truncated), "live-truncated");
      int next = activeIndex == 1 ? 2 : 1;
      promoteCleanupNameNode(next);
      assertEquals(HAServiceState.STANDBY, state(activeIndex));
      assertFileDataReplicas(client, file, truncated, awaitFileDataReplicas(client, file, true));
      verifyCapturedSnapshot(client, prefix, "after-copy-truncate-failover");
      verifyEarlierBlocks(client, file, "after-copy-truncate-failover");
      assertEquals(snapshotChecksum, client.getFileChecksum(capturedSnapshot));
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(retained, current));
      verifyRetainedCopyBlock(retained, lastBlockBytes(extended), "snapshot-after-failover");
      verifyRetainedCopyBlock(current, lastBlockBytes(truncated), "live-after-failover");
      if (multipleSnapshots) {
        return verifyMultipleSnapshotCopies(client, file, prefix, extended, truncated,
            retained, current, next);
      }
      client.deleteSnapshot(file.getParent(), "acknowledged");
      assertFalse(client.exists(capturedSnapshot));
      GenericTestUtils.waitFor(() -> {
        try {
          for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
            if (!noFileDataReplicaFiles(dn, retained)) {
              return false;
            }
          }
          return true;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(current));
      assertFileDataReplicas(client, file, truncated, awaitFileDataReplicas(client, file, true));
      verifyRetainedCopyBlock(current, lastBlockBytes(truncated), "live-after-snapshot-gc");
      verifyEarlierBlocks(client, file, "after-snapshot-gc");
      System.out.println("RECOVERY_COPY_TRUNCATE prefix=" + prefixLength
          + " oldBlockId=" + retained.getBlockId() + " newBlockId=" + current.getBlockId()
          + " oldGeneration=" + retained.getGenerationStamp()
          + " newGeneration=" + current.getGenerationStamp() + " liveLength=" + length
          + " snapshotLength=" + prefix.length + " oldPhysicalLength="
              + lastBlockBytes(extended).length
          + " profileInherited=true rf3Geo2plus1=true secondFailover=true"
          + " oldBlockRetainedUntilSnapshotDelete=true oldMapAndFilesGoneAfterDelete=true"
          + " allVolumesAllowedBlocksOnly=true directDataAndAllChunkCrc=true");
      if (earlierBlockCount > 0) {
        System.out.println("MULTIBLOCK_DONE lastPrefix=" + prefixLength
            + " earlierBlocks=" + earlierBlockCount + " liveLength=" + length
            + " snapshotLength=" + prefix.length + " oldLastBlockId=" + retained.getBlockId()
            + " newLastBlockId=" + current.getBlockId()
            + " earlierIdsGenerationsBytesCrcAndGeoPreserved=true"
            + " snapshotOnlyLastBlockRemoved=true allVolumesSwept=true");
      }
      return next;
    }

    private void observeSnapshotGc(org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
        String point) throws Exception {
      if (snapshotColdImage && state(0) == HAServiceState.ACTIVE) {
        int present = 0;
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          if (!noFileDataReplicaFiles(dn, block)) {
            present++;
          }
        }
        System.out.println("MULTISNAPSHOT_GC_EXTERNAL point=" + point + " blockId="
            + block.getBlockId() + " datanodesWithFiles=" + present
            + " externalActive=true namespaceMappingNotObserved=true");
        return;
      }
      int index = state(1) == HAServiceState.ACTIVE ? 1 : 2;
      org.apache.hadoop.hdfs.server.namenode.FSNamesystem ns = cluster.getNamesystem(index);
      boolean known;
      long pending;
      ns.readLock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL);
      try {
        known = ns.getBlockManager().getStoredBlock(block.getLocalBlock()) != null;
        pending = ns.getBlockManager().getPendingDeletionBlocksCount();
      } finally {
        ns.readUnlock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL, "observeSnapshotGc");
      }
      int present = 0;
      long reports = 0;
      for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
        if (!noFileDataReplicaFiles(dn, block)) {
          present++;
        }
        reports += org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
            storageBlockReportCount(ns, dn.getDatanodeId().getDatanodeUuid());
      }
      System.out.println("MULTISNAPSHOT_GC_OBSERVE point=" + point + " blockId="
          + block.getBlockId() + " namespaceMapped=" + known + " datanodesWithFiles="
          + present + " fullReportCountSum=" + reports + " pendingDeletionBlocks=" + pending);
    }

    private void waitForSnapshotBlockGone(org.apache.hadoop.hdfs.protocol.ExtendedBlock block)
        throws Exception {
      observeSnapshotGc(block, "before");
      try {
        GenericTestUtils.waitFor(() -> {
          try {
            for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
              if (!noFileDataReplicaFiles(dn, block)) {
                return false;
              }
            }
            return true;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 30000);
      } catch (java.util.concurrent.TimeoutException timeout) {
        observeSnapshotGc(block, "timeout");
        throw timeout;
      }
      observeSnapshotGc(block, "done");
    }

    // Keep the ordered setup, fault injection, verification and teardown together.
    @SuppressWarnings("checkstyle:ParameterNumber")
    private void verifyMultipleSnapshotViews(DistributedFileSystem client, Path file,
        String stage, String[] names, Path[] paths, byte[][] contents,
        org.apache.hadoop.fs.FileChecksum[] checksums, boolean[] alive,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock[] versions, byte[][] physical,
        byte[] liveBytes) throws Exception {
      List<org.apache.hadoop.hdfs.protocol.LocatedBlock> live =
          awaitFileDataReplicas(client, file, true);
      assertFileDataReplicas(client, file, liveBytes, live);
      assertEquals(versions[2], lastFileDataBlock(live).getBlock());
      assertTrue(lastFileDataBlock(live).isProfileMovementRequired());
      java.util.Set<Long> required = new java.util.HashSet<>();
      required.add(versions[2].getBlockId());
      for (int i = 0; i < paths.length; i++) {
        assertEquals(alive[i], client.exists(paths[i]));
        if (!alive[i]) {
          continue;
        }
        assertEquals(contents[i].length, client.getFileStatus(paths[i]).getLen());
        assertArrayEquals(contents[i],
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, paths[i]));
        assertEquals(checksums[i], client.getFileChecksum(paths[i]));
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> blocks =
            awaitFileDataReplicas(client, paths[i], true);
        assertEquals(earlierBlockCount + 1, blocks.size());
        assertTrue(blocks.stream().allMatch(
            org.apache.hadoop.hdfs.protocol.LocatedBlock::isProfileMovementRequired));
        for (int b = 0; b < earlierBlockCount; b++) {
          assertEquals(earlierBlocks.get(b), blocks.get(b).getBlock());
        }
        int version = i == 2 ? 1 : 0;
        assertEquals(versions[version], lastFileDataBlock(blocks).getBlock());
        required.add(versions[version].getBlockId());
        System.out.println("MULTISNAPSHOT_VIEW stage=" + stage + " name=" + names[i]
            + " fileLength=" + contents[i].length + " lastBlockId="
            + versions[version].getBlockId() + " generation="
            + versions[version].getGenerationStamp() + " checksumStable=true rf3Geo2plus1=true");
      }
      List<org.apache.hadoop.hdfs.protocol.ExtendedBlock> allowed = new ArrayList<>();
      for (int i = 0; i < versions.length; i++) {
        if (required.contains(versions[i].getBlockId())) {
          allowed.add(versions[i]);
          verifyRetainedCopyBlock(versions[i], lastBlockBytes(physical[i]),
              "multi-" + stage + "-version-" + i);
          System.out.println("MULTISNAPSHOT_VERSION stage=" + stage + " index=" + i
              + " blockId=" + versions[i].getBlockId() + " generation="
              + versions[i].getGenerationStamp() + " physicalLength="
              + lastBlockBytes(physical[i]).length + " replicas=3 directDataAndAllCrc=true");
        } else {
          waitForSnapshotBlockGone(versions[i]);
          System.out.println("MULTISNAPSHOT_GC stage=" + stage + " index=" + i
              + " blockId=" + versions[i].getBlockId() + " mapAndAllVolumeFilesAbsent=true");
        }
      }
      verifyAllowedFixtureBlockFiles(withEarlierBlocks(allowed.toArray(
          new org.apache.hadoop.hdfs.protocol.ExtendedBlock[0])));
      verifyEarlierBlocks(client, file, "multi-" + stage);
    }

    // Keep the ordered setup, fault injection, verification and teardown together.
    @SuppressWarnings("checkstyle:ParameterNumber")
    private int checkpointAndReloadSnapshotGraph(DistributedFileSystem client, Path file,
        String[] names, Path[] paths, byte[][] contents,
        org.apache.hadoop.fs.FileChecksum[] checksums, boolean[] alive,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock[] versions, byte[][] physical,
        byte[] liveBytes) throws Exception {
      promoteCleanupNameNode(0);
      long previousImage = imageTxId(newestProcessImage());
      long savedTxid;
      java.nio.file.Path preservedImage;
      String imageHash;
      Configuration directSettings = new Configuration(conf);
      if (cachedSnapshotConnectionProbe) {
        // Widen the observation window only for these physical clients, not HA/admin proxies.
        directSettings.setInt("ipc.client.connection.maxidletime", 120000);
      }
      org.apache.hadoop.ipc.Client.ConnectionId warmConnectionId;
      try (DistributedFileSystem warm = directOldProcessClient(directSettings)) {
        assertEquals(HAServiceState.ACTIVE, warm.getClient().getNamenode().getHAServiceState());
        warmConnectionId = RPC.getConnectionIdForProxy(warm.getClient().getNamenode());
        awaitFileDataStorage(warm, 5);
        verifyMultipleSnapshotViews(warm, file, "before-checkpoint", names, paths, contents,
            checksums, alive, versions, physical, liveBytes);
        assertTrue(warm.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.
            SafeModeAction.SAFEMODE_ENTER));
        try {
          warm.saveNamespace();
        } finally {
          warm.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
        }
        java.nio.file.Path imagePath = newestProcessImage();
        savedTxid = imageTxId(imagePath);
        assertTrue(savedTxid > previousImage);
        preservedImage = processLogDirectory.resolve("snapshot-image-" + savedTxid + ".fsimage");
        Files.copy(imagePath, preservedImage, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        imageHash = org.apache.hadoop.util.StringUtils.byteToHexString(
            java.security.MessageDigest.getInstance("SHA-256").digest(Files
            .readAllBytes(preservedImage)));
      }
      Process warmProcess = nameNodeProcess;
      long warmPid = warmProcess.pid();
      long warmSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
      System.out.println("MULTISNAPSHOT_IMAGE_SAVED previousTxid=" + previousImage
          + " savedTxid=" + savedTxid + " warmPid=" + warmPid + " snapshots=3 versions=3"
          + " imageSha256=" + imageHash + " artifact=" + preservedImage);
      warmProcess.destroyForcibly();
      assertTrue(warmProcess.waitFor(5, TimeUnit.SECONDS));
      assertFalse(warmProcess.isAlive());
      assertNotEquals(0, warmProcess.exitValue());
      int successor = nextActive(0); // Native ZKFC takeover, no administrative transition here.
      verifyMultipleSnapshotViews(client, file, "after-crash-takeover", names, paths, contents,
          checksums, alive, versions, physical, liveBytes);
      System.out.println("MULTISNAPSHOT_IMAGE_CRASH warmPid=" + warmPid + " exit="
          + warmProcess.exitValue() + " successor=" + successor
          + " automaticTakeover=true allViewsPreserved=true");
      healOldJournalPathsAndRestart(warmProcess);
      healActiveSideZooKeeper(warmSession);
      assertNotEquals(warmPid, nameNodeProcess.pid());
      java.nio.file.Path coldLogPath = processLogDirectory.resolve(
          "namenode-process-" + processLaunches + ".log");
      String coldLog = Files.readString(coldLogPath);
      assertTrue(coldLog.contains("Loaded image for txid " + savedTxid + " from "), coldLog);
      assertEquals(imageHash, org.apache.hadoop.util.StringUtils.byteToHexString(
          java.security.MessageDigest.getInstance("SHA-256").digest(Files
          .readAllBytes(preservedImage))));
      promoteCleanupNameNode(0);
      coldSnapshotPid = nameNodeProcess.pid();
      try (DistributedFileSystem cold = cachedSnapshotConnectionProbe
          ? directOldProcessClient(directSettings) : isolatedSnapshotProcessClient()) {
        assertEquals(processAddress.getPort(), cold.getUri().getPort());
        if (cachedSnapshotConnectionProbe) {
          assertEquals(warmConnectionId,
              RPC.getConnectionIdForProxy(cold.getClient().getNamenode()));
          try (DistributedFileSystem fresh = isolatedSnapshotProcessClient()) {
            assertEquals(HAServiceState.ACTIVE,
                fresh.getClient().getNamenode().getHAServiceState());
          }
          IOException first = org.junit.jupiter.api.Assertions.assertThrows(IOException.class,
              () -> cold.getClient().getNamenode().getHAServiceState());
          boolean eof = false;
          for (Throwable cause = first; cause != null; cause = cause.getCause()) {
            eof |= cause instanceof java.io.EOFException;
          }
          assertTrue(eof, first.toString());
          System.out.println("COLD_CACHED_SUBJECT_PROOF warmPid=" + warmPid
              + " coldPid=" + coldSnapshotPid + " idleMillis=120000 sameConnectionId=true"
              + " freshSubjectFirstSuccess=true originalSubjectFirstEOF=true"
              + " nextDirectCallIsExplicit=true runtimeRetryChanged=false");
        }
        assertEquals(HAServiceState.ACTIVE, cold.getClient().getNamenode().getHAServiceState());
        awaitFileDataStorage(cold, 5);
        verifyMultipleSnapshotViews(cold, file, "cold-image-direct", names, paths, contents,
            checksums, alive, versions, physical, liveBytes);
        assertTrue(cold.isFileClosed(file));
        System.out.println("MULTISNAPSHOT_IMAGE_COLD savedTxid=" + savedTxid
            + " warmPid=" + warmPid + " coldPid=" + nameNodeProcess.pid()
            + " directRpcPort=" + cold.getUri().getPort()
            + " imageLoadSeen=true directActiveRead=true allViewsAndProfilesVerified=true"
            + " imageSha256=" + imageHash + " log=" + coldLogPath);
      }
      return 0;
    }

    // Keep the ordered setup, fault injection, verification and teardown together.
    @SuppressWarnings("checkstyle:ParameterNumber")
    private int verifyMultipleSnapshotCopies(DistributedFileSystem client, Path file,
        byte[] prefix, byte[] extended, byte[] firstTruncated,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock firstSource,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock firstTarget, int activeIndex)
        throws Exception {
      assertEquals(2000, conf.getLong(DFSConfigKeys.DFS_BLOCKREPORT_INTERVAL_MSEC_KEY, -1));
      System.out.println("MULTISNAPSHOT_PERIODIC_REPORTS configuredIntervalMs=2000 "
          + "forcedReports=false"
          + " productionDefaultChanged=false");
      String[] names = {"acknowledged", "shared-source", "copy-version"};
      Path secondVersionSnapshot = new Path(
          client.createSnapshot(file.getParent(), names[2]), file.getName());
      Path[] paths = {capturedSnapshot, sharedSourceSnapshot, secondVersionSnapshot};
      byte[][] contents = {prefix, extended, firstTruncated};
      org.apache.hadoop.fs.FileChecksum[] checksums = new org.apache.hadoop.fs.FileChecksum[3];
      for (int i = 0; i < paths.length; i++) {
        assertArrayEquals(contents[i],
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(client, paths[i]));
        checksums[i] = client.getFileChecksum(paths[i]);
        assertNotNull(checksums[i]);
      }
      byte[] secondTruncated = java.util.Arrays.copyOf(firstTruncated, prefix.length - 2);
      assertFalse(client.truncate(file, secondTruncated.length));
      GenericTestUtils.waitFor(() -> {
        try {
          return client.isFileClosed(file);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock finalTarget = lastFileDataBlock(
          awaitFileDataReplicas(client, file, true)).getBlock();
      assertNotEquals(firstSource.getBlockId(), finalTarget.getBlockId());
      assertNotEquals(firstTarget.getBlockId(), finalTarget.getBlockId());
      assertTrue(finalTarget.getGenerationStamp() > firstTarget.getGenerationStamp());
      assertEquals(prefixLength - 2, finalTarget.getNumBytes());
      org.apache.hadoop.hdfs.protocol.ExtendedBlock[] versions =
          {firstSource, firstTarget, finalTarget};
      byte[][] physical = {extended, firstTruncated, secondTruncated};
      boolean[] alive = {true, true, true};
      verifyMultipleSnapshotViews(client, file, "all-retained", names, paths, contents,
          checksums, alive, versions, physical, secondTruncated);
      if (snapshotColdImage) {
        activeIndex = checkpointAndReloadSnapshotGraph(client, file, names, paths, contents,
            checksums, alive, versions, physical, secondTruncated);
      }
      int next = activeIndex == 1 ? 2 : 1;
      promoteCleanupNameNode(next);
      assertEquals(HAServiceState.STANDBY, state(activeIndex));
      verifyMultipleSnapshotViews(client, file, "after-role-switch", names, paths, contents,
          checksums, alive, versions, physical, secondTruncated);
      int[] order = newestSnapshotFirst ? new int[]{2, 0, 1} : new int[]{0, 1, 2};
      for (int step = 0; step < order.length; step++) {
        int index = order[step];
        int previous = next;
        if (snapshotColdImage) {
          promoteCleanupNameNode(0);
          assertEquals(coldSnapshotPid, nameNodeProcess.pid());
          assertTrue(nameNodeProcess.isAlive());
          try (DistributedFileSystem cold = isolatedSnapshotProcessClient()) {
            assertEquals(HAServiceState.ACTIVE, cold.getClient().getNamenode().getHAServiceState());
            cold.deleteSnapshot(file.getParent(), names[index]);
            assertFalse(cold.exists(paths[index]));
            System.out.println("MULTISNAPSHOT_COLD_DELETE step=" + step + " name=" + names[index]
                + " coldPid=" + coldSnapshotPid + " directRpcPort=" + cold.getUri().getPort()
                + " actorActive=true sameColdProcess=true");
          }
          previous = 0;
          next = step % 2 == 0 ? 1 : 2;
        } else {
          client.deleteSnapshot(file.getParent(), names[index]);
          next = next == 1 ? 2 : 1;
        }
        alive[index] = false;
        promoteCleanupNameNode(next);
        assertEquals(HAServiceState.STANDBY, state(previous));
        verifyMultipleSnapshotViews(client, file, "delete-" + step, names, paths, contents,
            checksums, alive, versions, physical, secondTruncated);
        if (snapshotColdImage) {
          promoteCleanupNameNode(0);
          assertEquals(coldSnapshotPid, nameNodeProcess.pid());
          try (DistributedFileSystem cold = isolatedSnapshotProcessClient()) {
            assertEquals(HAServiceState.ACTIVE, cold.getClient().getNamenode().getHAServiceState());
            verifyMultipleSnapshotViews(cold, file, "cold-delete-" + step, names, paths, contents,
                checksums, alive, versions, physical, secondTruncated);
            System.out.println("MULTISNAPSHOT_COLD_RECHECK step=" + step
                + " coldPid=" + coldSnapshotPid
                    + " directActiveRead=true allRemainingViewsVerified=true");
          }
          next = 0;
        }
        boolean stillRequired = index < 2 ? alive[0] || alive[1] : alive[2];
        System.out.println("MULTISNAPSHOT_DELETE step=" + step + " name=" + names[index]
            + " sourceId=" + versions[index == 2 ? 1 : 0].getBlockId()
            + " stillReferenced=" + stillRequired + " verifiedAfterRoleSwitch=true");
      }
      System.out.println("MULTISNAPSHOT_DONE newestFirst=" + newestSnapshotFirst
          + " snapshots=3 sharedSourceReferences=2 versions=3 earlierBlocks=" + earlierBlockCount
          + " sourceA=" + firstSource.getBlockId() + " sourceB=" + firstTarget.getBlockId()
          + " liveC=" + finalTarget.getBlockId() + " liveLength=" + secondTruncated.length
          + " sharedRetainedUntilLastReference=true unreferencedVersionsGc=true"
          + " allSnapshotChecksumsStable=true allCopiesCrcAndGeo=true earlierBlocksPreserved=true");
      return next;
    }

    private void verifyDuplicateRecoveryUpdate() throws Exception {
      if (!duplicateUpdate) {
        return;
      }
      assertTrue(nativeTimeoutConfirmed, "First successful reply must have really timed out");
      assertEquals(1, duplicateSuccessfulUpdates.get());
      org.apache.hadoop.hdfs.protocol.ExtendedBlock original =
          duplicateOrigins.get(failedReplyUuid);
      assertNotNull(original);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock current = duplicateUpdatedBlock;
      assertNotNull(current);
      assertEquals(original.getBlockId(), current.getBlockId());
      assertTrue(current.getGenerationStamp() > original.getGenerationStamp());
      org.apache.hadoop.hdfs.server.datanode.DataNode peer = cluster.getDataNodes().stream()
          .filter(dn -> dn.getDatanodeId().getDatanodeUuid().equals(failedReplyUuid))
          .findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo before =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), current.getBlockPoolId(), current.getBlockId());
      assertNotNull(before);
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          before.getState());
      assertEquals(current.getGenerationStamp(), before.getGenerationStamp());
      assertEquals(current.getNumBytes(), before.getBytesOnDisk());
      java.net.URI data = before.getBlockURI();
      java.net.URI meta = before.getMetadataURI();
      byte[] beforeData = Files.readAllBytes(java.nio.file.Paths.get(data));
      byte[] beforeMeta = Files.readAllBytes(java.nio.file.Paths.get(meta));
      datasetLog.clearOutput();
      org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol retry =
          org.apache.hadoop.hdfs.server.datanode.DataNode.createInterDataNodeProtocolProxy(
              peer.getDatanodeId(), conf, 10000, false);
      IOException failure;
      try {
        failure = assertThrows(IOException.class, () -> retry.updateReplicaUnderRecovery(
            original, current.getGenerationStamp(), current.getBlockId(), current.getNumBytes()));
      } finally {
        RPC.stopProxy(retry);
      }
      assertTrue(failure.toString().contains("replica.getState() != RUR"), failure.toString());
      assertFalse(failure.toString().contains("SocketTimeoutException"), failure.toString());
      String server = datasetLog.getOutput();
      assertTrue(server.lines().anyMatch(line -> line.contains("updateReplica: " + original)
          && line.contains(", recoveryId=" + current.getGenerationStamp() + ",")
          && line.contains("blk_" + current.getBlockId() + "_" + current.getGenerationStamp())
          && line.contains("FINALIZED")), server);
      assertEquals(1, duplicateSuccessfulUpdates.get(), "Retry must not apply a second update");
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo after =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
              fetchReplicaInfo(peer.getFSDataset(), current.getBlockPoolId(), current.getBlockId());
      assertNotNull(after);
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.FINALIZED,
          after.getState());
      assertEquals(current.getGenerationStamp(), after.getGenerationStamp());
      assertEquals(current.getNumBytes(), after.getBytesOnDisk());
      assertEquals(data, after.getBlockURI());
      assertEquals(meta, after.getMetadataURI());
      assertArrayEquals(beforeData,
          Files.readAllBytes(java.nio.file.Paths.get(after.getBlockURI())));
      assertArrayEquals(beforeMeta,
          Files.readAllBytes(java.nio.file.Paths.get(after.getMetadataURI())));
      System.out.println("RECOVERY_DUPLICATE_UPDATE firstReplyNativeTimeout=true"
          + " sameArguments=true newRpcCall=true serverEntered=true nativeStateRejection=true"
          + " successfulUpdates=1 retrySocketTimeout=false dataAndMetaUnchanged=true"
          + " reportBeforeCommit=" + reportObserved + " generation="
              + current.getGenerationStamp());
    }

    private void awaitAllRecoveryReplicasCurrent(
        org.apache.hadoop.hdfs.protocol.ExtendedBlock current) throws Exception {
      if (!roleChangeWhileHeld && !holdRecoveryRequest && !duplicateUpdate && !holdDeletionAck
          && !lengthMatrix) {
        return;
      }
      try {
        GenericTestUtils.waitFor(() -> {
          try {
            for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
              org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
                  org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                      fetchReplicaInfo(dn.getFSDataset(), current.getBlockPoolId(),
                          current.getBlockId());
              if (replica == null) {
                if (!noFileDataReplicaFiles(dn, current)) {
                  return false;
                }
                continue;
              }
              if (replica.getGenerationStamp() != current.getGenerationStamp()) {
                return false;
              }
              java.nio.file.Path data = java.nio.file.Paths.get(replica.getBlockURI()).normalize();
              java.nio.file.Path meta =
                  java.nio.file.Paths.get(replica.getMetadataURI()).normalize();
              String name = current.getLocalBlock().getBlockName();
              try (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences
                  volumes = dn.getFSDataset().getFsVolumeReferences()) {
                for (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi volume
                    : volumes) {
                  try (java.util.stream.Stream<java.nio.file.Path> paths =
                      Files.walk(java.nio.file.Paths.get(volume.getBaseURI()))) {
                    if (paths.anyMatch(path -> (path.getFileName().toString().equals(name)
                        || path.getFileName().toString().startsWith(name + "_"))
                        && !path.normalize().equals(data) && !path.normalize().equals(meta))) {
                      return false;
                    }
                  }
                }
              }
            }
            return true;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 20000);
      } catch (java.util.concurrent.TimeoutException timeout) {
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
              org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                  fetchReplicaInfo(dn.getFSDataset(), current.getBlockPoolId(),
                      current.getBlockId());
          System.out.println("RECOVERY_RESPONSE_REPLICA_STATE uuid="
              + dn.getDatanodeId().getDatanodeUuid() + " replica=" + replica
              + " requiredGeneration=" + current.getGenerationStamp());
        }
        throw timeout;
      }
      System.out.println((lengthMatrix ? "RECOVERY_LENGTH_RECONCILED"
          : holdDeletionAck ? "DELETION_ACK_RECONCILED"
          : duplicateUpdate ? "RECOVERY_DUPLICATE_RECONCILED"
          : holdRecoveryRequest ? "RECOVERY_REQUEST_RECONCILED"
          : "RECOVERY_RESPONSE_RECONCILED") + " allDatanodesSwept=true"
          + " oldDataAndMetaAbsent=true currentGeneration=" + current.getGenerationStamp());
    }

    private void closeRecoveryPaths() throws IOException {
      releaseCopyInit.countDown();
      if (deletionDropper != null) {
        deletionDropper.close();
      }
      releaseConcurrentWinner.countDown();
      releaseNewRecoveryInit.countDown();
      if (recoveryNamesystem != null) {
        recoveryNamesystem.writeLock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL);
        try {
          for (var entry : originalRecoveryIds.entrySet()) {
            org.apache.hadoop.test.Whitebox.setInternalState(entry.getKey(), "ipcPort",
                entry.getValue());
          }
        } finally {
          recoveryNamesystem.writeUnlock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL,
              "restoreRecoveryPaths");
        }
      }
      try {
        for (LoopbackPartitionProxy path : recoveryPaths.values()) {
          path.close();
        }
      } finally {
        if (recoveryLog != null) {
          recoveryLog.stopCapturing();
        }
        if (namesystemLog != null) {
          namesystemLog.stopCapturing();
        }
        if (datasetLog != null) {
          datasetLog.stopCapturing();
        }
      }
    }

    private void resumeReports() {
      if (ackPausedDn != null) {
        org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.resumeIBR(ackPausedDn);
        ackPausedDn = null;
      }
      if (lateReport) {
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.resumeIBR(dn);
        }
      }
    }

    @Override
    public void delayDeleteReplica() {
      if (!holdDeletion.get()) {
        return;
      }
      deletionEntered.countDown();
      try {
        if (!releaseDeletion.await(checkpointBeforeCrash ? 120 : crashDuringCleanup ? 90 : 45,
            TimeUnit.SECONDS)) {
          throw new AssertionError("Timed out holding old replica deletion");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
    }

    @Override
    public void afterReplicaRecoveryUpdate(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
        org.apache.hadoop.hdfs.protocol.ExtendedBlock block) throws IOException {
      if (copyRequestCaptured.get() && block.getBlockId() == copyTargetId
          && block.getGenerationStamp() == copyOldRecoveryId
          && dn.getDatanodeId().getDatanodeUuid().equals(copyPeerUuid)) {
        copyStaleUpdatesApplied.incrementAndGet();
        if (copyReplyHold) {
          assertTrue(org.apache.hadoop.ipc.Server.isRpcInvocation());
          copyRequestPath.holdResponses(true);
        }
      }
      if (duplicateUpdate && duplicateUpdatedBlock != null
          && dn.getDatanodeId().getDatanodeUuid().equals(failedReplyUuid)
          && block.getGenerationStamp() == duplicateUpdatedBlock.getGenerationStamp()) {
        duplicateSuccessfulUpdates.incrementAndGet();
      }
      if (holdRecoveryRequest && requestCaptured.get()
          && dn.getDatanodeId().getDatanodeUuid().equals(requestPeerUuid)
          && block.getGenerationStamp() == requestRecoveryGeneration) {
        requestUpdatesApplied.incrementAndGet();
        if (concurrentUpdates || sameCallMode) {
          assertEquals(concurrentLength, block.getNumBytes());
          if (sameCallMode) {
            assertTrue(org.apache.hadoop.ipc.Server.isRpcInvocation());
            appliedCallId = org.apache.hadoop.ipc.Server.getCallId();
            appliedRetryCount = org.apache.hadoop.ipc.Server.getCallRetryCount();
            appliedClientId = org.apache.hadoop.ipc.Server.getClientId().clone();
          }
          concurrentWinnerApplied.countDown();
          try {
            if (!releaseConcurrentWinner.await(20, TimeUnit.SECONDS)) {
              throw new IOException("Timed out holding concurrent winner reply");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          } finally {
            if (sameCallMode) {
              sameCallHookExited.countDown();
            }
          }
        }
      }
      // Capture a peer IPC handler, not the recovery coordinator's local invocation.
      if (!loseReply || !org.apache.hadoop.ipc.Server.isRpcInvocation()
          || !replyCaptured.compareAndSet(false, true)) {
        return;
      }
      failedReplyUuid = dn.getDatanodeId().getDatanodeUuid();
      if (duplicateUpdate) {
        duplicateUpdatedBlock = new org.apache.hadoop.hdfs.protocol.ExtendedBlock(block);
        duplicateSuccessfulUpdates.incrementAndGet();
      }
      heldRecoveryGeneration = block.getGenerationStamp();
      if (lateReport) {
        for (int index = 1; index < 3; index++) {
          if (state(index) == HAServiceState.ACTIVE) {
            assertFalse(org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                hasReportedRecoveryGeneration(cluster.getNamesystem(index), block,
                    failedReplyUuid), "Current IBR must still be held before recovery commit");
          }
        }
        if (holdRecoveryResponse) {
          armRecoveryResponseHold();
          return; // Return a real success reply; the proxy, not the server, withholds it.
        }
        System.out.println("RECOVERY_REPLY_FAULT rpcInvocation=true reportObserved=false uuid="
            + failedReplyUuid + " block=" + block);
        throw new IOException("Injected lost success reply with current IBR held until close");
      }
      try {
        GenericTestUtils.waitFor(() -> {
          for (int index = 1; index < 3; index++) {
            if (state(index) == HAServiceState.ACTIVE
                && org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.
                    hasReportedRecoveryGeneration(cluster.getNamesystem(index), block,
                        failedReplyUuid)) {
              return true;
            }
          }
          return false;
        }, 20, 10000);
      } catch (Exception failure) {
        throw new IOException("Did not observe current recovery report", failure);
      }
      reportObserved = true;
      if (holdRecoveryResponse) {
        armRecoveryResponseHold();
        return;
      }
      System.out.println("RECOVERY_REPLY_FAULT rpcInvocation=true reportObserved=true uuid="
          + failedReplyUuid + " block=" + block);
      throw new IOException("Injected lost success reply after actual replica update/report");
    }
  }

  private void assertNoRemoteSpareRecovery(boolean cleanupFailover) throws Exception {
    assertNoRemoteSpareRecovery(cleanupFailover, false);
  }

  private void assertNoRemoteSpareRecovery(boolean cleanupFailover, boolean loseReply)
      throws Exception {
    assertNoRemoteSpareRecovery(cleanupFailover, loseReply, false);
  }

  private void assertNoRemoteSpareRecovery(boolean cleanupFailover, boolean loseReply,
      boolean lateReport) throws Exception {
    assertNoRemoteSpareRecovery(cleanupFailover, loseReply, lateReport, false);
  }

  private void assertNoRemoteSpareRecovery(boolean cleanupFailover, boolean loseReply,
      boolean lateReport, boolean failoverBeforeReport) throws Exception {
    assertNoRemoteSpareRecovery(new RecoveryFaults(cleanupFailover, loseReply, lateReport,
        failoverBeforeReport));
  }

  private void assertNoRemoteSpareRecovery(RecoveryFaults faults) throws Exception {
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previousInjector =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    if (faults.cleanupFailover || faults.loseReply || faults.holdRecoveryRequest
        || faults.dirtyTail) {
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(faults);
    }
    try {
      runNoRemoteSpareRecovery(faults);
    } finally {
      faults.releaseDeletion.countDown();
      faults.resumeReports();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previousInjector);
      faults.closeRecoveryPaths();
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void runNoRemoteSpareRecovery(RecoveryFaults faults) throws Exception {
    boolean cleanupFailover = faults.cleanupFailover;
    AtomicBoolean holdDeletion = faults.holdDeletion;
    java.util.concurrent.CountDownLatch deletionEntered = faults.deletionEntered;
    java.util.concurrent.CountDownLatch releaseDeletion = faults.releaseDeletion;
    Path file = new Path(faults.snapshotTail
        ? "/snapshot-recovery/open" : "/missing-remote-spare-through-fence");
    byte[] prefix = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(317,
        faults.earlierBlockCount * 4096 + faults.prefixLength);
    byte[] tail = org.apache.hadoop.hdfs.DFSTestUtil.calculateFileContentsFromSeed(331, 1537);
    byte[] submitted = new byte[prefix.length + tail.length];
    System.arraycopy(prefix, 0, submitted, 0, prefix.length);
    System.arraycopy(tail, 0, submitted, prefix.length, tail.length);
    awaitActiveFileDataStorage();
    try (DistributedFileSystem writer = reader(conf)) {
      if (faults.snapshotTail) {
        assertTrue(conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_SNAPSHOT_CAPTURE_OPENFILES, false));
        writer.mkdirs(file.getParent());
        writer.allowSnapshot(file.getParent());
      }
      org.apache.hadoop.fs.FSDataOutputStream output =
          writer.create(file, true, 4096, (short) 3, 4096);
      org.apache.hadoop.hdfs.DFSOutputStream stream =
          (org.apache.hadoop.hdfs.DFSOutputStream) output.getWrappedStream();
      try {
        output.write(prefix);
        ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
            java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                SyncFlag.UPDATE_LENGTH));
        List<org.apache.hadoop.hdfs.protocol.LocatedBlock> original =
            awaitFileDataReplicas(writer, file);
        assertEquals(faults.earlierBlockCount + 1, original.size());
        org.apache.hadoop.hdfs.protocol.ExtendedBlock saved =
            lastFileDataBlock(original).getBlock();
        for (int i = 0; i < faults.earlierBlockCount; i++) {
          faults.earlierBlocks.add(new org.apache.hadoop.hdfs.protocol.ExtendedBlock(
              original.get(i).getBlock()));
          faults.earlierBytes.add(java.util.Arrays.copyOfRange(prefix, i * 4096, (i + 1) * 4096));
        }
        if (faults.snapshotTail) {
          assertFalse(writer.isFileClosed(file));
          Path snapshotRoot = writer.createSnapshot(file.getParent(), "acknowledged");
          faults.capturedSnapshot = new Path(snapshotRoot, file.getName());
          faults.verifyCapturedSnapshot(writer, prefix, "before-failover");
          faults.verifyEarlierBlocks(writer, file, "before-failover");
        }
        org.apache.hadoop.hdfs.protocol.DatanodeInfo remote =
            java.util.Arrays.stream(lastFileDataBlock(original).getLocations())
                .filter(dn -> dn.getNetworkLocation().equals("/rack3")).findFirst().orElseThrow();
        // Only primary spares: no second eligible remote DN exists.
        cluster.startDataNodes(new Configuration(cluster.getConfiguration(1)), 2, true, null,
            new String[]{"/rack1", "/rack2"},
            new String[]{"storage-dn3", "storage-dn4"}, null, false);
        Process oldProcess = nameNodeProcess;
        long oldSession = ZKFCTestUtil.getSessionIdForTests(controllers[0].controller);
        try (DistributedFileSystem old = directOldProcessClient()) {
          awaitFileDataStorage(old, 5);
          controlPath.setAvailable(false);
          journalPaths.get(0).setAvailable(false);
          journalPaths.get(1).setAvailable(false);
          zkPath.setAvailable(false);
          GenericTestUtils.waitFor(() -> LiveProcessFencer.ATTEMPTS.stream()
              .anyMatch(attempt -> !attempt.allowed), 20, 20000);
          assertTrue(oldProcess.isAlive());
          assertEquals(HAServiceState.STANDBY, state(1));
          assertEquals(HAServiceState.STANDBY, state(2));
          assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(old, file));
          LiveProcessFencer.ALLOW.set(true);
          int successor = nextActive(0);
          assertFalse(oldProcess.isAlive());
          InetSocketAddress address = cluster.getNameNode(successor).getNameNodeAddress();
          try (DistributedFileSystem active = (DistributedFileSystem) FileSystem.newInstance(
              URI.create("hdfs://" + address.getHostString() + ":" + address.getPort()), conf)) {
            awaitFileDataStorage(active, 5);
            if (faults.dirtyTail) {
              faults.createUnacknowledgedTail(output, stream, saved, tail);
            }
            MiniDFSCluster.DataNodeProperties stopped = cluster.stopDataNode(remote.getXferAddr());
            assertNotNull(stopped);
            faults.dirtyTailArmed = false;
            faults.releaseDirtyTail.countDown();
            int visibleLength;
            if (readableStandbys) {
              IOException refusal = faults.dirtyTail ? faults.dirtyWriterFailure
                  : assertThrows(IOException.class, () -> {
                    output.write(tail);
                    ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
                        java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                        SyncFlag.UPDATE_LENGTH));
                  });
              assertNotNull(refusal.getMessage());
              String message = refusal.getMessage().toLowerCase(java.util.Locale.ROOT);
              if (!faults.dirtyTail) {
                assertTrue(message.contains("replace") || message.contains("datacenter")
                    || message.contains("geographic"), refusal.getMessage());
              }
              org.apache.hadoop.hdfs.DFSTestUtil.abortStream(stream);
              assertTrue(active.getClient().getLocatedBlocks(file.toString(),
                  0).isUnderConstruction());
              byte[] visible = org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(active, file);
              assertSubmittedPrefix(visible, submitted, prefix.length);
              visibleLength = visible.length;
            } else {
              output.write(tail);
              ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
                  java.util.EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.
                      SyncFlag.UPDATE_LENGTH));
              assertEquals(3, stream.getPipeline().length);
              assertEquals(0, java.util.Arrays.stream(stream.getPipeline())
                  .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count());
              output.close();
              assertTrue(active.isFileClosed(file));
              assertArrayEquals(submitted, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(active,
                  file));
              visibleLength = submitted.length;
            }
            holdDeletion.set(cleanupFailover);
            assertTrue(cluster.restartDataNode(stopped, true));
            org.apache.hadoop.hdfs.server.datanode.DataNode returned =
                cluster.getDataNodes().get(cluster.getDataNodes().size() - 1);
            GenericTestUtils.waitFor(() -> returned.getDatanodeId() != null, 50, 15000);
            assertEquals(remote.getDatanodeUuid(), returned.getDatanodeId().getDatanodeUuid());
            awaitFileDataStorage(active, 5);
            faults.verifyCapturedSnapshot(active, prefix, "before-lease-recovery");
            faults.recordReplicaLengthsBeforeRecovery(saved);
            faults.installRecoveryPaths(successor);
            if (faults.lateReport) {
              for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
                org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.pauseIBR(dn);
              }
            }
            int finalActive = successor;
            if (faults.holdRecoveryRequest) {
              assertFalse(active.recoverLease(file));
              faults.verifyRequestStillUnapplied(saved);
              faults.raceConcurrentRecoveryUpdates(prefix);
              faults.replayCapturedSameCall(prefix);
            }
            if (faults.roleChangeWhileHeld) {
              if (!faults.holdRecoveryRequest) {
                assertFalse(active.recoverLease(file));
                GenericTestUtils.waitFor(() -> faults.heldRecoveryPath != null
                    && faults.heldRecoveryPath.heldResponseBytes() > 0, 20, 5000);
              }
              assertNotNull(faults.oldRecoveryThread.get());
              assertTrue(faults.oldRecoveryThread.get().isAlive());
              finalActive = 3 - successor;
              promoteCleanupNameNode(finalActive);
              assertEquals(HAServiceState.STANDBY, state(successor));
              assertTrue(faults.oldRecoveryThread.get().isAlive(),
                  "Promotion must occur while the old recovery call remains pending");
            }
            DistributedFileSystem recoveryClient = faults.roleChangeWhileHeld ? writer : active;
            if (faults.holdNewRecoveryInit) {
              assertFalse(recoveryClient.recoverLease(file));
              faults.rejectOldRequestDuringNewRecovery(writer, file, saved);
            }
            if (readableStandbys) {
              GenericTestUtils.waitFor(() -> {
                try {
                  return recoveryClient.recoverLease(file);
                } catch (IOException failure) {
                  throw new RuntimeException(failure);
                }
              }, 100, 30000);
            }
            assertTrue(recoveryClient.isFileClosed(file));
            faults.verifyRecoveryRequestOutcome();
            if (faults.roleChangeWhileHeld) {
              finalActive = faults.holdRecoveryRequest
                  ? faults.finishLateRecoveryRequest(writer, file, prefix, finalActive)
                  : faults.finishRecoveryAcrossRoleChange(writer, file, prefix, successor,
                      finalActive);
            } else {
              faults.verifyNativeRecoveryTimeout();
            }
            faults.verifyDuplicateRecoveryUpdate();
            if (faults.lateReport) {
              assertTrue(faults.replyCaptured.get());
              assertFalse(faults.reportObserved);
              org.apache.hadoop.hdfs.protocol.LocatedBlock closed =
                  active.getClient().getLocatedBlocks(file.toString(), 0).get(0);
              assertFalse(java.util.Arrays.stream(closed.getLocations())
                  .anyMatch(dn -> dn.getDatanodeUuid().equals(faults.failedReplyUuid)),
                  "Unknown current replica must not be advertised before its IBR arrives");
              org.apache.hadoop.hdfs.server.datanode.DataNode updated = cluster.getDataNodes()
                  .stream().filter(dn -> dn.getDatanodeId().getDatanodeUuid()
                      .equals(faults.failedReplyUuid)).findFirst().orElseThrow();
              org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
                  org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                      fetchReplicaInfo(updated.getFSDataset(), saved.getBlockPoolId(),
                          saved.getBlockId());
              assertNotNull(replica);
              assertEquals(closed.getBlock().getGenerationStamp(), replica.getGenerationStamp());
              assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.
                  ReplicaState.FINALIZED, replica.getState());
              assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(active,
                  file));
              if (faults.failoverBeforeReport) {
                finalActive = 3 - successor;
                ZKFCProtocol admin = controllers[finalActive].controller.getLocalTarget()
                    .getZKFCProxy(conf, 15000);
                try {
                  admin.gracefulFailover();
                } finally {
                  RPC.stopProxy(admin);
                }
                waitForActive(finalActive);
                assertEquals(HAServiceState.STANDBY, state(successor));
                assertTrue(writer.isFileClosed(file));
                try {
                  assertArrayEquals(prefix,
                      org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer, file));
                  faults.readableBeforeReport = true;
                } catch (org.apache.hadoop.hdfs.BlockMissingException awaitingReports) {
                  // Every DN's current IBR is deliberately held. The new active can
                  // lack verified locations until reports resume; stale bytes are never accepted.
                  System.out.println("LATE_REPORT_AVAILABILITY readableBeforeReport=false"
                      + " reason=missing-current-location");
                }
              }
              faults.reportsResumedAfterClose = true;
              faults.resumeReports();
            }
            if (cleanupFailover) {
              assertTrue(deletionEntered.await(15, TimeUnit.SECONDS),
                  "Old RUR must reach the physical deletion gate");
              org.apache.hadoop.hdfs.server.datanode.ReplicaInfo held =
                  org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                      fetchReplicaInfo(returned.getFSDataset(), saved.getBlockPoolId(),
                          saved.getBlockId());
              assertNotNull(held);
              assertEquals(saved.getGenerationStamp(), held.getGenerationStamp());
              faults.pauseDeletionAcknowledgement(returned, held);
              if (faults.crashDuringCleanup) {
                // Restore the external NN and promote it while the same physical
                // old-generation deletion is held, then kill its real JVM.
                healOldJournalPathsAndRestart(oldProcess);
                healActiveSideZooKeeper(oldSession);
                promoteCleanupNameNode(0);
                assertEquals(HAServiceState.STANDBY, state(successor));
                try (DistributedFileSystem child = directOldProcessClient()) {
                  awaitFileDataStorage(child, 5);
                  assertTrue(child.isFileClosed(file));
                  assertArrayEquals(prefix,
                      org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(child, file));
                  if (faults.checkpointBeforeCrash) {
                    long previousImage = imageTxId(newestProcessImage());
                    assertTrue(child.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.
                        SafeModeAction.SAFEMODE_ENTER));
                    try {
                      child.saveNamespace();
                    } finally {
                      child.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.
                          SafeModeAction.SAFEMODE_LEAVE);
                    }
                    faults.checkpointTxId = imageTxId(newestProcessImage());
                    assertTrue(faults.checkpointTxId > previousImage);
                    assertTrue(child.isFileClosed(file));
                  }
                }
                held = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                    fetchReplicaInfo(returned.getFSDataset(), saved.getBlockPoolId(),
                        saved.getBlockId());
                assertNotNull(held);
                assertEquals(saved.getGenerationStamp(), held.getGenerationStamp());
                Process crashed = nameNodeProcess;
                faults.crashedPid = crashed.pid();
                crashed.destroyForcibly();
                assertTrue(crashed.waitFor(5, TimeUnit.SECONDS));
                assertFalse(crashed.isAlive());
                faults.crashExitCode = crashed.exitValue();
                assertNotEquals(0, faults.crashExitCode);
                finalActive = nextActive(0); // Automatic ZKFC promotion after process death.
                assertTrue(writer.isFileClosed(file));
                assertArrayEquals(prefix,
                    org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer, file));
                System.out.println("CLEANUP_PROCESS_CRASH crashedPid=" + faults.crashedPid
                    + " exit=" + faults.crashExitCode + " successor=" + finalActive
                    + " checkpoint=" + faults.checkpointBeforeCrash
                    + " oldReplicaHeld=true confirmedPrefixReadable=true");
                if (faults.checkpointBeforeCrash) {
                  // Fresh JVM loads a complete inode from the new fsimage: its
                  // transient UC/recovery index cannot survive this restart.
                  healOldJournalPathsAndRestart(crashed);
                  healActiveSideZooKeeper(oldSession);
                  String loadedImage = Files.readString(processLogDirectory.resolve(
                      "namenode-process-" + processLaunches + ".log"));
                  assertTrue(loadedImage.contains("Loaded image for txid "
                      + faults.checkpointTxId + " from "), loadedImage);
                  faults.coldImageLoaded = true;
                  promoteCleanupNameNode(0);
                  finalActive = 0;
                  try (DistributedFileSystem cold = directOldProcessClient()) {
                    awaitFileDataStorage(cold, 5);
                    assertTrue(cold.isFileClosed(file));
                    assertArrayEquals(prefix,
                        org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(cold, file));
                    assertTrue(cold.getClient().getLocatedBlocks(file.toString(), 0).get(0)
                        .isProfileMovementRequired(), "Recorded profile must survive fsimage load");
                  }
                  held = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.
                      fetchReplicaInfo(returned.getFSDataset(), saved.getBlockPoolId(),
                          saved.getBlockId());
                  assertNotNull(held);
                  assertEquals(saved.getGenerationStamp(), held.getGenerationStamp());
                  System.out.println("COLD_CHECKPOINT_RELOAD txid=" + faults.checkpointTxId
                      + " coldPid=" + nameNodeProcess.pid() + " crashedPid=" + faults.crashedPid
                      + " profilePresent=true oldReplicaHeld=true closed=true prefixReadable=true");
                }
              } else {
                finalActive = 3 - successor; // The other live in-process NN, nn1 or nn2.
                ZKFCProtocol admin = controllers[finalActive].controller.getLocalTarget()
                    .getZKFCProxy(conf, 15000);
                try {
                  admin.gracefulFailover();
                } finally {
                  RPC.stopProxy(admin);
                }
                waitForActive(finalActive);
                assertEquals(HAServiceState.STANDBY, state(successor));
                assertTrue(writer.isFileClosed(file));
                assertArrayEquals(prefix, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer,
                    file));
              }
              releaseDeletion.countDown();
              finalActive = faults.verifyHeldDeletionAcknowledgement(writer, file, saved,
                  prefix, finalActive);
            }
            DistributedFileSystem recoveredActive = cleanupFailover || faults.failoverBeforeReport
                || faults.roleChangeWhileHeld ? writer : active;
            assertEquals(faults.checkpointAfterCopyReply ? 3
                    : DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_DEFAULT,
                conf.getInt(DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_KEY,
                    DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_DEFAULT));
            long repairStarted = Time.monotonicNow();
            List<org.apache.hadoop.hdfs.protocol.LocatedBlock> restored =
                awaitFileDataReplicas(recoveredActive, file, readableStandbys);
            long repairMs = Time.monotonicNow() - repairStarted;
            assertEquals(faults.earlierBlockCount + 1, restored.size());
            if (faults.loseReply) {
              assertTrue(faults.replyCaptured.get());
              if (faults.lateReport) {
                assertTrue(faults.reportsResumedAfterClose);
              } else {
                assertTrue(faults.reportObserved);
              }
              assertTrue(java.util.Arrays.stream(restored.get(0).getLocations())
                  .anyMatch(dn -> dn.getDatanodeUuid().equals(faults.failedReplyUuid)),
                  "Updated replica with a failed success reply must remain a healthy location");
            }
            byte[] recovered = org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(recoveredActive,
                file);
            assertSubmittedPrefix(recovered, submitted, prefix.length);
            if (!readableStandbys) {
              assertArrayEquals(submitted, recovered);
            }
            org.apache.hadoop.hdfs.protocol.ExtendedBlock current =
                lastFileDataBlock(restored).getBlock();
            assertEquals(saved.getBlockPoolId(), current.getBlockPoolId());
            assertEquals(saved.getBlockId(), current.getBlockId());
            if (faults.lengthMatrix && faults.prefixLength == 4096) {
              assertEquals(saved.getGenerationStamp(), current.getGenerationStamp(),
                  "Previously complete block must not acquire a lease-recovery generation");
              assertArrayEquals(prefix, recovered);
            } else {
              assertTrue(current.getGenerationStamp() > saved.getGenerationStamp());
            }
            if (faults.dirtyTail) {
              assertTrue(current.getGenerationStamp() > faults.maxInputGeneration);
              System.out.println("RECOVERY_DIRTY_TAIL_CLOSED prefix=" + prefix.length
                  + " recoveredLength=" + recovered.length + " inputMaxGeneration="
                  + faults.maxInputGeneration + " recoveryGeneration="
                      + current.getGenerationStamp()
                  + " confirmedPrefixPreserved=true");
            }
            if (faults.lengthMatrix) {
              System.out.println("RECOVERY_LENGTH_CLOSED prefix=" + prefix.length
                  + " recoveredLength=" + recovered.length + " oldGeneration="
                  + saved.getGenerationStamp() + " newGeneration=" + current.getGenerationStamp()
                  + " oneLocatedBlock=" + (faults.earlierBlockCount == 0)
                  + " confirmedPrefixPreserved=true fullBlock="
                  + (faults.prefixLength == 4096));
            }
            assertFileDataReplicas(recoveredActive, file, recovered, restored, readableStandbys);
            faults.awaitAllRecoveryReplicasCurrent(current);
            faults.verifyCapturedSnapshot(recoveredActive, prefix, "after-lease-recovery");
            if (faults.snapshotTail) {
              // This fixture retains the same shared block. Copy-truncate requires a
              // different allowed-block set and is qualified separately.
              List<org.apache.hadoop.hdfs.protocol.LocatedBlock> snapshotBlocks = recoveredActive
                  .getClient().getLocatedBlocks(faults.capturedSnapshot.toString(), 0)
                  .getLocatedBlocks();
              assertEquals(faults.earlierBlockCount + 1, snapshotBlocks.size());
              assertEquals(current.getBlockId(),
                  lastFileDataBlock(snapshotBlocks).getBlock().getBlockId());
              assertEquals(current.getGenerationStamp(),
                  lastFileDataBlock(snapshotBlocks).getBlock().getGenerationStamp());
            }
            faults.verifyEarlierBlocks(recoveredActive, file, "after-lease-recovery");
            faults.verifyOnlyFixtureBlockFiles(current);
            faults.verifyDirtyTailChecksums(current);
            if (faults.periodicAckReport) {
              System.out.println("DELETION_ACK_PERIODIC_CONVERGED reportWaitMs="
                  + faults.periodicReportWaitMs + " totalToVerifiedReplicasMs="
                  + (Time.monotonicNow() - faults.periodicGateOpenedAt)
                  + " rf3Geo2plus1=true directDataAndAllDnSweep=true");
            }
            org.apache.hadoop.fs.FileChecksum checksum = recoveredActive.getFileChecksum(file);
            if (faults.checkpointBeforeCrash) {
              assertTrue(faults.coldImageLoaded);
              promoteCleanupNameNode(1);
              finalActive = 1;
            } else {
              healOldJournalPathsAndRestart(oldProcess);
            }
            healActiveSideZooKeeper(oldSession);
            if (faults.crashDuringCleanup) {
              assertNotEquals(faults.crashedPid, nameNodeProcess.pid());
            }
            assertEquals(HAServiceState.ACTIVE, state(finalActive));
            assertFileDataReplicas(recoveredActive, file, recovered, restored, readableStandbys);
            assertEquals(checksum, recoveredActive.getFileChecksum(file));
            faults.verifyCapturedSnapshot(writer, prefix, "after-rejoin");
            faults.verifyEarlierBlocks(writer, file, "after-rejoin");
            if (faults.snapshotTail) {
              org.apache.hadoop.fs.FileChecksum snapshotChecksum =
                  writer.getFileChecksum(faults.capturedSnapshot);
              assertNotNull(snapshotChecksum);
              try (org.apache.hadoop.fs.FSDataOutputStream append = writer.append(file)) {
                append.write(83);
              }
              byte[] extended = java.util.Arrays.copyOf(recovered, recovered.length + 1);
              extended[recovered.length] = 83;
              assertArrayEquals(extended,
                  org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(writer, file));
              faults.verifyCapturedSnapshot(writer, prefix, "after-live-append");
              assertEquals(snapshotChecksum, writer.getFileChecksum(faults.capturedSnapshot));
              System.out.println("RECOVERY_SNAPSHOT_APPEND prefix=" + prefix.length
                  + " liveLength=" + extended.length + " snapshotLength=" + prefix.length
                  + " snapshotChecksumStable=true");
              if (faults.copyTruncate) {
                finalActive = faults.verifySnapshotCopyTruncate(writer, file, prefix,
                    extended, finalActive);
              }
            }
            assertFalse(ExitUtil.terminateCalled());
            System.out.println("LIVE_PARTITION_NO_REMOTE_SPARE oldPid=" + oldProcess.pid()
                + " primarySpares=2 remoteSpares=0 sameStream=true"
                + " newWriteAck=" + !readableStandbys + " confirmedPrefixBytes=" + prefix.length
                + " visibleDuringLoss=" + visibleLength + " submittedBytes=" + submitted.length
                + " recoveredBytes=" + recovered.length + " confirmedPrefixPreserved=true"
                + " remoteRestored=true targetedPostRecoveryReport=false automaticRepair=true"
                + " requestTimeout=" + faults.requestTimeoutConfirmed
                + " requestReleased=" + faults.releaseRequestBeforeTimeout
                + " requestUpdatesApplied=" + faults.requestUpdatesApplied.get()
                + " responseRoleChange=" + faults.roleChangeWhileHeld
                + " lateSuccessForwarded=" + faults.lateSuccessForwarded
                + " heldRecoveryGeneration=" + faults.heldRecoveryGeneration
                + " newerRecoveryGeneration=" + faults.newRecoveryGeneration
                + " oldRecoveryWorkerJoined=" + faults.oldWorkerJoined
                + " responseTimeout=" + faults.nativeTimeoutConfirmed
                + " heldRecoveryBytes=" + faults.heldRecoveryBytes
                + " responseWaitMs=" + faults.responseWaitMs
                + " checkpointBeforeCrash=" + faults.checkpointBeforeCrash
                + " checkpointTxid=" + faults.checkpointTxId
                + " coldImageLoaded=" + faults.coldImageLoaded
                + " cleanupProcessCrash=" + faults.crashDuringCleanup
                + " crashedPid=" + faults.crashedPid + " crashExit=" + faults.crashExitCode
                + " readableBeforeReport=" + faults.readableBeforeReport
                + " failoverBeforeReport=" + faults.failoverBeforeReport
                + " lateRecoveryReport=" + faults.lateReport
                + " reportsResumedAfterClose=" + faults.reportsResumedAfterClose
                + " lostRecoveryReply=" + faults.loseReply
                + " cleanupFailover=" + cleanupFailover + " finalActive=" + finalActive
                + " repairMs=" + repairMs
                + " leaseRecovery=" + readableStandbys
                + " oldGS=" + saved.getGenerationStamp() + " newGS=" + current.getGenerationStamp()
                + " directAllReplicas=true rf=3 geoRequirementApplied=" + readableStandbys
                + " primaryReplicas=" + java.util.Arrays.stream(restored.get(0).getLocations())
                    .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count()
                + " remoteReplicas=" + java.util.Arrays.stream(restored.get(0).getLocations())
                    .filter(dn -> dn.getNetworkLocation().equals("/rack3")).count()
                + " checksumStableAfterHeal=true"
                + " rejoinedStandby=true sessionReplaced=true recordedProfiles=" + readableStandbys
                + " editsAsync=" + conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING,
                    true));
          }
        }
      } finally {
        faults.cleanupDirtyTail();
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(stream);
      }
    }
  }

  private static void assertSubmittedPrefix(byte[] actual, byte[] submitted, int confirmedLength) {
    assertTrue(actual.length >= confirmedLength);
    assertTrue(actual.length <= submitted.length);
    assertArrayEquals(java.util.Arrays.copyOf(submitted, actual.length), actual);
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpareBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpare();
  }

  @Test
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpare()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpare();
  }

  @Test
  @SuppressWarnings("checkstyle:LineLength")
  public void testLivePartitionZKSyncProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpareBaseline()
      throws Exception {
    testLivePartitionZKProcessJournalQuorumCutFileDataPipelineRecoveryNoRemoteSpare();
  }

  @Test
  public void testFatalJournalAsyncProcess() throws Exception {
    Path full = new Path("/process-acknowledged-with-three-journals");
    Path majority = new Path("/process-acknowledged-with-two-journals");
    Path uncertain = new Path("/process-unacknowledged");
    Path after = new Path("/process-successor-write");
    assertTrue(fs.mkdirs(full));
    assertTrue(fs.getFileStatus(full).isDirectory());
    if (readableStandbys) {
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(fs, cluster, 2));
    }
    Process original = nameNodeProcess;
    // A truthful local process fence: never approve while the old JVM is alive.
    ControlledFencer.requiredDeadProcess = original;
    ControlledFencer.requiredDeadAddress = processAddress;
    ControlledFencer.ALLOW.set(false);
    URI physical = URI.create("hdfs://127.0.0.1:" + processAddress.getPort());
    try (DistributedFileSystem writer = (DistributedFileSystem)
        FileSystem.newInstance(physical, conf)) {
      qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
      assertTrue(writer.mkdirs(majority));
      assertTrue(original.isAlive());
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      assertThrows(IOException.class, () -> writer.mkdirs(uncertain));
      assertTrue(original.waitFor(15, TimeUnit.SECONDS),
          "Required-journal failure must terminate the actual child JVM");
      assertEquals(1, original.exitValue());
    }
    String childLog = Files.readString(processLogDirectory.resolve("namenode-process-1.log"));
    assertTrue(childLog.contains("flush failed for required journal"), childLog);
    assertTrue(childLog.contains("Exiting with status 1"), childLog);
    assertFalse(ExitUtil.terminateCalled(), "Parent MiniCluster JVM must stay healthy");
    assertNotEquals(HAServiceState.ACTIVE, state(1));
    assertNotEquals(HAServiceState.ACTIVE, state(2));
    qjm.getJournalCluster().restartJournalNode(0);
    qjm.getJournalCluster().restartJournalNode(1);
    ControlledFencer.ALLOW.set(true);
    int successor = nextActive(0); // ZKFC only: no manual promotion.
    assertTrue(fenced(processAddress, true));
    assertTrue(fs.getFileStatus(full).isDirectory());
    assertTrue(fs.getFileStatus(majority).isDirectory());
    boolean uncertainRecovered = fs.exists(uncertain); // Failed ACK is an unknown outcome.
    assertTrue(fs.mkdirs(after));
    assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
    launchNameNodeProcess(); // Explicit test-harness restart, not a service supervisor.
    assertNotEquals(original.pid(), nameNodeProcess.pid());
    GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 50, 20000);
    GenericTestUtils.waitFor(() -> controllers[0].controller.getElectorForTests()
        .getWantToBeInElection(), 50, 15000);
    assertEquals(HAServiceState.ACTIVE, state(successor));
    assertTrue(fs.getFileStatus(after).isDirectory());
    assertEquals(uncertainRecovered, fs.exists(uncertain));
    assertFalse(ExitUtil.terminateCalled());
  }

  @Test
  public void testFatalJournalAsyncProcessBaseline() throws Exception {
    testFatalJournalAsyncProcess();
  }

  @Test
  public void testFatalJournalSyncProcess() throws Exception {
    testFatalJournalAsyncProcess();
  }

  @Test
  public void testFatalJournalSyncProcessBaseline() throws Exception {
    testFatalJournalAsyncProcess();
  }

  @Test
  public void testAbruptAsyncProcess() throws Exception {
    List<Path> acknowledged = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      Path path = new Path("/before-abrupt-process-death-" + i);
      assertTrue(fs.mkdirs(path));
      assertTrue(fs.getFileStatus(path).isDirectory());
      acknowledged.add(path);
    }
    if (readableStandbys) {
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(fs, cluster, 2));
    }
    Process original = nameNodeProcess;
    ControlledFencer.requiredDeadProcess = original;
    ControlledFencer.requiredDeadAddress = processAddress;
    ControlledFencer.ALLOW.set(false);
    assertTrue(original.isAlive());
    original.destroyForcibly(); // Only the child JVM owned by this fixture.
    assertTrue(original.waitFor(15, TimeUnit.SECONDS));
    assertNotEquals(0, original.exitValue());
    Files.writeString(processLogDirectory.resolve("abrupt-exit.properties"),
        "originalPid=" + original.pid() + "\nexitCode=" + original.exitValue() + "\n");
    GenericTestUtils.waitFor(() -> fenced(processAddress, false), 20, 15000);
    assertNotEquals(HAServiceState.ACTIVE, state(1));
    assertNotEquals(HAServiceState.ACTIVE, state(2));
    Configuration bounded = new Configuration(conf);
    bounded.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 2);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readableStandbys ? 500 : 0, TimeUnit.MILLISECONDS);
    Path denied = new Path("/must-not-be-written-during-abrupt-process-gap");
    try (DistributedFileSystem strict = reader(bounded)) {
      // NN2 already holds the acknowledged metadata. Strict reads still need
      // a live Active/msync and must not silently become autonomous reads.
      assertThrows(IOException.class, () -> strict.getFileStatus(acknowledged.get(4)));
      assertThrows(IOException.class, () -> strict.mkdirs(denied));
    }
    assertNotEquals(HAServiceState.ACTIVE, state(1));
    assertNotEquals(HAServiceState.ACTIVE, state(2));
    ControlledFencer.ALLOW.set(true); // The journals never stopped in this case.
    int successor = nextActive(0);
    assertTrue(fenced(processAddress, true));
    for (Path path : acknowledged) {
      assertTrue(fs.getFileStatus(path).isDirectory());
    }
    assertFalse(fs.exists(denied));
    Path after = new Path("/written-after-abrupt-process-takeover");
    assertTrue(fs.mkdirs(after));
    assertNotNull(cluster.getNameNodeRpc(successor).getFileInfo(after.toString()));
    assertTrue(fs.getFileStatus(after).isDirectory());
    launchNameNodeProcess(); // Explicit harness restart on the same storage.
    assertNotEquals(original.pid(), nameNodeProcess.pid());
    GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 50, 20000);
    GenericTestUtils.waitFor(() -> controllers[0].controller.getElectorForTests()
        .getWantToBeInElection(), 50, 15000);
    assertEquals(HAServiceState.ACTIVE, state(successor));
    for (Path path : acknowledged) {
      assertTrue(fs.getFileStatus(path).isDirectory());
    }
    assertTrue(fs.getFileStatus(after).isDirectory());
    assertFalse(ExitUtil.terminateCalled());
  }

  @Test
  public void testAbruptAsyncProcessBaseline() throws Exception {
    testAbruptAsyncProcess();
  }

  @Test
  public void testAbruptSyncProcess() throws Exception {
    testAbruptAsyncProcess();
  }

  @Test
  public void testAbruptSyncProcessBaseline() throws Exception {
    testAbruptAsyncProcess();
  }

  @Test
  public void testPrimaryPreferenceKeepsAutomaticSuccessorInPrimary() throws Exception {
    Path before = new Path("/primary-preference-before");
    assertTrue(fs.mkdirs(before));
    Thread.sleep(3100); // Let an observed other election owner become stable.
    cluster.shutdownNameNode(0);
    waitForActive(1);
    assertEquals(HAServiceState.STANDBY, state(2));
    assertTrue(fs.getFileStatus(before).isDirectory());
    assertTrue(fs.mkdirs(new Path("/primary-preference-successor")));
  }

  @Test
  public void testPrimaryPreferenceAutomaticSuccessorBaseline() throws Exception {
    testPrimaryPreferenceKeepsAutomaticSuccessorInPrimary();
  }

  @Test
  public void testPrimaryPreferenceRetainsSecondaryEligibilityWithoutFailback() throws Exception {
    Path path = new Path("/secondary-eligible-after-primary-withdrawal");
    stopController(1);
    stopController(0);
    waitForActive(2);
    assertTrue(fs.mkdirs(path));
    controllers[0] = new ControllerThread(0);
    context.addThread(controllers[0]);
    controllers[0].start();
    ZKFCTestUtil.waitForHealthState(controllers[0].controller,
        HealthMonitor.State.SERVICE_HEALTHY, context);
    GenericTestUtils.waitFor(() -> state(0) == HAServiceState.STANDBY, 20, 10000);
    assertEquals(HAServiceState.ACTIVE, state(2));
    assertTrue(fs.getFileStatus(path).isDirectory());
  }

  @Test
  public void testPrimaryPreferenceSecondaryEligibilityBaseline() throws Exception {
    testPrimaryPreferenceRetainsSecondaryEligibilityWithoutFailback();
  }

  @Test
  public void testPrimaryPreferenceExplicitGracefulFailoverOverridesPreference() throws Exception {
    Thread.sleep(3100);
    long deferrals = controllers[2].controller.getDatacenterPreferenceDeferrals();
    ZKFCProtocol admin = controllers[2].controller.getLocalTarget().getZKFCProxy(conf, 15000);
    try {
      admin.gracefulFailover();
    } finally {
      RPC.stopProxy(admin);
    }
    waitForActive(2);
    assertEquals(deferrals, controllers[2].controller.getDatacenterPreferenceDeferrals());
    assertTrue(fs.mkdirs(new Path("/explicit-secondary-active")));
  }

  @Test
  public void testPrimaryPreferenceExplicitGracefulFailoverBaseline() throws Exception {
    testPrimaryPreferenceExplicitGracefulFailoverOverridesPreference();
  }

  private class ControllerThread extends TestingThread {
    private final DFSZKFailoverController controller;
    private final Configuration serviceRpcConf;

    ControllerThread(int index) {
      super(context);
      Configuration controllerConf = new Configuration(cluster.getConfiguration(index));
      // Native restart fixtures avoid stale HA service connections across daemon restarts.
      // Keep ordinary HDFS/NN/DN configurations and cached-channel negative tests unchanged.
      controllerConf.setInt(
          CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 0);
      serviceRpcConf = controllerConf;
      System.out.println("CONTROLLER_RPC_CACHE_ISOLATED index=" + index
          + " serviceIdleMillis=0 originalIdleMillis=" + cluster.getConfiguration(index).getInt(
              CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY,
              CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_DEFAULT));
      if (zkPath != null && index == 0) {
        String quorum = "127.0.0.1:" + zkPath.address().getPort();
        controllerConf.set(ZKFailoverController.ZK_QUORUM_KEY, quorum);
        controllerConf.set(ZKFailoverController.ZK_QUORUM_KEY + ".ns1", quorum);
        controllerConf.setInt("ha.zookeeper.session-timeout.ms", 4000);
        controllerConf.setInt("ha.zookeeper.session-timeout.ms.ns1", 4000);
      }
      if (livePartitionFixture) {
        controllerConf.set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_ADDRESS_KEY + ".ns1.nn0",
            "127.0.0.1:" + controlPath.address().getPort());
      }
      controller = DFSZKFailoverController.create(controllerConf);
      setName("readable-standby-zkfc-" + index);
      setDaemon(true);
    }

    @Override
    public void doWork() throws Exception {
      try {
        assertEquals(0, controller.run(new String[0]));
      } catch (InterruptedException stopped) {
        // Expected fixture shutdown / deliberate candidate withdrawal.
      }
    }
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      for (ControllerThread controller : controllers) {
        if (controller != null) {
          controller.interrupt();
        }
      }
      for (int i = 0; i < 3; i++) {
        stopController(i);
      }
      if (context != null) {
        context.checkException();
      }
    } finally {
      try {
        if (fs != null) {
          fs.close();
        }
      } finally {
        try {
          if (nameNodeProcess != null && nameNodeProcess.isAlive()) {
            nameNodeProcess.destroy();
            if (!nameNodeProcess.waitFor(10, TimeUnit.SECONDS)) {
              nameNodeProcess.destroyForcibly();
              assertTrue(nameNodeProcess.waitFor(10, TimeUnit.SECONDS));
            }
          }
          if (controlPath != null) {
            controlPath.close();
          }
          LiveProcessFencer.child = null;
          LiveProcessFencer.address = null;
          ControlledFencer.requiredDeadProcess = null;
          ControlledFencer.requiredDeadAddress = null;
          if (qjm != null) {
            qjm.shutdown();
          }
        } finally {
          for (ServerSocket reservation : reservations) {
            reservation.close();
          }
          if (zkFactory != null) {
            zkFactory.shutdown();
          }
          if (zk != null) {
            zk.shutdown();
          }
          if (zkPath != null) {
            zkPath.close();
          }
          for (LoopbackPartitionProxy path : journalPaths) {
            path.close();
          }
        }
      }
    }
  }
}
