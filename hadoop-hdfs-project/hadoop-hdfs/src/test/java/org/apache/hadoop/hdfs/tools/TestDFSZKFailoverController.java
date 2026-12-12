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

import static org.apache.hadoop.hdfs.DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_BIND_HOST_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.IOException;
import java.io.EOFException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeoutException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.ha.ClientBaseWithFixes;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.HealthMonitor;
import org.apache.hadoop.ha.TestNodeFencer.AlwaysSucceedFencer;
import org.apache.hadoop.ha.ZKFCTestUtil;
import org.apache.hadoop.ha.ZKFailoverController;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.MiniDFSNNTopology;
import org.apache.hadoop.hdfs.server.namenode.EditLogFileOutputStream;
import org.apache.hadoop.hdfs.server.namenode.MockNameNodeResourceChecker;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.server.protocol.NamenodeProtocols;
import org.apache.hadoop.net.ServerSocketUtil;
import org.apache.hadoop.ipc.ProtocolTranslator;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ha.ZKFCProtocol;
import org.apache.hadoop.security.UserGroupInformation;
import java.security.PrivilegedExceptionAction;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.test.LambdaTestUtils;
import org.apache.hadoop.test.MultithreadedTestUtil.TestContext;
import org.apache.hadoop.test.MultithreadedTestUtil.TestingThread;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.function.Supplier;

public class TestDFSZKFailoverController extends ClientBaseWithFixes {
  private static final String LOCALHOST_SERVER_ADDRESS = "127.0.0.1";
  private static final String WILDCARD_ADDRESS = "0.0.0.0";
  private Configuration conf;
  private MiniDFSCluster cluster;
  private TestContext ctx;
  private ZKFCThread thr1, thr2;
  private FileSystem fs;

  static {
    // Make tests run faster by avoiding fsync()
    EditLogFileOutputStream.setShouldSkipFsyncForTesting(true);
  }
  
  @BeforeEach
  public void setup() throws Exception {
    conf = new Configuration();
    // Specify the quorum per-nameservice, to ensure that these configs
    // can be nameservice-scoped.
    conf.set(ZKFailoverController.ZK_QUORUM_KEY + ".ns1", hostPort);
    conf.set(DFSConfigKeys.DFS_HA_FENCE_METHODS_KEY,
        AlwaysSucceedFencer.class.getName());
    conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, true);

    // Turn off IPC client caching, so that the suite can handle
    // the restart of the daemons between test cases.
    conf.setInt(
        CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY,
        0);

    // Get random port numbers in advance. Because ZKFCs and DFSHAAdmin
    // needs rpc port numbers of all ZKFCs, Setting 0 does not work here.
    conf.setInt(DFSConfigKeys.DFS_HA_ZKFC_PORT_KEY + ".ns1.nn1",
        ServerSocketUtil.getPort(10023, 100));
    conf.setInt(DFSConfigKeys.DFS_HA_ZKFC_PORT_KEY + ".ns1.nn2",
        ServerSocketUtil.getPort(10024, 100));
  }

  private void startCluster() throws Exception {
    // prefer non-ephemeral port to avoid port collision on restartNameNode
    MiniDFSNNTopology topology = new MiniDFSNNTopology()
        .addNameservice(new MiniDFSNNTopology.NSConf("ns1")
            .addNN(new MiniDFSNNTopology.NNConf("nn1")
                .setIpcPort(ServerSocketUtil.getPort(10021, 100)))
            .addNN(new MiniDFSNNTopology.NNConf("nn2")
                .setIpcPort(ServerSocketUtil.getPort(10022, 100))));
    cluster = new MiniDFSCluster.Builder(conf)
        .nnTopology(topology)
        .numDataNodes(0)
        .build();
    cluster.waitActive();

    ctx = new TestContext();
    ctx.addThread(thr1 = new ZKFCThread(ctx, 0));
    assertEquals(0, thr1.zkfc.run(new String[]{"-formatZK"}));

    thr1.start();
    waitForHAState(0, HAServiceState.ACTIVE);

    ctx.addThread(thr2 = new ZKFCThread(ctx, 1));
    thr2.start();

    // Wait for the ZKFCs to fully start up
    ZKFCTestUtil.waitForHealthState(thr1.zkfc,
        HealthMonitor.State.SERVICE_HEALTHY, ctx);
    ZKFCTestUtil.waitForHealthState(thr2.zkfc,
        HealthMonitor.State.SERVICE_HEALTHY, ctx);

    fs = HATestUtil.configureFailoverFs(cluster, conf);
  }
  
  @AfterEach
  public void shutdown() throws Exception {
    if (cluster != null) {
      cluster.shutdown();
      cluster = null;
    }
    
    if (thr1 != null) {
      thr1.interrupt();
      thr1 = null;
    }
    if (thr2 != null) {
      thr2.interrupt();
      thr2 = null;
    }
    if (ctx != null) {
      ctx.stop();
      ctx = null;
    }
  }

  @Test
  @Timeout(value = 60)
  /**
   * Ensure the cluster simply starts with a hdfs jceks credential provider
   * configured. HDFS-14013.
   */
  public void testZFFCStartsWithCredentialProviderReferencingHDFS()
      throws Exception{
    // Create a provider path on HDFS
    conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH,
        "jceks://hdfs/tmp/test.jceks");
    //
    startCluster();
  }

  /**
   * Test that thread dump is captured after NN state changes.
   */
  @Test
  @Timeout(value = 60)
  public void testThreadDumpCaptureAfterNNStateChange() throws Exception {
    startCluster();
    MockNameNodeResourceChecker mockResourceChecker =
        new MockNameNodeResourceChecker(conf);
    mockResourceChecker.setResourcesAvailable(false);
    cluster.getNameNode(0).getNamesystem()
        .setNNResourceChecker(mockResourceChecker);
    waitForHAState(0, HAServiceState.STANDBY);
    while (!thr1.zkfc.isThreadDumpCaptured()) {
      Thread.sleep(1000);
    }
  }

  /**
   * Test that automatic failover is triggered by shutting the
   * active NN down.
   */
  @Test
  @Timeout(value = 60)
  public void testFailoverAndBackOnNNShutdownWithStandbyReads() throws Exception {
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    // Reuse the upstream shutdown/restart/fencing assertions with readable
    // Standbys enabled. They must retain their normal ZKFC election behavior.
    testFailoverAndBackOnNNShutdown();
  }

  @Test
  @Timeout(value = 60)
  public void testFailoverAndBackOnNNShutdown() throws Exception {
    startCluster();
    Path p1 = new Path("/dir1");
    Path p2 = new Path("/dir2");

    // Write some data on the first NN
    fs.mkdirs(p1);
    // Shut it down, causing automatic failover
    cluster.shutdownNameNode(0);
    // Data should still exist. Write some on the new NN
    assertTrue(fs.exists(p1));
    fs.mkdirs(p2);
    assertEquals(AlwaysSucceedFencer.getLastFencedService().getAddress(),
        thr1.zkfc.getLocalTarget().getAddress());
    
    // Start the first node back up
    cluster.restartNameNode(0);
    // This should have no effect -- the new node should be STANDBY.
    waitForHAState(0, HAServiceState.STANDBY);
    assertTrue(fs.exists(p1));
    assertTrue(fs.exists(p2));
    // Shut down the second node, which should failback to the first
    cluster.shutdownNameNode(1);
    waitForHAState(0, HAServiceState.ACTIVE);

    // First node should see what was written on the second node while it was down.
    assertTrue(fs.exists(p1));
    assertTrue(fs.exists(p2));
    assertEquals(AlwaysSucceedFencer.getLastFencedService().getAddress(),
        thr2.zkfc.getLocalTarget().getAddress());
  }
  
  @Test
  @Timeout(value = 60)
  public void testManualFailoverAfterRestartWithCachedPromotionConnection() throws Exception {
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 120000);
    startCluster();
    ZKFCProtocol admin1 = thr2.zkfc.getLocalTarget().getZKFCProxy(conf, 15000);
    HAServiceProtocol observation = null;
    ZKFCProtocol admin0 = null;
    try {
      admin1.gracefulFailover();
      waitForHAState(0, HAServiceState.STANDBY);
      waitForHAState(1, HAServiceState.ACTIVE);
      int timeout = conf.getInt(CommonConfigurationKeys.HA_FC_NEW_ACTIVE_TIMEOUT_KEY,
          CommonConfigurationKeys.HA_FC_NEW_ACTIVE_TIMEOUT_DEFAULT);
      observation = UserGroupInformation.getLoginUser().doAs(
          (PrivilegedExceptionAction<HAServiceProtocol>)
              () -> thr1.zkfc.getLocalTarget().getProxy(conf, timeout));
      // Initial automatic election has already used this promotion connection.
      Object pb = ((ProtocolTranslator) observation).getUnderlyingProxyObject();
      Object invoker = Proxy.getInvocationHandler(pb);
      Map<?, ?> pool = (Map<?, ?>) promotionField(promotionField(invoker, "client"), "connections");
      Object key = RPC.getConnectionIdForProxy(observation);
      Object old = pool.get(key);
      assertNotNull(old);
      GenericTestUtils.waitFor(() -> ((Map<?, ?>) promotionField(old, "calls")).isEmpty()
          && ((Thread) old).getState() == Thread.State.TIMED_WAITING, 10, 5000);
      assertFalse(((AtomicBoolean) promotionField(old, "shouldCloseConnection")).get());
      cluster.restartNameNode(0, false);
      assertEquals(HAServiceState.STANDBY,
          cluster.getNameNode(0).getRpcServer().getServiceStatus().getState());
      ZKFCTestUtil.waitForHealthState(thr1.zkfc,
          HealthMonitor.State.SERVICE_HEALTHY, ctx);
      assertSame(old, pool.get(key));
      assertFalse(((AtomicBoolean) promotionField(old, "shouldCloseConnection")).get());
      admin0 = thr1.zkfc.getLocalTarget().getZKFCProxy(conf, 15000);
      ZKFCProtocol call = admin0;
      IOException failure = assertThrows(IOException.class, call::gracefulFailover);
      assertTrue(failure.toString().contains("ServiceFailedException"), failure.toString());
      assertTrue(failure.toString().contains("transitionToActive"), failure.toString());
      assertTrue(((AtomicBoolean) promotionField(old, "shouldCloseConnection")).get());
      Throwable cause = (Throwable) promotionField(old, "closeException");
      while (cause != null && !(cause instanceof EOFException)) {
        cause = cause.getCause();
      }
      assertNotNull(cause, "Actual cached promotion connection must close with EOF");
      System.out.println("ZKFC_CACHED_PROMOTION_PROOF oneAdminInvocation=true"
          + " outerServiceFailedException=true innerTransitionToActiveEOF=true"
          + " actualOldPromotionConnectionEOF=true noSyntheticFailure=true"
          + " roleAfterError="
          + cluster.getNameNode(0).getRpcServer().getServiceStatus().getState());
      // The failed request does not promise NN0 wins the subsequent election.
      GenericTestUtils.waitFor(() -> {
        try {
          HAServiceState first = cluster.getNameNode(0).getRpcServer()
              .getServiceStatus().getState();
          HAServiceState second = cluster.getNameNode(1).getRpcServer()
              .getServiceStatus().getState();
          return (first == HAServiceState.ACTIVE && second == HAServiceState.STANDBY)
              || (first == HAServiceState.STANDBY && second == HAServiceState.ACTIVE);
        } catch (IOException unavailable) {
          throw new RuntimeException(unavailable);
        }
      }, 20, 15000);
      assertTrue(fs.mkdirs(new Path("/after-promotion-error")));
      assertTrue(fs.getFileStatus(new Path("/after-promotion-error")).isDirectory());
      System.out.println("ZKFC_CACHED_PROMOTION_CONVERGED role0="
          + cluster.getNameNode(0).getRpcServer().getServiceStatus().getState()
          + " role1=" + cluster.getNameNode(1).getRpcServer().getServiceStatus().getState()
          + " callerRetry=false writeAndRead=true");
    } finally {
      RPC.stopProxy(admin1);
      if (admin0 != null) {
        RPC.stopProxy(admin0);
      }
      if (observation != null) {
        RPC.stopProxy(observation);
      }
    }
  }

  /** Read-only view of the actual native IPC promotion channel. */
  private static Object promotionField(Object target, String name) {
    for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
      try {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
      } catch (NoSuchFieldException next) {
        continue;
      } catch (IllegalAccessException failure) {
        throw new AssertionError(failure);
      }
    }
    throw new AssertionError("Missing field " + name);
  }

  @Test
  @Timeout(value = 30)
  public void testManualFailover() throws Exception {
    startCluster();
    thr2.zkfc.getLocalTarget().getZKFCProxy(conf, 15000).gracefulFailover();
    waitForHAState(0, HAServiceState.STANDBY);
    waitForHAState(1, HAServiceState.ACTIVE);

    thr1.zkfc.getLocalTarget().getZKFCProxy(conf, 15000).gracefulFailover();
    waitForHAState(0, HAServiceState.ACTIVE);
    waitForHAState(1, HAServiceState.STANDBY);
  }

  @Test
  @Timeout(value = 30)
  public void testWithoutBindAddressSet() throws Exception {
    startCluster();
    DFSZKFailoverController zkfc = DFSZKFailoverController.create(
        conf);

    assertEquals(zkfc.getRpcAddressToBindTo().getHostString(), LOCALHOST_SERVER_ADDRESS,
        "Bind address not expected to be wildcard by default.");
  }

  @Test
  @Timeout(value = 30)
  public void testWithBindAddressSet() throws Exception {
    startCluster();
    conf.set(DFS_NAMENODE_SERVICE_RPC_BIND_HOST_KEY, WILDCARD_ADDRESS);
    DFSZKFailoverController zkfc = DFSZKFailoverController.create(
        conf);
    String addr = zkfc.getRpcAddressToBindTo().getHostString();

    assertEquals(addr, WILDCARD_ADDRESS, "Bind address " + addr + " is not wildcard.");
  }

  /**
   * Tests that a Namenode in Observer state rejects any state transition
   * request from ZKFC, as a result of namenode's participation in the ZK
   * election before getting transition to Observer state, since Observer
   * Namenode isn't supposed to participate in ZKFC elections.
   */
  @Test
  public void testObserverRejectZkfcCall() throws Exception {
    startCluster();
    NamenodeProtocols nn1 = cluster.getNameNode(1).getRpcServer();
    nn1.transitionToObserver(
        new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER_FORCED));
    waitForHAState(1, HAServiceState.OBSERVER);
    LambdaTestUtils.intercept(AccessControlException.class,
        "denied since the namenode is in Observer state.",
        () -> nn1.transitionToStandby(
            new StateChangeRequestInfo(RequestSource.REQUEST_BY_ZKFC)));
  }

  @Test
  @Timeout(value = 30)
  public void testManualFailoverWithDFSHAAdmin() throws Exception {
    startCluster();
    DFSHAAdmin tool = new DFSHAAdmin();
    tool.setConf(conf);
    assertEquals(0, tool.run(new String[]{"-failover", "nn1", "nn2"}));
    waitForHAState(0, HAServiceState.STANDBY);
    waitForHAState(1, HAServiceState.ACTIVE);
    assertEquals(0, tool.run(new String[]{"-failover", "nn2", "nn1"}));
    waitForHAState(0, HAServiceState.ACTIVE);
    waitForHAState(1, HAServiceState.STANDBY);
    // Answer "yes" to the prompt for --forcemanual
    InputStream inOriginial = System.in;
    System.setIn(new ByteArrayInputStream("yes\n".getBytes()));
    int result = tool.run(
        new String[]{"-transitionToObserver", "-forcemanual", "nn2"});
    assertEquals(0, result, "State transition returned: " + result);
    waitForHAState(1, HAServiceState.OBSERVER);
    // Answer "yes" to the prompt for --forcemanual
    System.setIn(new ByteArrayInputStream("yes\n".getBytes()));
    result = tool.run(
        new String[]{"-transitionToStandby", "-forcemanual", "nn2"});
    System.setIn(inOriginial);
    assertEquals(0, result, "State transition returned: " + result);
    waitForHAState(1, HAServiceState.STANDBY);
  }

  @Test
  @Timeout(value = 30)
  public void testElectionOnObserver() throws Exception{
    startCluster();
    InputStream inOriginial = System.in;
    try {
      DFSHAAdmin tool = new DFSHAAdmin();
      tool.setConf(conf);

      // Transition nn2 to Observer
      System.setIn(new ByteArrayInputStream("yes\n".getBytes()));
      int result = tool.run(
          new String[]{"-transitionToObserver", "-forcemanual", "nn2"});
      assertEquals(0, result, "State transition returned: " + result);
      waitForHAState(1, HAServiceState.OBSERVER);
      waitForZKFCState(thr2.zkfc, HAServiceState.OBSERVER);

      // Call recheckElectability
      thr2.zkfc.getLocalTarget().getZKFCProxy(conf, 15000).cedeActive(-1);

      // This namenode is in observer state, it shouldn't join election
      assertEquals(false, thr2.zkfc.getElectorForTests().getWantToBeInElection());
    } finally {
      System.setIn(inOriginial);
    }
  }

  private void waitForHAState(int nnidx, final HAServiceState state)
      throws TimeoutException, InterruptedException {
    final NameNode nn = cluster.getNameNode(nnidx);
    GenericTestUtils.waitFor(new Supplier<Boolean>() {
      @Override
      public Boolean get() {
        try {
          return nn.getRpcServer().getServiceStatus().getState() == state;
        } catch (Exception e) {
          e.printStackTrace();
          return false;
        }
      }
    }, 50, 15000);
  }

  private void waitForZKFCState(DFSZKFailoverController zkfc,
      final HAServiceState state)
      throws TimeoutException, InterruptedException{
    GenericTestUtils.waitFor(
        () -> zkfc.getServiceState() == state,
        50, 15000);
  }

  /**
   * Test-thread which runs a ZK Failover Controller corresponding
   * to a given NameNode in the minicluster.
   */
  private class ZKFCThread extends TestingThread {
    private final DFSZKFailoverController zkfc;

    public ZKFCThread(TestContext ctx, int idx) {
      super(ctx);
      this.zkfc = DFSZKFailoverController.create(
          cluster.getConfiguration(idx));
    }

    @Override
    public void doWork() throws Exception {
      try {
        assertEquals(0, zkfc.run(new String[0]));
      } catch (InterruptedException ie) {
        // Interrupted by main thread, that's OK.
      }
    }
  }

}
