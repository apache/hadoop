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
import java.net.URI;
import java.lang.reflect.Proxy;
import java.lang.reflect.Field;
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.permission.AclEntry;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.ClientGSIContext;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.io.retry.RetryInvocationHandler;
import org.apache.hadoop.hdfs.tools.TestNameNodeRestartClientConnection;
import org.apache.hadoop.hdfs.tools.TestNameNodeRestartClientConnection.PooledConnection;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.hdfs.security.token.delegation.DelegationTokenIdentifier;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Real QJM, RPC, namespace and data reads with three electable NameNodes. */
@Timeout(120)
public class TestStandbyReadReplica {
  private Configuration conf;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem dfs;

  @BeforeEach
  public void startCluster() throws Exception {
    conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_ACLS_ENABLED_KEY, true);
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
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_DELEGATION_TOKEN_ALWAYS_USE_KEY, true);
    qjm = HATestUtil.setUpObserverCluster(conf, 1, 1, true);
    cluster = qjm.getDfsCluster();
    // The test helper creates an Observer at index 2; use a real Standby instead.
    cluster.transitionToStandby(2);
    // Keep in-progress tailing support, but advance each replica explicitly.
    // This makes lag tests deterministic and includes the new segment's START.
    cluster.getNamesystem(1).getEditLogTailer().stop();
    cluster.getNamesystem(2).getEditLogTailer().stop();
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, true);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + "." + ns, "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    dfs = HATestUtil.configureObserverReadFs(cluster, conf,
        ObserverReadProxyProvider.class, true);
  }

  @AfterEach
  public void stopCluster() throws Exception {
    if (dfs != null) {
      dfs.close();
    }
    if (qjm != null) {
      qjm.shutdown();
    }
  }

  private void assertSentTo(int index) throws Exception {
    assertTrue(HATestUtil.isSentToAnyOfNameNodes(dfs, cluster, index));
  }

  @Test
  public void testReturnsToRestartedLocalStandby() throws Exception {
    dfs.close();
    conf.setTimeDuration(
        HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_FAILBACK_PERIOD_KEY,
        100, TimeUnit.MILLISECONDS);
    dfs = HATestUtil.configureObserverReadFs(cluster, conf,
        ObserverReadProxyProvider.class, true);
    Path path = new Path("/local-replica-recovery");
    dfs.mkdirs(path);
    cluster.rollEditLogAndTail(0);
    // The stock helper tails only indices >= 2 (original Observer nodes).
    // This scenario also needs the remote, manually controlled Standby NN1.
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertTrue(dfs.getFileStatus(path).isDirectory());
    assertSentTo(2);
    cluster.shutdownNameNode(2);
    assertTrue(dfs.getFileStatus(path).isDirectory());
    assertSentTo(1);
    cluster.restartNameNode(2);
    cluster.getNamesystem(2).getEditLogTailer().stop();
    cluster.rollEditLogAndTail(0);
    GenericTestUtils.waitFor(() -> {
      try {
        return dfs.getFileStatus(path).isDirectory()
            && HATestUtil.isSentToAnyOfNameNodes(dfs, cluster, 2);
      } catch (IOException transientFailure) {
        throw new RuntimeException(transientFailure);
      }
    }, 50, 10000);
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
  }

  @Test
  public void testCachedClientRestartUsesRemoteReplicaAndFailsBack() throws Exception {
    assertCachedLocalRestart(true, true);
  }

  @Test
  public void testCachedClientRestartUsesActiveWhenRemoteLags() throws Exception {
    assertCachedLocalRestart(false, true);
  }

  @Test
  public void testCachedClientRestartKeepsRemoteWhenFailbackDisabled() throws Exception {
    assertCachedLocalRestart(true, false);
  }

  private void configureCachedRestartReader(boolean failback) throws Exception {
    dfs.close();
    Configuration bounded = new Configuration(conf);
    bounded.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 120000);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        3, TimeUnit.SECONDS);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_FAILBACK_PERIOD_KEY,
        failback ? 50 : 0, TimeUnit.MILLISECONDS);
    bounded.setTimeDuration(ObserverReadProxyProvider.OBSERVER_PROBE_RETRY_PERIOD_KEY,
        50, TimeUnit.MILLISECONDS);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 10);
    dfs = HATestUtil.configureObserverReadFs(cluster, bounded,
        ObserverReadProxyProvider.class, true);
  }

  private void assertCachedLocalRestart(boolean remoteReady, boolean failback) throws Exception {
    configureCachedRestartReader(failback);
    DistributedFileSystem original = dfs;
    ClientProtocol originalLogicalProxy = dfs.getClient().getNamenode();
    UserGroupInformation originalUser = UserGroupInformation.getCurrentUser();
    Path warm = new Path("/cached-restart-warm");
    dfs.mkdirs(warm);
    cluster.rollEditLogAndTail(0);
    tailReplicaToCurrentActive(1);
    assertTrue(dfs.getFileStatus(warm).isDirectory());
    assertSentTo(2);
    ObserverReadProxyProvider<?> provider = (ObserverReadProxyProvider<?>)
        ((RetryInvocationHandler<?>) Proxy.getInvocationHandler(originalLogicalProxy))
            .getProxyProvider();
    ClientProtocol local = (ClientProtocol) provider.getLastProxy().proxy;
    PooledConnection oldLocal = TestNameNodeRestartClientConnection.observeConnection(local);
    assertNotNull(oldLocal);
    GenericTestUtils.waitFor(oldLocal::isIdle, 10, 5000);
    URI oldAddress = cluster.getURI(2);
    cluster.restartNameNode(2, false); // No ClientProtocol readiness call on the old connection.
    cluster.getNamesystem(2).getEditLogTailer().stop();
    assertEquals(oldAddress, cluster.getURI(2));
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    Path fresh = new Path("/cached-restart-fresh");
    dfs.mkdirs(fresh); // Same logical client writes to active, not the local connection.
    if (remoteReady) {
      cluster.getNameNode(0).getRpcServer().rollEditLog();
      tailReplicaToCurrentActive(1);
      assertNotNull(cluster.getNamesystem(1).getFSDirectory().getINode(fresh.toString()));
    } else {
      assertNull(cluster.getNamesystem(1).getFSDirectory().getINode(fresh.toString()));
    }
    assertNull(cluster.getNamesystem(2).getFSDirectory().getINode(fresh.toString()));
    assertTrue(oldLocal.isCurrent(local));
    assertTrue(oldLocal.isIdle());
    assertFalse(oldLocal.isClosed());
    long start = System.nanoTime();
    // Exactly one caller invocation: no catch/retry, fresh Subject or proxy reset.
    assertTrue(dfs.getFileStatus(fresh).isDirectory());
    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertTrue(elapsed < 4000, "Fallback must fit the 3s logical budget plus scheduling margin");
    int fallback = remoteReady ? 1 : 0;
    assertSentTo(fallback);
    assertTrue(oldLocal.isClosed());
    assertTrue(oldLocal.closedWithEof(),
        "The real stale local connection must expose EOF internally");
    assertFalse(oldLocal.isCurrent(local));
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tailReplicaToCurrentActive(2);
    if (remoteReady) {
      tailReplicaToCurrentActive(1);
    }
    long failbackElapsed = -1;
    if (failback) {
      long failbackStart = System.nanoTime();
      GenericTestUtils.waitFor(() -> {
        try {
          return dfs.getFileStatus(fresh).isDirectory()
              && HATestUtil.isSentToAnyOfNameNodes(dfs, cluster, 2);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 20, 5000);
      failbackElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - failbackStart);
    } else {
      for (int observation = 0; observation < 3; observation++) {
        Thread.sleep(75);
        assertTrue(dfs.getFileStatus(fresh).isDirectory());
        assertSentTo(1);
      }
    }
    assertSame(original, dfs);
    assertSame(originalLogicalProxy, dfs.getClient().getNamenode());
    assertEquals(originalUser, UserGroupInformation.getCurrentUser());
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    System.out.println("READABLE_RESTART_CONNECTION_PROOF remoteReady=" + remoteReady
        + " failbackEnabled=" + failback + " firstTarget=" + fallback
        + " firstReadElapsedMs=" + elapsed + " sourceLocalStale=true oldConnectionEOF=true"
        + " firstCallerInvocations=1 freshMetadata=true sameClientAndSubject=true"
        + " finalTarget=" + (failback ? 2 : 1) + " failbackElapsedMs=" + failbackElapsed
        + " localRemainsStandby=true");
  }

  @Test
  public void testCachedActiveMsyncRestartReadsCurrentLocalReplica() throws Exception {
    assertCachedActiveMsyncRestart(true);
  }

  @Test
  public void testCachedActiveMsyncRestartDoesNotReturnStaleNotFound() throws Exception {
    assertCachedActiveMsyncRestart(false);
  }

  private void assertCachedActiveMsyncRestart(boolean localCurrent) throws Exception {
    configureCachedRestartReader(true);
    DistributedFileSystem original = dfs;
    ClientProtocol originalLogicalProxy = dfs.getClient().getNamenode();
    UserGroupInformation originalUser = UserGroupInformation.getCurrentUser();
    ObserverReadProxyProvider<?> provider = (ObserverReadProxyProvider<?>)
        ((RetryInvocationHandler<?>) Proxy.getInvocationHandler(originalLogicalProxy))
            .getProxyProvider();
    Path warm = new Path("/active-msync-warm");
    dfs.mkdirs(warm);
    ClientProtocol active = (ClientProtocol) provider.getLastProxy().proxy;
    PooledConnection oldActive = TestNameNodeRestartClientConnection.observeConnection(active);
    assertNotNull(oldActive);
    cluster.rollEditLogAndTail(0);
    tailReplicaToCurrentActive(1);
    assertTrue(dfs.getFileStatus(warm).isDirectory());
    assertSentTo(2);
    ClientProtocol local = (ClientProtocol) provider.getLastProxy().proxy;
    PooledConnection healthyLocal = TestNameNodeRestartClientConnection.observeConnection(local);
    assertNotNull(healthyLocal);
    GenericTestUtils.waitFor(() -> oldActive.isIdle() && healthyLocal.isIdle(), 10, 5000);
    Field alignment = ObserverReadProxyProvider.class.getDeclaredField("alignmentContext");
    alignment.setAccessible(true); // Observe only; never replace or reset the client's state.
    ClientGSIContext state = (ClientGSIContext) alignment.get(provider);
    long before = state.getLastSeenStateId();
    URI oldAddress = cluster.getURI(0);
    cluster.restartNameNode(0, false);
    cluster.transitionToActive(0);
    GenericTestUtils.waitFor(() -> !cluster.getNamesystem(0).isInSafeMode(), 10, 5000);
    assertEquals(oldAddress, cluster.getURI(0));
    Path fresh = new Path("/active-msync-fresh");
    // A client write would consume the old active channel and conceal the msync failure.
    assertTrue(cluster.getNameNode(0).getRpcServer().mkdirs(
        fresh.toString(), FsPermission.getDirDefault(), true));
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    long required = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    assertTrue(required > before);
    if (localCurrent) {
      tailReplicaToCurrentActive(2);
      assertNotNull(cluster.getNamesystem(2).getFSDirectory().getINode(fresh.toString()));
    } else {
      assertNull(cluster.getNamesystem(2).getFSDirectory().getINode(fresh.toString()));
    }
    assertNull(cluster.getNamesystem(1).getFSDirectory().getINode(fresh.toString()));
    assertEquals(before, state.getLastSeenStateId(), "Setup must not advance client state");
    assertTrue(oldActive.isCurrent(active));
    assertTrue(oldActive.isIdle());
    assertFalse(oldActive.isClosed());
    assertTrue(healthyLocal.isCurrent(local));
    assertFalse(healthyLocal.isClosed());
    long start = System.nanoTime();
    assertTrue(dfs.getFileStatus(fresh).isDirectory()); // One application invocation, no retry.
    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertTrue(elapsed < 4000);
    assertSentTo(localCurrent ? 2 : 0);
    long afterRead = state.getLastSeenStateId();
    assertTrue(afterRead >= required);
    assertTrue(oldActive.isClosed());
    assertTrue(oldActive.closedWithEof());
    assertFalse(oldActive.isCurrent(active));
    assertTrue(healthyLocal.isCurrent(local));
    assertFalse(healthyLocal.isClosed(), "A healthy local transport must remain reusable");
    if (!localCurrent) {
      cluster.getNameNode(0).getRpcServer().rollEditLog();
      tailReplicaToCurrentActive(2);
      GenericTestUtils.waitFor(() -> {
        try {
          return dfs.getFileStatus(fresh).isDirectory()
              && HATestUtil.isSentToAnyOfNameNodes(dfs, cluster, 2);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 20, 5000);
    }
    assertSame(original, dfs);
    assertSame(originalLogicalProxy, dfs.getClient().getNamenode());
    assertEquals(originalUser, UserGroupInformation.getCurrentUser());
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    System.out.println("ACTIVE_MSYNC_RESTART_PROOF localCurrent=" + localCurrent
        + " beforeStateId=" + before + " requiredStateId=" + required
        + " afterReadStateId=" + afterRead + " finalStateId=" + state.getLastSeenStateId()
        + " firstReadElapsedMs=" + elapsed
        + " firstTarget=" + (localCurrent ? 2 : 0)
        + " activeOldConnectionEOF=true localTransportPreserved=true"
        + " firstCallerInvocations=1 freshMetadata=true sameClientAndSubject=true finalTarget=2");
  }

  private void tailReplicaToCurrentActive(int index) throws Exception {
    long required = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.getNamesystem(index).getEditLogTailer().doTailEdits();
        return cluster.getNamesystem(index).getFSImage().getLastAppliedOrWrittenTxId() >= required;
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(interrupted);
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 10, 5000);
  }

  @Test
  public void testLocalReadAndActiveWrite() throws Exception {
    Path file = new Path("/data");
    DFSTestUtil.createFile(dfs, file, 1024, (short) 1, 7);
    assertSentTo(0);
    cluster.rollEditLogAndTail(0);
    cluster.triggerBlockReports();
    assertEquals(1024, dfs.getFileStatus(file).getLen());
    assertSentTo(2);
    assertEquals(1024, DFSTestUtil.readFileBuffer(dfs, file).length);
    assertSentTo(2);
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    dfs.delete(file, false);
    assertSentTo(0);
  }

  @Test
  public void testLaggingLocalReplicaFallsBackWithoutStaleNotFound() throws Exception {
    Path path = new Path("/new-directory");
    dfs.mkdirs(path);
    // No tailing: the local replica must not answer FileNotFound.
    long start = System.nanoTime();
    assertTrue(dfs.getFileStatus(path).isDirectory());
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertTrue(elapsedMs < 10000, "Alignment wait must terminate");
    assertSentTo(0);
  }

  @Test
  public void testQueuedReadSucceedsOnLocalReplicaAfterCatchup() throws Exception {
    // Give this test ample time to observe the queued call on a slow machine.
    Configuration localConf = cluster.getConfiguration(2);
    localConf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        10, TimeUnit.SECONDS);
    cluster.restartNameNode(2);
    cluster.getNamesystem(2).getEditLogTailer().stop();
    Path path = new Path("/catch-up");
    dfs.mkdirs(path);
    ExecutorService reader = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> result = reader.submit(() -> dfs.getFileStatus(path).isDirectory());
      GenericTestUtils.waitFor(() ->
          NameNodeAdapter.getRpcServer(cluster.getNameNode(2))
              .getRpcMetrics().getRpcRequeueCalls() > 0, 10, 5000);
      cluster.rollEditLogAndTail(0);
      assertTrue(result.get(10, TimeUnit.SECONDS));
      assertSentTo(2);
    } finally {
      reader.shutdownNow();
    }
  }

  @Test
  public void testServerOptOutFallsBackToAnotherStandby() throws Exception {
    cluster.getConfiguration(2).setBoolean(
        DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, false);
    cluster.restartNameNode(2);
    cluster.rollEditLogAndTail(0);
    // MiniDFSCluster's Observer helper tails indices >= 2 only. This test
    // falls back to index 1, so explicitly make that Standby current as well.
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    dfs.getFileStatus(new Path("/"));
    assertSentTo(1);
  }

  @Test
  public void testUnalignedLegacyClientRejected() throws Exception {
    Path path = new Path("/legacy");
    dfs.mkdirs(path);
    cluster.rollEditLogAndTail(0);
    // Direct callers have no coordinated RPC context, just like HTTP methods
    // invoking NameNodeRpcServer locally; they must not gain stale-read access.
    assertThrows(StandbyException.class,
        () -> cluster.getNameNodeRpc(2).getFileInfo(path.toString()));
    try (FileSystem legacy = FileSystem.newInstance(
        URI.create("hdfs://" + cluster.getNameNode(2)
            .getNameNodeAddress().getHostString() + ":"
            + cluster.getNameNode(2).getNameNodeAddress().getPort()), new Configuration(conf))) {
      IOException error = assertThrows(IOException.class, () -> legacy.getFileStatus(path));
      assertTrue(error.toString().contains("stateId"), error.toString());
    }
  }

  @Test
  public void testStandbyRejectsAQueuedCallWithoutItsOriginalStateId() throws Exception {
    Server.Call call = mock(Server.Call.class);
    when(call.isCallCoordinated()).thenReturn(true);
    when(call.getRpcMethodName()).thenReturn("getFileInfo");
    // Active may clamp the state ID before the call runs in the new Standby role.
    when(call.isClientStateIdPreserved()).thenReturn(false);
    Server.getCurCall().set(call);
    try {
      assertThrows(StandbyException.class,
          () -> cluster.getNameNodeRpc(2).getFileInfo("/"));
    } finally {
      Server.getCurCall().remove();
    }
  }

  @Test
  public void testServiceRpcRejectsUnalignedClient() throws Exception {
    Path path = new Path("/service-rpc");
    dfs.mkdirs(path);
    cluster.getConfiguration(2).set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_ADDRESS_KEY,
        "127.0.0.1:0");
    cluster.restartNameNode(2);
    cluster.rollEditLogAndTail(0);
    java.net.InetSocketAddress address = cluster.getNameNode(2).getServiceRpcAddress();
    try (FileSystem legacy = FileSystem.newInstance(
        URI.create("hdfs://" + address.getHostString() + ":" + address.getPort()),
        new Configuration(conf))) {
      IOException error = assertThrows(IOException.class, () -> legacy.getFileStatus(path));
      assertTrue(error.toString().contains("stateId"), error.toString());
    }
  }

  @Test
  public void testStandbyRejectsDirectWriteAndCanBePromoted() throws Exception {
    assertThrows(StandbyException.class,
        () -> cluster.getNameNodeRpc(2).delete("/not-allowed", false));
    cluster.transitionToStandby(0);
    cluster.transitionToActive(2);
    assertEquals(HAServiceState.ACTIVE,
        NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    try (DistributedFileSystem writer = cluster.getFileSystem(2)) {
      assertTrue(writer.mkdirs(new Path("/after-promotion")));
    }
  }

  @Test
  public void testDelegationTokenReadAndTamperedTokenRejection() throws Exception {
    Path path = new Path("/token-file");
    DFSTestUtil.createFile(dfs, path, 128, (short) 1, 9);
    UserGroupInformation user = UserGroupInformation.createRemoteUser("replica-reader");
    Token<DelegationTokenIdentifier> token = dfs.getDelegationToken(user.getShortUserName());
    cluster.rollEditLogAndTail(0);
    cluster.triggerBlockReports();
    // Put the lagging Standby on the path to Active for the initial msync.
    Configuration tokenReaderConf = new Configuration(conf);
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    tokenReaderConf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, false);
    tokenReaderConf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + "." + ns, "nn2,nn1,nn0");
    user.addToken(token);
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader =
          (DistributedFileSystem) FileSystem.newInstance(tokenReaderConf)) {
        assertEquals(128, DFSTestUtil.readFileBuffer(reader, path).length);
        assertTrue(HATestUtil.isSentToAnyOfNameNodes(reader, cluster, 2));
      }
      return null;
    });
    byte[] wrongPassword = token.getPassword().clone();
    wrongPassword[0] ^= 1;
    UserGroupInformation invalid = UserGroupInformation.createRemoteUser("replica-reader");
    invalid.addToken(new Token<>(token.getIdentifier(), wrongPassword,
        token.getKind(), token.getService()));
    invalid.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (FileSystem reader = FileSystem.newInstance(tokenReaderConf)) {
        assertThrows(IOException.class, () -> reader.getFileStatus(path));
      }
      return null;
    });
  }

  @Test
  public void testReadPermissionsAreStillEnforced() throws Exception {
    Path path = new Path("/private-file");
    DFSTestUtil.createFile(dfs, path, 128, (short) 1, 10);
    dfs.setPermission(path, new FsPermission((short) 0600));
    cluster.rollEditLogAndTail(0);
    cluster.triggerBlockReports();
    UserGroupInformation user = UserGroupInformation.createUserForTesting(
        "unauthorized-reader", new String[]{"unrelated-group"});
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (FileSystem reader = FileSystem.newInstance(conf)) {
        assertThrows(AccessControlException.class, () -> reader.open(path));
      }
      return null;
    });
  }

  @Test
  public void testActiveLossDoesNotSilentlyEnableDisconnectedReads() throws Exception {
    Path path = new Path("/known-before-disconnection");
    dfs.mkdirs(path);
    cluster.rollEditLogAndTail(0);
    Configuration bounded = new Configuration(conf);
    bounded.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 2);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 1);
    try (DistributedFileSystem reader = HATestUtil.configureObserverReadFs(
        cluster, bounded, ObserverReadProxyProvider.class, true)) {
      assertTrue(reader.getFileStatus(path).isDirectory());
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(reader, cluster, 2));
      cluster.shutdownNameNode(0);
      assertThrows(IOException.class, () -> reader.getFileStatus(path));
    }
  }

  @Test
  public void testClientOptOutStillUsesActive() throws Exception {
    Configuration disabled = new Configuration(conf);
    disabled.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, false);
    disabled.setLong(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY, 0);
    try (DistributedFileSystem oldClient = HATestUtil.configureObserverReadFs(
        cluster, disabled, ObserverReadProxyProvider.class, true)) {
      oldClient.getFileStatus(new Path("/"));
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(oldClient, cluster, 0));
    }
  }

  @Test
  public void testAtimeUpdateRetriesOnActiveWithoutReplicaWrite() throws Exception {
    Path file = new Path("/atime-read");
    DFSTestUtil.createFile(dfs, file, 128, (short) 1, 31);
    dfs.setTimes(file, -1, 1);
    cluster.rollEditLogAndTail(0);
    cluster.triggerBlockReports();
    long replicaTxid = cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId();
    assertEquals(1, cluster.getNamesystem(2).getFSDirectory()
        .getINode(file.toString()).getAccessTime());
    dfs.getClient().getNamenode().getBlockLocations(file.toString(), 0, 128);
    assertSentTo(0);
    assertTrue(cluster.getNameNodeRpc(0).getFileInfo(file.toString()).getAccessTime() > 1);
    assertEquals(1, cluster.getNamesystem(2).getFSDirectory()
        .getINode(file.toString()).getAccessTime());
    assertEquals(replicaTxid,
        cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId());
  }

  @Test
  public void testSnapshotXAttrsAclAndSummaryReads() throws Exception {
    Path dir = new Path("/snapshot-data");
    Path file = new Path(dir, "file");
    dfs.mkdirs(dir);
    dfs.allowSnapshot(dir);
    DFSTestUtil.createFile(dfs, file, 128, (short) 1, 32);
    dfs.setXAttr(file, "user.version", new byte[]{1});
    dfs.modifyAclEntries(file, AclEntry.parseAclSpec("user:replica-reader:r--", true));
    dfs.createSnapshot(dir, "before");
    dfs.setXAttr(file, "user.version", new byte[]{2});
    assertSentTo(0);
    cluster.rollEditLogAndTail(0);
    Path snapshotFile = new Path(dir, ".snapshot/before/file");
    assertEquals(128, dfs.getFileStatus(snapshotFile).getLen());
    assertSentTo(2);
    assertEquals(1, dfs.getXAttr(snapshotFile, "user.version")[0]);
    assertSentTo(2);
    assertEquals(2, dfs.getXAttr(file, "user.version")[0]);
    assertSentTo(2);
    assertTrue(dfs.getAclStatus(snapshotFile).getEntries().stream()
        .anyMatch(entry -> "replica-reader".equals(entry.getName())));
    assertSentTo(2);
    assertEquals(1, dfs.getContentSummary(dir).getFileCount());
    assertSentTo(2);
    assertTrue(!dfs.getSnapshotDiffReport(dir, "before", "").getDiffList().isEmpty());
    assertSentTo(2);
    assertEquals(1, dfs.listStatus(dir).length);
    assertSentTo(2);
  }

  @Test
  public void testProbeBackoffStillSyncsBeforeReadingDemotedActive() throws Exception {
    assertProbeBackoffStrictRead(true);
  }

  @Test
  public void testDisabledReplicaScanStillSyncsBeforeReadingDemotedActive() throws Exception {
    assertProbeBackoffStrictRead(false);
  }

  private void assertProbeBackoffStrictRead(boolean scanEnabled) throws Exception {
    Path directory = new Path("/probe-backoff-snapshot");
    dfs.mkdirs(directory);
    dfs.allowSnapshot(directory);
    Path snapshot = dfs.createSnapshot(directory, "before");
    Path atimeFile = new Path("/force-atime-probe-backoff");
    DFSTestUtil.createFile(dfs, atimeFile, 128, (short) 1, 73);
    dfs.setTimes(atimeFile, -1, 1);
    cluster.rollEditLogAndTail(0);
    tailReplicaToCurrentActive(1);
    cluster.triggerBlockReports();
    // Native atime retry-on-active enters probe backoff without a transport failure.
    dfs.getClient().getNamenode().getBlockLocations(atimeFile.toString(), 0, 128);
    assertSentTo(0);
    @SuppressWarnings("unchecked")
    ObserverReadProxyProvider<ClientProtocol> provider =
        (ObserverReadProxyProvider<ClientProtocol>)
            ((RetryInvocationHandler<?>) Proxy.getInvocationHandler(
                dfs.getClient().getNamenode())).getProxyProvider();
    Field probe = ObserverReadProxyProvider.class.getDeclaredField("lastObserverProbeTime");
    probe.setAccessible(true);
    assertTrue(probe.getLong(provider) > 0, "Setup must enter real probe backoff");
    provider.setObserverReadEnabled(scanEnabled);
    cluster.transitionToStandby(0);
    cluster.getNamesystem(0).getEditLogTailer().stop();
    cluster.transitionToActive(1);
    // Independent server-side mutation must not advance this reader's state ID.
    cluster.getNameNode(1).getRpcServer().deleteSnapshot(directory.toString(), "before");
    assertNull(cluster.getNameNode(1).getRpcServer().getFileInfo(snapshot.toString()));
    assertNotNull(cluster.getNamesystem(0).getFSDirectory().getINode(snapshot.toString()));
    assertFalse(dfs.exists(snapshot),
        "Strict read during probe backoff must not return the demoted active's stale snapshot");
    assertSentTo(1);
    System.out.println("PROBE_BACKOFF_STRICT_READ staleOldActive=true freshActive=1"
        + " oneCallerRead=true deletedSnapshotAbsent=true noCallerRetry=true scanEnabled="
        + scanEnabled);
  }

  @Test
  public void testWriterJournalReadsStayOnActive() throws Exception {
    assertTrue(dfs.getClient().getNamenode().getCurrentEditLogTxid() > 0);
    assertSentTo(0);
    dfs.getClient().getNamenode().getEditsFromTxid(1);
    assertSentTo(0);
    assertThrows(StandbyException.class,
        () -> cluster.getNameNodeRpc(2).getCurrentEditLogTxid());
    assertThrows(StandbyException.class,
        () -> cluster.getNameNodeRpc(2).getEditsFromTxid(1));
  }

  @Test
  public void testUnderConstructionReadAndCompletion() throws Exception {
    Path file = new Path("/open-file");
    try (FSDataOutputStream stream = dfs.create(file)) {
      stream.write(new byte[]{1, 2, 3});
      stream.hflush();
      cluster.rollEditLogAndTail(0);
      assertTrue(!dfs.isFileClosed(file));
      assertSentTo(2);
    }
    assertSentTo(0);
    cluster.rollEditLogAndTail(0);
    assertTrue(dfs.isFileClosed(file));
    assertSentTo(2);
  }


  @Test
  public void testAlignedPhysicalClientCannotReadWriterJournalFromStandby() throws Exception {
    ClientGSIContext state = new ClientGSIContext();
    ClientHAProxyFactory<ClientProtocol> factory = new ClientHAProxyFactory<>();
    factory.setAlignmentContext(state);
    ClientProtocol active = factory.createProxy(conf,
        cluster.getNameNode(0).getNameNodeAddress(), ClientProtocol.class,
        UserGroupInformation.getCurrentUser(), false);
    ClientProtocol replica = factory.createProxy(conf,
        cluster.getNameNode(2).getNameNodeAddress(), ClientProtocol.class,
        UserGroupInformation.getCurrentUser(), false);
    try {
      cluster.rollEditLogAndTail(0);
      active.msync();
      assertTrue(state.getLastSeenStateId() > 0);
      // The physical client has a real state ID and can serve an allowed READ.
      assertTrue(replica.getFileInfo("/").isDir());
      // Bypass the provider's eligibility filter: the server must still deny
      // writer-journal READs, even with the aligned physical RPC connection.
      IOException txid = assertThrows(IOException.class, replica::getCurrentEditLogTxid);
      assertTrue(txid instanceof RemoteException);
      assertTrue(((RemoteException) txid).unwrapRemoteException() instanceof StandbyException);
      IOException edits = assertThrows(IOException.class, () -> replica.getEditsFromTxid(1));
      assertTrue(edits instanceof RemoteException);
      assertTrue(((RemoteException) edits).unwrapRemoteException() instanceof StandbyException);
    } finally {
      RPC.stopProxy(replica);
      RPC.stopProxy(active);
    }
  }


  @Test
  public void testLogicalDeadlineStopsAlignmentWait() throws Exception {
    cluster.getConfiguration(2).setTimeDuration(
        DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        10, TimeUnit.SECONDS);
    cluster.restartNameNode(2);
    cluster.getNamesystem(2).getEditLogTailer().stop();
    Path path = new Path("/deadline-lag");
    dfs.mkdirs(path);
    Configuration bounded = new Configuration(conf);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        1, TimeUnit.SECONDS);
    try (DistributedFileSystem reader = HATestUtil.configureObserverReadFs(
        cluster, bounded, ObserverReadProxyProvider.class, true)) {
      long start = System.nanoTime();
      assertThrows(java.net.SocketTimeoutException.class, () -> reader.getFileStatus(path));
      assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 4000);
      // Let the server finish the cancelled call. A later request on the same
      // reader must tolerate that late response and return current namespace.
      cluster.rollEditLogAndTail(0);
      assertTrue(reader.getFileStatus(path).isDirectory());
    }
  }

  @Test
  public void testLogicalDeadlineStillAllowsFallbackWithinBudget() throws Exception {
    Path path = new Path("/deadline-fallback");
    dfs.mkdirs(path);
    Configuration bounded = new Configuration(conf);
    bounded.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        3, TimeUnit.SECONDS);
    try (DistributedFileSystem reader = HATestUtil.configureObserverReadFs(
        cluster, bounded, ObserverReadProxyProvider.class, true)) {
      assertTrue(reader.getFileStatus(path).isDirectory());
      assertTrue(HATestUtil.isSentToAnyOfNameNodes(reader, cluster, 0));
    }
  }


  @Test
  public void testQueuedReadSurvivesPromotionOfItsReplica() throws Exception {
    cluster.getConfiguration(2).setTimeDuration(
        DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        10, TimeUnit.SECONDS);
    cluster.restartNameNode(2);
    cluster.getNamesystem(2).getEditLogTailer().stop();
    Path path = new Path("/queued-during-promotion");
    dfs.mkdirs(path);
    ExecutorService caller = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> read = caller.submit(() -> dfs.getFileStatus(path).isDirectory());
      GenericTestUtils.waitFor(() -> NameNodeAdapter.getRpcServer(cluster.getNameNode(2))
          .getRpcMetrics().getRpcRequeueCalls() > 0, 10, 5000);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(2);
      assertTrue(read.get(10, TimeUnit.SECONDS));
      assertEquals(HAServiceState.ACTIVE,
          NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
      assertTrue(dfs.mkdirs(new Path("/written-after-queued-promotion")));
      assertSentTo(2);
    } finally {
      caller.shutdownNow();
    }
  }

  @Test
  public void testConcurrentSharedClientReadsAcrossActiveSwitch() throws Exception {
    Path stable = new Path("/concurrent-switch-data");
    DFSTestUtil.createFile(dfs, stable, 128, (short) 1, 71);
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    Configuration bounded = new Configuration(conf);
    bounded.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 40);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 20);
    bounded.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 100);
    java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(4);
    java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch written = new java.util.concurrent.CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(4);
    Path newPath = new Path("/visible-after-active-switch");
    try (DistributedFileSystem shared = HATestUtil.configureObserverReadFs(
        cluster, bounded, ObserverReadProxyProvider.class, true)) {
      java.util.List<Future<?>> reads = new java.util.ArrayList<>();
      for (int i = 0; i < 4; i++) {
        reads.add(callers.submit(() -> {
          assertEquals(128, shared.getFileStatus(stable).getLen());
          ready.countDown();
          assertTrue(start.await(10, TimeUnit.SECONDS));
          for (int j = 0; j < 12; j++) {
            assertEquals(128, shared.getFileStatus(stable).getLen());
          }
          assertTrue(written.await(10, TimeUnit.SECONDS));
          assertTrue(shared.getFileStatus(newPath).isDirectory());
          return null;
        }));
      }
      assertTrue(ready.await(10, TimeUnit.SECONDS));
      cluster.transitionToStandby(0);
      start.countDown();
      // Intentional, bounded no-Active interval while the readers are running.
      Thread.sleep(200);
      cluster.transitionToActive(1);
      try (DistributedFileSystem writer = cluster.getFileSystem(1)) {
        assertTrue(writer.mkdirs(newPath));
      }
      written.countDown();
      for (Future<?> read : reads) {
        read.get(20, TimeUnit.SECONDS);
      }
      assertEquals(HAServiceState.STANDBY,
          NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    } finally {
      start.countDown();
      written.countDown();
      callers.shutdownNow();
    }
  }

}
