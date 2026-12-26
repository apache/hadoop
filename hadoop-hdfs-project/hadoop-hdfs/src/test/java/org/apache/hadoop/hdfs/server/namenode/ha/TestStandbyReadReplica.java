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
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.security.token.delegation.DelegationTokenIdentifier;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + "." + ns, "nn2,nn1,nn0");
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
  public void testStandbyReadAndActiveWrite() throws Exception {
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
  public void testLaggingReplicaFallsBackWithoutStaleNotFound() throws Exception {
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
  public void testQueuedReadSucceedsOnStandbyAfterCatchup() throws Exception {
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
    // nn1 has not caught up. Authentication to it during msync must let
    // failover reach Active, which alone can authoritatively reject the token.
    user.addToken(token);
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = (DistributedFileSystem) FileSystem.newInstance(conf)) {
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
      try (FileSystem reader = FileSystem.newInstance(conf)) {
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
}
