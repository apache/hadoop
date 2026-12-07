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
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.NameNodeProxies;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.ipc.RetriableException;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** New boundary RPC and its synced-prefix source,not an autonomous data-read test. */
@Timeout(90)
public class TestAutonomousReadBoundaryRpc {
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem dfs;
  private Configuration conf;

  private void start(boolean async, boolean enabled) throws Exception {
    conf = new Configuration();
    if (enabled) {
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    }
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, async);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean("dfs.ha.allow.stale.reads", false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1000);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 10);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(3);
    builder.getDfsBuilder().numDataNodes(1);
    qjm = builder.build();
    cluster = qjm.getDfsCluster();
    cluster.transitionToActive(0);
    cluster.waitActive();
    dfs = HATestUtil.configureFailoverFs(cluster, conf);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (dfs != null) {
        dfs.close();
      }
    } finally {
      if (qjm != null) {
        qjm.shutdown();
      }
    }
  }

  private ClientProtocol endpoint(int index, UserGroupInformation user) throws IOException {
    return NameNodeProxies.createNonHAProxy(conf, cluster.getNameNode(index).getNameNodeAddress(),
        ClientProtocol.class, user, false).getProxy();
  }

  private static <T extends IOException> T cause(IOException failure, Class<T> type) {
    IOException unwrapped = failure instanceof RemoteException
        ? ((RemoteException) failure).unwrapRemoteException(type) : failure;
    assertTrue(type.isInstance(unwrapped), unwrapped.toString());
    return type.cast(unwrapped);
  }

  private void closedFile() throws Exception {
    try (FSDataOutputStream stream = dfs.create(new Path("/boundary-file"))) {
      stream.write(new byte[1025]);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testSyncedPrefixAndEpochAcrossFailover(boolean async) throws Exception {
    start(async, true);
    closedFile();
    FSEditLog log = cluster.getNamesystem(0).getEditLog();
    long synced = log.getSyncTxId();
    long written = log.getLastWrittenTxId();
    AutonomousReadBoundary first = dfs.getClient().getNamenode()
        .getAutonomousReadBoundary("boot-a/request-1", synced);
    assertEquals(cluster.getNamesystem(0).getBlockPoolId(), first.getBlockPoolId());
    assertEquals("boot-a/request-1", first.getReceiverId());
    assertEquals(synced, first.getSyncedTxId());
    AutonomousReadBoundary quiet = dfs.getClient().getNamenode()
        .getAutonomousReadBoundary("boot-a/request-2", synced);
    assertEquals(first.getWriterEpoch(), quiet.getWriterEpoch());
    assertEquals(synced, quiet.getSyncedTxId());
    assertEquals(written, log.getLastWrittenTxId());
    ClientProtocol active = endpoint(0, UserGroupInformation.getCurrentUser());
    try {
      IOException future = assertThrows(IOException.class,
          () -> active.getAutonomousReadBoundary("boot-a/future", Long.MAX_VALUE));
      cause(future, RetriableException.class);
    } finally {
      RPC.stopProxy(active);
    }
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    AutonomousReadBoundary next = dfs.getClient().getNamenode()
        .getAutonomousReadBoundary("boot-a/new-epoch", synced);
    assertTrue(next.getWriterEpoch() > first.getWriterEpoch());
    assertTrue(next.getSyncedTxId() >= synced);
    assertEquals(first.getBlockPoolId(), next.getBlockPoolId());
    assertTrue(dfs.mkdirs(new Path("/ordinary-write-after-boundary")));
    System.out.println("BOUNDARY_RPC_PROOF async=" + async
        + " syncedPrefix=true quietNoEdits=true correlation=true futureMinimumRejected=true"
        + " failoverEpochIncreased=true ordinaryWrite=true");
  }

  @Test
  public void testDefaultDisabled() throws Exception {
    start(false, false);
    IOException failure = assertThrows(IOException.class, () -> dfs.getClient().getNamenode()
        .getAutonomousReadBoundary("boot-a/disabled", 0));
    cause(failure, UnsupportedActionException.class);
    System.out.println("BOUNDARY_RPC_PROOF defaultDisabled=true");
  }

  @Test
  public void testReadableStandbyAndObserverCannotConfirm() throws Exception {
    start(false, true);
    ClientProtocol standby = endpoint(1, UserGroupInformation.getCurrentUser());
    try {
      cause(assertThrows(IOException.class,
          () -> standby.getAutonomousReadBoundary("boot-a/standby", 0)), StandbyException.class);
    } finally {
      RPC.stopProxy(standby);
    }
    cluster.transitionToObserver(2);
    ClientProtocol observer = endpoint(2, UserGroupInformation.getCurrentUser());
    try {
      cause(assertThrows(IOException.class,
          () -> observer.getAutonomousReadBoundary("boot-a/observer", 0)), StandbyException.class);
    } finally {
      RPC.stopProxy(observer);
    }
    System.out.println("BOUNDARY_RPC_PROOF standbyAndObserverRejected=true");
  }

  @Test
  public void testUnprivilegedUserCannotRequestProof() throws Exception {
    start(false, true);
    UserGroupInformation user = UserGroupInformation.createUserForTesting(
        "boundary-denied", new String[]{"users"});
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      ClientProtocol proxy = endpoint(0, user);
      try {
        cause(assertThrows(IOException.class,
            () -> proxy.getAutonomousReadBoundary("boot-a/denied", 0)),
            AccessControlException.class);
      } finally {
        RPC.stopProxy(proxy);
      }
      return null;
    });
    System.out.println("BOUNDARY_RPC_PROOF superuserRequired=true");
  }

  @Test
  public void testQuietLiveActiveWithoutMajorityCannotReturnProof() throws Exception {
    start(false, true);
    closedFile();
    long synced = cluster.getNamesystem(0).getEditLog().getSyncTxId();
    dfs.getClient().getNamenode().getAutonomousReadBoundary("boot-a/before-loss", synced);
    try {
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      qjm.getJournalCluster().getJournalNode(2).stopAndJoin(0);
      IOException failure = assertThrows(IOException.class, () -> dfs.getClient().getNamenode()
          .getAutonomousReadBoundary("boot-a/lost-majority", synced));
      assertTrue(failure.toString().contains("quorum")
          || failure.toString().contains("Quorum"), failure.toString());
      assertEquals("active", cluster.getNamesystem(0).getHAState());
    } finally {
      qjm.getJournalCluster().restartJournalNode(1);
      qjm.getJournalCluster().restartJournalNode(2);
    }
    try {
      dfs.getClient().getNamenode().getAutonomousReadBoundary("boot-a/restored", synced);
      System.out.println("BOUNDARY_RPC_PROOF quietLiveActive=true majorityRequired=true"
          + " restored=true crashStyleCleanup=true");
    } finally {
      // Restarted JNs retain edits,but no longer have the old append stream open.
      // This fault fixture must stop the old writer without appending END to it.
      NameNodeAdapter.abortEditLogs(cluster.getNameNode(0));
    }
  }

  @Test
  public void testUsesSyncedPrefixNotUnflushedWrittenTxId() throws Exception {
    FSEditLog log = spy(new FSEditLog(new Configuration(), mock(NNStorage.class), List.of()));
    QuorumJournalManager manager = mock(QuorumJournalManager.class);
    when(manager.confirmWriterEpoch()).thenReturn(17L);
    JournalSet.JournalAndStream shared = new JournalSet.JournalAndStream(manager, true, true);
    shared.setCurrentStreamForTests(mock(EditLogOutputStream.class));
    JournalSet journals = mock(JournalSet.class);
    when(journals.getAllJournalStreams()).thenReturn(List.of(shared));
    log.setJournalSetForTesting(journals);
    doReturn(true).when(log).isOpenForWrite();
    doReturn(5L).when(log).getSyncTxId();
    doReturn(9L).when(log).getLastWrittenTxId();
    AutonomousReadBoundary boundary = log.confirmAutonomousReadBoundary("pool", "boot/1", 5);
    assertEquals(5, boundary.getSyncedTxId());
    assertEquals(17, boundary.getWriterEpoch());
    assertThrows(RetriableException.class,
        () -> log.confirmAutonomousReadBoundary("pool", "boot/2", 6));
    verify(manager, times(1)).confirmWriterEpoch();
    System.out.println(
        "BOUNDARY_RPC_PROOF modeledSynced=5 written=9 returned=5 minimum6Rejected=true");
  }
}
