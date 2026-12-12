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
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.ExitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

/** Real NN fatal journal failure, intercepted only at the process-exit boundary. */
@Timeout(90)
public class TestReadableStandbyNameNodeJournalFailure {
  private Configuration conf;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem logical;

  @BeforeEach
  public void resetExitState() {
    ExitUtil.resetFirstExitException();
  }

  private void start(boolean readable, boolean asyncEdits) throws Exception {
    conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, asyncEdits);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, readable);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setTimeDuration(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY,
        100, TimeUnit.MILLISECONDS);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_SELECT_INPUT_STREAMS_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_NEW_EPOCH_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_GET_JOURNAL_STATE_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_PREPARE_RECOVERY_TIMEOUT_KEY, 2000);
    conf.setInt(CommonConfigurationKeys.IPC_CLIENT_RPC_TIMEOUT_KEY, 5000);
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_KEY, 0);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.MAX_ATTEMPTS_KEY, 2);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 20);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 50);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, readable);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readable ? 3 : 0, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    conf.setBoolean(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_ENABLED_KEY + ".ns1",
        readable);
    conf.set(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_DATACENTER_KEY + ".ns1", "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + ".ns1.nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf)
        .setNumNameNodes(3).setForceRemoteEditsOnly(true);
    // MiniDFSCluster disables System.exit. The expected exit is asserted by
    // this test, not by the generic "unexpected exit on shutdown" checker.
    builder.getDfsBuilder().checkExitOnShutdown(false);
    qjm = builder.build();
    cluster = qjm.getDfsCluster();
    cluster.transitionToActive(0);
    cluster.getNamesystem(1).getEditLogTailer().stop();
    cluster.getNamesystem(2).getEditLogTailer().stop();
    logical = readable
        ? HATestUtil.configureObserverReadFs(cluster, conf,
            ObserverReadProxyProvider.class, true)
        : (DistributedFileSystem) FileSystem.newInstance(URI.create("hdfs://ns1"), conf);
  }

  @ParameterizedTest(name = "readable={0}, asyncEdits={1}")
  @CsvSource({"true,true", "false,true", "true,false", "false,false"})
  public void testFatalQuorumLossAndRestart(boolean readable, boolean asyncEdits)
      throws Exception {
    start(readable, asyncEdits);
    Path full = new Path("/acknowledged-with-three-journals");
    Path majority = new Path("/acknowledged-with-two-journals");
    Path uncertain = new Path("/unacknowledged-at-fatal-journal-failure");
    Path recoveredWrite = new Path("/written-by-recovery-active");
    Path restartedWrite = new Path("/written-by-restarted-original-nn");
    NameNode original = cluster.getNameNode(0);
    try (DistributedFileSystem writer = cluster.getFileSystem(0)) {
      assertTrue(writer.mkdirs(full));
      cluster.rollEditLogAndTail(0);
      assertTrue(logical.getFileStatus(full).isDirectory());
      if (readable) {
        assertTrue(HATestUtil.isSentToAnyOfNameNodes(logical, cluster, 2));
      }
      qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
      assertTrue(writer.mkdirs(majority)); // real namespace ACK with 2/3 JNs
      assertFalse(ExitUtil.terminateCalled());
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      IOException failure = assertThrows(IOException.class, () -> writer.mkdirs(uncertain));
      assertTrue(failure instanceof RemoteException, failure.toString());
      assertTrue(((RemoteException) failure).getClassName().contains("ExitException"),
          failure.toString());
      GenericTestUtils.waitFor(ExitUtil::terminateCalled, 10, 5000);
      ExitUtil.ExitException exit = ExitUtil.getFirstExitException();
      assertEquals(1, exit.status);
      assertTrue(exit.getMessage().toLowerCase(Locale.ROOT).contains("journal"),
          exit.getMessage());
    }
    // A real JVM would be dead now. Do not query or reuse its in-memory
    // namespace. Abort (do not finalize) its log and explicitly dispose the NN.
    NameNodeAdapter.abortEditLogs(original);
    cluster.shutdownNameNode(0);
    assertNull(cluster.getNameNode(0));
    ExitUtil.resetFirstExitException();
    assertThrows(IOException.class, () -> logical.getFileStatus(full));
    assertFalse(ExitUtil.terminateCalled());

    qjm.getJournalCluster().restartJournalNode(0);
    qjm.getJournalCluster().restartJournalNode(1);
    cluster.transitionToActive(1); // manual recovery; no ZKFC in this fixture
    boolean uncertainRecovered;
    try (DistributedFileSystem recovered = cluster.getFileSystem(1)) {
      assertTrue(recovered.getFileStatus(full).isDirectory());
      assertTrue(recovered.getFileStatus(majority).isDirectory());
      // Failed ACK is an unknown outcome: absence is not asserted.
      uncertainRecovered = recovered.exists(uncertain);
      assertTrue(recovered.mkdirs(recoveredWrite));
    }
    cluster.rollEditLogAndTail(1);
    assertTrue(logical.getFileStatus(majority).isDirectory());
    assertTrue(logical.getFileStatus(recoveredWrite).isDirectory());
    cluster.restartNameNode(0);
    assertNotSame(original, cluster.getNameNode(0));
    assertEquals(HAServiceState.STANDBY,
        NameNodeAdapter.getServiceState(cluster.getNameNode(0)));
    cluster.transitionToStandby(1);
    cluster.transitionToActive(0);
    try (DistributedFileSystem restarted = cluster.getFileSystem(0)) {
      assertTrue(restarted.getFileStatus(full).isDirectory());
      assertTrue(restarted.getFileStatus(majority).isDirectory());
      assertTrue(restarted.getFileStatus(recoveredWrite).isDirectory());
      assertEquals(uncertainRecovered, restarted.exists(uncertain));
      assertTrue(restarted.mkdirs(restartedWrite));
    }
    cluster.rollEditLogAndTail(0);
    assertTrue(logical.getFileStatus(restartedWrite).isDirectory());
    assertFalse(ExitUtil.terminateCalled(), "Healthy recovery must not terminate again");
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (logical != null) {
        logical.close();
      }
    } finally {
      try {
        if (cluster != null) {
          // Crash-style test cleanup: never append END to a poisoned stream.
          for (int i = 0; i < 3; i++) {
            if (cluster.getNameNode(i) != null) {
              NameNodeAdapter.abortEditLogs(cluster.getNameNode(i));
            }
          }
        }
        if (qjm != null) {
          qjm.shutdown();
        }
      } finally {
        ExitUtil.resetFirstExitException();
      }
    }
  }
}
