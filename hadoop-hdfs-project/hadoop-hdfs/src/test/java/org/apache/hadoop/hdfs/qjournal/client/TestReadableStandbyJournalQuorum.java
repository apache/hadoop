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
package org.apache.hadoop.hdfs.qjournal.client;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.qjournal.MiniJournalCluster;
import org.apache.hadoop.hdfs.qjournal.QJMTestUtil;
import org.apache.hadoop.hdfs.server.namenode.EditLogInputStream;
import org.apache.hadoop.hdfs.server.namenode.EditLogOutputStream;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

/** Real journal quorum boundaries; does not suppress a NameNode fatal exit. */
@Timeout(60)
public class TestReadableStandbyJournalQuorum {
  private Configuration conf;
  private MiniJournalCluster cluster;
  private final List<QuorumJournalManager> managers = new ArrayList<>();
  private final List<EditLogOutputStream> outputs = new ArrayList<>();

  @BeforeEach
  public void start() throws Exception {
    conf = new Configuration();
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_KEY, 0);
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 0);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_SELECT_INPUT_STREAMS_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_NEW_EPOCH_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_GET_JOURNAL_STATE_TIMEOUT_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_PREPARE_RECOVERY_TIMEOUT_KEY, 2000);
    cluster = new MiniJournalCluster.Builder(conf)
        .baseDir(GenericTestUtils.getRandomizedTestDir().getAbsolutePath()).build();
    cluster.waitActive();
  }

  private QuorumJournalManager manager() throws IOException {
    QuorumJournalManager qjm = new QuorumJournalManager(conf,
        cluster.getQuorumJournalURI(QJMTestUtil.JID), QJMTestUtil.FAKE_NSINFO);
    managers.add(qjm);
    return qjm;
  }

  private EditLogOutputStream segment(QuorumJournalManager qjm, long first)
      throws IOException {
    EditLogOutputStream output = qjm.startLogSegment(first,
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    outputs.add(output);
    return output;
  }

  private void verify(QuorumJournalManager qjm, int last) throws IOException {
    List<EditLogInputStream> streams = new ArrayList<>();
    try {
      qjm.selectInputStreams(streams, 1, false, true);
      QJMTestUtil.verifyEdits(streams, 1, last);
    } finally {
      IOUtils.cleanupWithLogger(null, streams.toArray(new java.io.Closeable[0]));
    }
  }

  @Test
  public void testMinorityLossMajorityLossAndRecoveryOfCommittedPrefix() throws Exception {
    QuorumJournalManager first = manager();
    first.format(QJMTestUtil.FAKE_NSINFO, false);
    first.recoverUnfinalizedSegments();
    cluster.getJournalNode(0).stopAndJoin(0);
    EditLogOutputStream output = segment(first, 1);
    QJMTestUtil.writeTxns(output, 1, 1); // 2/3 acknowledgements succeed.
    cluster.getJournalNode(1).stopAndJoin(0);
    assertThrows(IOException.class, () -> QJMTestUtil.writeTxns(output, 2, 1));
    assertThrows(IOException.class,
        () -> first.selectInputStreams(new ArrayList<>(), 1, true, true));
    output.abort();
    outputs.remove(output);
    first.close();
    managers.remove(first);
    cluster.restartJournalNode(0);
    cluster.restartJournalNode(1);
    QuorumJournalManager recovered = manager();
    long last = QJMTestUtil.recoverAndReturnLastTxn(recovered);
    // Txn 1 was acknowledged and must survive. Unacknowledged txn 2 may or
    // may not be retained by recovery: a failed ACK does not prove absence.
    assertTrue(last >= 1 && last <= 2);
    long next = last + 1;
    EditLogOutputStream nextOutput = segment(recovered, next);
    QJMTestUtil.writeTxns(nextOutput, next, 1);
    nextOutput.close();
    outputs.remove(nextOutput);
    recovered.finalizeLogSegment(next, next);
    verify(recovered, (int) next);
  }

  @Test
  public void testNewEpochRejectsOldLiveWriter() throws Exception {
    QuorumJournalManager old = manager();
    old.format(QJMTestUtil.FAKE_NSINFO, false);
    old.recoverUnfinalizedSegments();
    long oldEpoch = old.getLoggerSetForTests().getEpoch();
    EditLogOutputStream oldStream = segment(old, 1);
    QJMTestUtil.writeTxns(oldStream, 1, 1);
    QuorumJournalManager current = manager();
    assertEquals(1, QJMTestUtil.recoverAndReturnLastTxn(current));
    assertTrue(current.getLoggerSetForTests().getEpoch() > oldEpoch);
    EditLogOutputStream currentStream = segment(current, 2);
    QJMTestUtil.writeTxns(currentStream, 2, 1);
    assertThrows(IOException.class, () -> QJMTestUtil.writeTxns(oldStream, 2, 1));
    currentStream.close();
    outputs.remove(currentStream);
    current.finalizeLogSegment(2, 2);
    verify(current, 2);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      for (EditLogOutputStream output : outputs) {
        try {
          output.abort();
        } catch (IOException alreadyFailed) {
          // Failed streams are deliberately abandoned; do not flush them.
        }
      }
      IOUtils.cleanupWithLogger(null, managers.toArray(new java.io.Closeable[0]));
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
    }
  }
}
