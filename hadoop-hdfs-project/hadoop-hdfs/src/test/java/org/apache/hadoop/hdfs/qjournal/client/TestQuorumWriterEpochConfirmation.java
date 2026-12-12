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
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real quorum/epoch checks without adding a journal transaction or granting a lease. */
@Timeout(60)
public class TestQuorumWriterEpochConfirmation {
  private static final String JOURNAL = QJMTestUtil.JID;
  @TempDir
  private java.nio.file.Path directory;
  private Configuration conf;
  private MiniJournalCluster cluster;
  private QuorumJournalManager writer;

  @BeforeEach
  public void start() throws Exception {
    conf = new Configuration();
    conf.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1000);
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, 0);
    cluster = new MiniJournalCluster.Builder(conf).baseDir(directory.toString()).build();
    cluster.waitActive();
    writer = manager();
    writer.format(QJMTestUtil.FAKE_NSINFO, false);
    writer.recoverUnfinalizedSegments();
  }

  private QuorumJournalManager manager() throws IOException {
    return new QuorumJournalManager(conf, cluster.getQuorumJournalURI(JOURNAL),
        QJMTestUtil.FAKE_NSINFO);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (writer != null) {
        writer.close();
      }
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
    }
    GenericTestUtils.waitForThreadTermination(".*IPC Client.*", 100, 3000);
  }

  @Test
  public void testQuietConfirmationDoesNotAppendTransactions() throws Exception {
    assertEquals(1, writer.confirmWriterEpoch());
    assertEquals(1, writer.confirmWriterEpoch());
    List<EditLogInputStream> streams = new ArrayList<>();
    writer.selectInputStreams(streams, 1, false, false);
    assertTrue(streams.isEmpty());
    QJMTestUtil.writeSegment(cluster, writer, 1, 3, true);
    assertEquals(1, writer.confirmWriterEpoch());
    writer.selectInputStreams(streams, 1, false, false);
    QJMTestUtil.verifyEdits(streams, 1, 3);
    System.out.println("QJM_AUTHORITY_PROOF quiet=true noExtraTxids=true epoch=1");
  }

  @Test
  public void testOneJournalNodeLossStillConfirmsMajority() throws Exception {
    cluster.getJournalNode(2).stopAndJoin(0);
    assertEquals(1, writer.confirmWriterEpoch());
    System.out.println("QJM_AUTHORITY_PROOF stoppedJns=1 majority=true epoch=1");
  }

  @Test
  public void testTwoJournalNodeLossCannotConfirm() throws Exception {
    cluster.getJournalNode(1).stopAndJoin(0);
    cluster.getJournalNode(2).stopAndJoin(0);
    assertThrows(IOException.class, () -> writer.confirmWriterEpoch());
    System.out.println("QJM_AUTHORITY_PROOF stoppedJns=2 confirmationDenied=true");
  }

  @Test
  public void testNewEpochFencesStillLiveOldWriter() throws Exception {
    assertEquals(1, writer.confirmWriterEpoch());
    try (QuorumJournalManager successor = manager()) {
      successor.recoverUnfinalizedSegments();
      assertEquals(2, successor.confirmWriterEpoch());
      IOException fenced = assertThrows(IOException.class, () -> writer.confirmWriterEpoch());
      assertTrue(fenced.getMessage().toLowerCase(java.util.Locale.ROOT).contains("epoch"));
      assertEquals(2, successor.confirmWriterEpoch());
    }
    System.out.println("QJM_AUTHORITY_PROOF successorEpoch=2 liveOldEpoch=1 rejected=true");
  }

  @Test
  public void testReaderCannotPretendToBeEstablishedWriter() throws Exception {
    try (QuorumJournalManager reader = manager()) {
      assertThrows(IllegalStateException.class, () -> reader.confirmWriterEpoch());
    }
    System.out.println("QJM_AUTHORITY_PROOF unestablishedWriterRejected=true");
  }
}
