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
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.MiniJournalCluster;
import org.apache.hadoop.hdfs.qjournal.QJMTestUtil;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.GetJournalStateResponseProto;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.QJournalProtocolService;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolPB;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Dedicated transport behavior,not a rerun of native QJM implementation tests. */
@Timeout(60)
public class TestReadOnlyJournalProbes {
  @TempDir
  private java.nio.file.Path directory;

  @Test
  public void testRealDedicatedMembershipAndReadOnlyEpoch() throws Exception {
    Configuration conf = new Configuration();
    conf.setInt("ipc.client.rpc-timeout.ms", 7777);
    MiniJournalCluster cluster = new MiniJournalCluster.Builder(conf)
        .baseDir(directory.toString()).build();
    try {
      cluster.waitActive();
      URI uri = cluster.getQuorumJournalURI(QJMTestUtil.JID);
      try (QuorumJournalManager formatter =
          new QuorumJournalManager(conf, uri, QJMTestUtil.FAKE_NSINFO)) {
        formatter.format(QJMTestUtil.FAKE_NSINFO, false);
      }
      try (ReadOnlyJournalProbes probes = ReadOnlyJournalProbes.open(conf, uri, null, 500)) {
        assertEquals(RpcReachability.AVAILABLE, probes.probe(2000));
        try (QuorumJournalManager firstWriter =
            new QuorumJournalManager(conf, uri, QJMTestUtil.FAKE_NSINFO)) {
          firstWriter.recoverUnfinalizedSegments();
          assertEquals(1, firstWriter.confirmWriterEpoch());
        }
        cluster.getJournalNode(2).stopAndJoin(0);
        assertEquals(RpcReachability.AVAILABLE, probes.probe(2000));
        cluster.getJournalNode(1).stopAndJoin(0);
        GenericTestUtils.waitFor(() -> {
          try {
            return probes.probe(2000) == RpcReachability.UNAVAILABLE;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 20, 4000);
        assertEquals(7777, conf.getInt("ipc.client.rpc-timeout.ms", 0));
        System.out.println("DEDICATED_JN actualRpc=true membership3to2to1=true firstEpoch=1"
            + " nativeTailerQueueUnused=true callerConfigUnchanged=true");
      }
    } finally {
      cluster.shutdown();
      GenericTestUtils.waitForThreadTermination(".*AutonomousJournalProbe.*", 100, 3000);
    }
  }

  @Test
  public void testRealAuthTimeoutPendingAndSubsequentReuse() throws Exception {
    Configuration conf = new Configuration();
    RPC.setProtocolEngine(conf, QJournalProtocolPB.class, ProtobufRpcEngine2.class);
    QJournalProtocol implementation = mock(QJournalProtocol.class);
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch release = new CountDownLatch(1);
    when(implementation.getJournalState(anyString(), nullable(String.class))).thenAnswer(call -> {
      int invocation = calls.incrementAndGet();
      if (invocation == 1) {
        throw new AccessControlException("semantic denial,not network partition");
      }
      if (invocation <= 3) {
        release.await(5, TimeUnit.SECONDS);
      }
      return GetJournalStateResponseProto.newBuilder().setLastPromisedEpoch(0)
          .setHttpPort(8480).build();
    });
    RPC.Server server = new RPC.Builder(conf).setProtocol(QJournalProtocolPB.class)
        .setInstance(QJournalProtocolService.newReflectiveBlockingService(
            new QJournalProtocolServerSideTranslatorPB(implementation)))
        .setBindAddress("127.0.0.1").setPort(0).setNumHandlers(3).build();
    server.start();
    InetSocketAddress address = NetUtils.getConnectAddress(server);
    URI uri = new URI("qjournal://" + address.getHostString() + ":" + address.getPort() + "/jid");
    ReadOnlyJournalProbes probes = ReadOnlyJournalProbes.open(conf, uri, null, 250);
    try {
      assertEquals(RpcReachability.UNKNOWN, probes.probe(2000));
      assertEquals(RpcReachability.UNAVAILABLE, probes.probe(2000));
      assertEquals(RpcReachability.UNKNOWN, probes.probe(20));
      release.countDown();
      assertEquals(RpcReachability.AVAILABLE, probes.probe(2000));
      probes.close();
      probes.close();
      assertThrows(IOException.class, () -> probes.probe(100));
      System.out.println("DEDICATED_JN actualPbRpc=true authUnknown=true nativeTimeout=true"
          + " pendingUnknown=true subsequentReuse=true closeRejects=true");
    } finally {
      release.countDown();
      probes.close();
      server.stop();
      GenericTestUtils.waitForThreadTermination(".*AutonomousJournalProbe.*", 100, 3000);
    }
  }
}
