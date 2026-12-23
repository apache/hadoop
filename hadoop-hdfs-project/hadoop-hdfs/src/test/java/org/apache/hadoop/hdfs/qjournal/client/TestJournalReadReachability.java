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

import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.MiniJournalCluster;
import org.apache.hadoop.hdfs.qjournal.QJMTestUtil;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.GetJournalStateResponseProto;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.thirdparty.com.google.common.util.concurrent.Futures;
import org.apache.hadoop.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.hadoop.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** New reachability semantics only; no writer-epoch regression rerun. */
@Timeout(60)
public class TestJournalReadReachability {
  @TempDir
  private java.nio.file.Path directory;

  @Test
  public void testSemanticErrorsAreNotTransportLoss() {
    assertEquals(RpcReachability.UNAVAILABLE,
        RpcReachability.fromFailure(new IOException(new ConnectException("refused"))));
    assertEquals(RpcReachability.UNKNOWN,
        RpcReachability.fromFailure(new RemoteException("java.net.ConnectException", "remote")));
    assertEquals(RpcReachability.UNKNOWN,
        RpcReachability.fromFailure(new javax.security.sasl.SaslException("denied",
            new ConnectException("nested"))));
    assertEquals(RpcReachability.UNKNOWN, RpcReachability.fromFailure(new EOFException()));
    assertEquals(RpcReachability.UNKNOWN,
        RpcReachability.fromFailure(new java.io.InterruptedIOException()));
  }

  private static RpcReachability probe(ListenableFuture<GetJournalStateResponseProto> first,
      ListenableFuture<GetJournalStateResponseProto> second,
      ListenableFuture<GetJournalStateResponseProto> third) throws Exception {
    List<AsyncLogger> loggers = Arrays.asList(mock(AsyncLogger.class),
        mock(AsyncLogger.class), mock(AsyncLogger.class));
    when(loggers.get(0).getJournalState()).thenReturn(first);
    when(loggers.get(1).getJournalState()).thenReturn(second);
    when(loggers.get(2).getJournalState()).thenReturn(third);
    try (QuorumJournalManager reader = new QuorumJournalManager(new Configuration(),
        new URI("qjournal://host/jid"), QJMTestUtil.FAKE_NSINFO) {
      @Override
      protected List<AsyncLogger> createLoggers(AsyncLogger.Factory factory) {
        return loggers;
      }
    }) {
      return reader.probeReadReachability(20);
    }
  }

  @Test
  public void testMixedQuorumAndPendingDeadline() throws Exception {
    ListenableFuture<GetJournalStateResponseProto> good = Futures.immediateFuture(
        GetJournalStateResponseProto.newBuilder().setLastPromisedEpoch(0)
            .setHttpPort(8480).build());
    ListenableFuture<GetJournalStateResponseProto> denied =
        Futures.immediateFailedFuture(new AccessControlException("not network loss"));
    ListenableFuture<GetJournalStateResponseProto> down =
        Futures.immediateFailedFuture(new ConnectException("refused"));
    assertEquals(RpcReachability.UNKNOWN, probe(good, denied, down));
    assertEquals(RpcReachability.UNAVAILABLE, probe(good, down, down));
    assertEquals(RpcReachability.AVAILABLE, probe(good, good, denied));
    SettableFuture<GetJournalStateResponseProto> pending = SettableFuture.create();
    assertEquals(RpcReachability.UNKNOWN, probe(good, down, pending));
    assertTrue(pending.isCancelled());
  }

  @Test
  public void testRealQuorumLossDoesNotAcquireWriterEpoch() throws Exception {
    Configuration conf = new Configuration();
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setInt("ipc.client.connection.maxidletime", 0);
    MiniJournalCluster cluster = new MiniJournalCluster.Builder(conf)
        .baseDir(directory.toString()).build();
    try {
      cluster.waitActive();
      URI uri = cluster.getQuorumJournalURI(QJMTestUtil.JID);
      try (QuorumJournalManager formatter =
          new QuorumJournalManager(conf, uri, QJMTestUtil.FAKE_NSINFO)) {
        formatter.format(QJMTestUtil.FAKE_NSINFO, false);
      }
      try (QuorumJournalManager reader =
          new QuorumJournalManager(conf, uri, QJMTestUtil.FAKE_NSINFO)) {
        assertEquals(RpcReachability.AVAILABLE, reader.probeReadReachability(2000));
        cluster.getJournalNode(2).stopAndJoin(0);
        assertEquals(RpcReachability.AVAILABLE, reader.probeReadReachability(2000));
        cluster.getJournalNode(1).stopAndJoin(0);
        assertEquals(RpcReachability.UNAVAILABLE, reader.probeReadReachability(2000));
        assertThrows(IllegalStateException.class, reader::confirmWriterEpoch);
      }
      cluster.restartJournalNode(1);
      cluster.restartJournalNode(2);
      cluster.waitActive();
      try (QuorumJournalManager writer =
          new QuorumJournalManager(conf, uri, QJMTestUtil.FAKE_NSINFO)) {
        writer.recoverUnfinalizedSegments();
        assertEquals(1, writer.confirmWriterEpoch());
        assertThrows(IllegalStateException.class, () -> writer.probeReadReachability(100));
      }
      System.out.println("READ_REACHABILITY actualJnRpc=true healthy3=true healthy2=true"
          + " unavailable1=true firstWriterEpoch=1 readerDidNotAcquireEpoch=true");
    } finally {
      cluster.shutdown();
    }
  }
}
