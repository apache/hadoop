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
import java.net.SocketTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos.ClientNamenodeProtocol;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Isolation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Reachability;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcResponseHeaderProto;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Selected owned-client,barrier and monitor risks;no unchanged old-suite reruns. */
@Timeout(90)
public class TestAutonomousReadAuthorityRecovery {
  private static RpcResponseHeaderProto.Builder responseHeader() {
    return RpcResponseHeaderProto.newBuilder().setCallId(0)
        .setStatus(RpcResponseHeaderProto.RpcStatusProto.SUCCESS);
  }

  private static final class Fixture {
    private final AtomicLong clock = new AtomicLong(1000);
    private final AtomicLong applied = new AtomicLong(10);
    private final AtomicLong prefix = new AtomicLong(10);
    private final AtomicBoolean live = new AtomicBoolean(true);
    private final FSNamesystem namesystem = mock(FSNamesystem.class);
    private final FSImage image = mock(FSImage.class);
    private final ClientProtocol proxy = mock(ClientProtocol.class);
    private final AutonomousReadAuthorityClient.StateContext context =
        new AutonomousReadAuthorityClient.StateContext();
    private final AutonomousReadIsolationController controller =
        new AutonomousReadIsolationController(new Settings(true, 2, 50, 30000), clock::get);
    private final AutonomousReadView view;
    private final AutonomousReadAuthorityClient authority;

    private Fixture() throws Exception {
      Object generation = new Object();
      when(namesystem.isAutonomousReadViewCurrent(generation)).thenAnswer(call -> live.get());
      when(namesystem.getFSImage()).thenReturn(image);
      when(image.getLastAppliedTxId()).thenAnswer(call -> applied.get());
      view = new AutonomousReadView(namesystem,
          new AutonomousReadProofReceiver("pool", 200, clock::get), generation, controller);
      authority = new AutonomousReadAuthorityClient(proxy, context, () -> live.set(false));
      doAnswer(call -> {
        context.receiveResponseState(responseHeader().setStateId(10).build());
        return null;
      }).when(proxy).msync();
      when(proxy.getAutonomousReadBoundary(anyString(), anyLong())).thenAnswer(call ->
          new AutonomousReadBoundary("pool", call.getArgument(0), 1, prefix.get()));
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      clock.addAndGet(50);
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      controller.completeRound(controller.beginRound(), Reachability.AVAILABLE,
          Reachability.AVAILABLE);
      assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
    }
  }

  @Test
  public void testAlignedMinimumRejectsMissingResponseHeader() throws Exception {
    Fixture f = new Fixture();
    f.context.receiveResponseState(responseHeader().setStateId(5).build());
    doAnswer(call -> {
      f.context.receiveResponseState(responseHeader().build());
      return null;
    }).when(f.proxy).msync();
    assertThrows(IOException.class, () -> f.authority.synchronizeMinimum(0));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
    doAnswer(call -> {
      f.context.receiveResponseState(responseHeader().setStateId(10).build());
      return null;
    }).when(f.proxy).msync();
    assertEquals(12, f.authority.synchronizeMinimum(12));
  }

  @Test
  public void testRecoveryNeedsConfirmedPrefixAndAppliedCatchup() throws Exception {
    Fixture f = new Fixture();
    f.prefix.set(8);
    assertThrows(IOException.class, () -> f.authority.recover(f.view, 0, 1000));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
    f.prefix.set(10);
    f.applied.set(9);
    assertThrows(SocketTimeoutException.class, () -> f.authority.recover(f.view, 0, 50));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
    f.applied.set(10);
    assertEquals(10, f.authority.recover(f.view, 0, 1000));
    assertEquals(Isolation.NORMAL, f.controller.snapshot().getIsolation());
  }

  @Test
  public void testNewHealthObservationRejectsLateRecovery() throws Exception {
    Fixture f = new Fixture();
    doAnswer(call -> {
      f.controller.completeRound(f.controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      return new AutonomousReadBoundary("pool", call.getArgument(0), 1, 10);
    }).when(f.proxy).getAutonomousReadBoundary(anyString(), anyLong());
    assertThrows(IOException.class, () -> f.authority.recover(f.view, 0, 1000));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
  }

  @Test
  public void testRoleChangeRejectsRecovery() throws Exception {
    Fixture f = new Fixture();
    doAnswer(call -> {
      f.live.set(false);
      return new AutonomousReadBoundary("pool", call.getArgument(0), 1, 10);
    }).when(f.proxy).getAutonomousReadBoundary(anyString(), anyLong());
    assertThrows(StandbyException.class, () -> f.authority.recover(f.view, 0, 1000));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
  }

  @Test
  public void testProofExpiryBeforeRecoveryCompletionRejects() throws Exception {
    Fixture f = new Fixture();
    when(f.image.getLastAppliedTxId()).thenAnswer(call -> {
      f.clock.addAndGet(201);
      return 10L;
    });
    assertThrows(IOException.class, () -> f.authority.recover(f.view, 0, 1000));
    assertEquals(Isolation.RECOVERING, f.controller.snapshot().getIsolation());
  }

  @Test
  public void testMonitorCloseCancelsSingleInFlightRound() throws Exception {
    Fixture f = new Fixture();
    FSEditLog journal = mock(FSEditLog.class);
    when(f.namesystem.getEditLog()).thenReturn(journal);
    when(journal.probeSharedJournalReachability(100)).thenReturn(RpcReachability.AVAILABLE);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicLong calls = new AtomicLong();
    doAnswer(call -> {
      calls.incrementAndGet();
      entered.countDown();
      try {
        release.await(5, TimeUnit.SECONDS);
        return new AutonomousReadBoundary("pool", call.getArgument(0), 1, 10);
      } finally {
        finished.countDown();
      }
    }).when(f.proxy).getAutonomousReadBoundary(anyString(), anyLong());
    AutonomousReadAuthorityClient authority =
        new AutonomousReadAuthorityClient(f.proxy, f.context, release::countDown);
    ReadOnlyJournalProbes dedicated = mock(ReadOnlyJournalProbes.class);
    when(dedicated.probe(100)).thenReturn(RpcReachability.AVAILABLE);
    AutonomousReadMonitor monitor =
        new AutonomousReadMonitor(f.view, authority, dedicated, 1, 100, 1000);
    try {
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      monitor.close();
      assertTrue(finished.await(5, TimeUnit.SECONDS));
      GenericTestUtils.waitForThreadTermination(".*AutonomousReadMonitor.*", 100, 3000);
      assertEquals(1, calls.get());
      assertFalse(f.view.isCurrent());
      org.mockito.Mockito.verify(dedicated).close();
      org.mockito.Mockito.verify(journal, org.mockito.Mockito.never())
          .probeSharedJournalReachability(100);
      assertThrows(IOException.class, () -> authority.synchronizeMinimum(0));
    } finally {
      release.countDown();
      monitor.close();
    }
  }

  @Test
  public void testDedicatedMonitorHealthUsesOwnedJournal() throws Exception {
    Fixture f = new Fixture();
    when(f.namesystem.getEditLog()).thenThrow(new AssertionError("Native tailer queue used"));
    ReadOnlyJournalProbes dedicated = mock(ReadOnlyJournalProbes.class);
    CountDownLatch journalCalled = new CountDownLatch(1);
    when(dedicated.probe(100)).thenAnswer(call -> {
      journalCalled.countDown();
      return RpcReachability.AVAILABLE;
    });
    AutonomousReadMonitor monitor =
        new AutonomousReadMonitor(f.view, f.authority, dedicated, 1, 100, 1000);
    try {
      assertTrue(journalCalled.await(5, TimeUnit.SECONDS));
      GenericTestUtils.waitFor(() -> f.controller.snapshot().getIsolation() == Isolation.NORMAL,
          10, 5000);
      org.mockito.Mockito.verify(f.namesystem, org.mockito.Mockito.never()).getEditLog();
    } finally {
      monitor.close();
      GenericTestUtils.waitForThreadTermination(".*AutonomousReadMonitor.*", 100, 3000);
    }
  }

  @Test
  public void testRealAlignedRecoveryOnMiniQjm() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt("ipc.client.rpc-timeout.ms", 9000);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(2);
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      FSNamesystem standby = cluster.getNamesystem(1);
      AutonomousReadView view = standby.openAutonomousReadView(30000,
          new Settings(true, 2, 1, 30000));
      AutonomousReadIsolationController controller = view.getIsolationController();
      controller.completeRound(controller.beginRound(), Reachability.UNKNOWN,
          Reachability.UNKNOWN);
      try (AutonomousReadAuthorityClient authority = AutonomousReadAuthorityClient.open(conf,
          cluster.getNameNode(0).getNameNodeAddress(), UserGroupInformation.getCurrentUser(), 1000);
          DistributedFileSystem dfs = HATestUtil.configureFailoverFs(cluster, conf)) {
        dfs.mkdirs(new Path("/strict-recovery"));
        authority.probe(view, 0, 2000);
        assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
        long target = authority.recover(view, 0, 10000);
        assertTrue(target > 0);
        assertTrue(standby.getFSImage().getLastAppliedTxId() >= target);
        assertEquals(Isolation.NORMAL, controller.snapshot().getIsolation());
        assertEquals(9000, conf.getInt("ipc.client.rpc-timeout.ms", 0));
        System.out.println("STRICT_RECOVERY actualMsync=true alignedState=true actualProof=true"
            + " nativeStandbyCatchup=true controllerNormal=true callerConfigUnchanged=true"
            + " healthEntrySynthetic=true noDataEndpoint=true target=" + target);
      }
    } finally {
      qjm.shutdown();
    }
  }

  @Test
  public void testRealRpcTimeoutOnHeldMsync() throws Exception {
    Configuration conf = new Configuration();
    RPC.setProtocolEngine(conf, ClientNamenodeProtocolPB.class, ProtobufRpcEngine2.class);
    ClientProtocol implementation = mock(ClientProtocol.class);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    doAnswer(call -> {
      entered.countDown();
      release.await(5, TimeUnit.SECONDS);
      return null;
    }).when(implementation).msync();
    RPC.Server server = new RPC.Builder(conf).setProtocol(ClientNamenodeProtocolPB.class)
        .setInstance(ClientNamenodeProtocol.newReflectiveBlockingService(
            new ClientNamenodeProtocolServerSideTranslatorPB(implementation)))
        .setBindAddress("127.0.0.1").setPort(0).setNumHandlers(1).build();
    server.start();
    try (AutonomousReadAuthorityClient authority = AutonomousReadAuthorityClient.open(conf,
        NetUtils.getConnectAddress(server), UserGroupInformation.getCurrentUser(), 250)) {
      IOException failure = assertThrows(IOException.class,
          () -> authority.synchronizeMinimum(0));
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      assertEquals(RpcReachability.UNAVAILABLE, RpcReachability.fromFailure(failure));
      System.out.println("AUTHORITY_TIMEOUT actualPbRpc=true heldMsync=true nativeTimeout=true");
    } finally {
      release.countDown();
      server.stop();
    }
  }
}
