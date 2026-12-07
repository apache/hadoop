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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.NameNodeProxies;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Access;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Decision;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.FileState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Isolation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Limits;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Reason;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadProofReceiver.NodeState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadProofReceiver.Outcome;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadProofReceiver.Ticket;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;

/** New receiver state/clock hazards plus one actual proof-RPC/standby-cut path. */
@Timeout(90)
public class TestAutonomousReadProofReceiver {
  private final AtomicLong clock = new AtomicLong(1000);
  private final AutonomousReadProofReceiver receiver =
      new AutonomousReadProofReceiver("pool", 200, clock::get);
  private final Limits limits = new Limits(true, 1000);

  private AutonomousReadBoundary reply(Ticket ticket, long epoch, long txId) {
    return new AutonomousReadBoundary("pool", ticket.getReceiverId(), epoch, txId);
  }

  private NodeState node(long applied) {
    return new NodeState(HAServiceState.STANDBY, Isolation.ADMITTED,
        receiver.getHighestEpoch(), applied, FileState.CLOSED_REPLICATED,
        new Access(true, true));
  }

  private Decision decision(long applied) {
    return receiver.evaluate(limits, true, 0, 1000, node(applied));
  }

  @Test
  public void testPinnedAnchorEvictionNeverReagesAndRevokes() {
    Ticket first = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(first, reply(first, 1, 1)));
    AutonomousReadProofReceiver.Witness witness = receiver.witnessFor(1, 0, 0);
    AutonomousReadProofReceiver.Pin anchor = receiver.pin(witness);
    assertTrue(anchor != null);
    clock.set(1001);
    for (int txid = 2; txid < 140; txid++) {
      Ticket ticket = receiver.begin(0);
      assertEquals(Outcome.ACCEPTED, receiver.accept(ticket, reply(ticket, 1, txid)));
    }
    assertTrue(receiver.witnessFor(1, 0, 0) == witness);
    assertEquals(199, receiver.witnessRemainingMs(witness));
    AutonomousReadProofReceiver.Pin candidate = receiver.pinLatest();
    Ticket another = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(another, reply(another, 1, 140)));
    assertTrue(receiver.pinLatest() == null, "Only two distinct witnesses may be pinned");
    candidate.close();
    AutonomousReadProofReceiver.Pin replacement = receiver.pinLatest();
    assertTrue(replacement != null);
    clock.set(1201);
    assertFalse(receiver.isWitnessCurrent(witness), "Eviction pin must not renew original TTL");
    anchor.close();
    replacement.close();
    Ticket fresh = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(fresh, reply(fresh, 1, 141)));
    AutonomousReadProofReceiver.Pin oldEpoch = receiver.pinLatest();
    Ticket nextEpoch = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(nextEpoch, reply(nextEpoch, 2, 142)));
    assertFalse(receiver.isWitnessCurrent(oldEpoch.getWitness()));
    AutonomousReadProofReceiver.Pin live = receiver.pinLatest();
    oldEpoch.close();
    assertTrue(receiver.isWitnessCurrent(live.getWitness()));
    receiver.invalidate();
    assertFalse(receiver.isWitnessCurrent(live.getWitness()));
    live.close();
    live.close();
  }

  @Test
  public void testSlowReplyAndClockFaultCannotCreateFreshness() {
    Ticket slow = receiver.begin(0);
    clock.set(1201);
    assertEquals(Outcome.EXPIRED, receiver.accept(slow, reply(slow, 1, 7)));
    assertFalse(decision(7).isAdmitted());
    Ticket fresh = receiver.begin(0);
    clock.set(1251);
    assertEquals(Outcome.ACCEPTED, receiver.accept(fresh, reply(fresh, 1, 7)));
    assertEquals(50, decision(7).getBoundaryAgeMs());
    clock.set(1402);
    assertEquals(Reason.BOUNDARY_EXPIRED, decision(7).getReason());
    clock.set(1200);
    assertEquals(Reason.INVALID_CLOCK, decision(7).getReason());
    clock.set(Long.MIN_VALUE);
    Ticket overflowing = receiver.begin(7);
    clock.set(Long.MAX_VALUE);
    assertEquals(Outcome.INVALID_CLOCK, receiver.accept(overflowing, reply(overflowing, 1, 7)));
    assertEquals(Reason.MISSING_BOUNDARY, decision(7).getReason());
  }

  @Test
  public void testTransportFailureDoesNotRenewProofOrAdmitIsolation() throws Exception {
    Ticket first = receiver.begin(7);
    assertEquals(Outcome.ACCEPTED, receiver.accept(first, reply(first, 1, 7)));
    ClientProtocol active = mock(ClientProtocol.class);
    when(active.getAutonomousReadBoundary(anyString(),
        anyLong())).thenThrow(new IOException("control RPC timed out"));
    clock.set(1100);
    assertThrows(IOException.class, () -> receiver.refresh(active, 0));
    assertEquals(100, decision(7).getBoundaryAgeMs());
    NodeState unavailable = new NodeState(HAServiceState.STANDBY,
        Isolation.AUTHORITY_UNAVAILABLE, 1, 7, FileState.CLOSED_REPLICATED, new Access(true, true));
    assertEquals(Reason.ISOLATION_NOT_ADMITTED,
        receiver.evaluate(limits, true, 0, 1000, unavailable).getReason());
    clock.set(1201);
    assertEquals(Reason.BOUNDARY_EXPIRED, decision(7).getReason());
    assertEquals(7, receiver.getMinimumTxId());
  }

  @Test
  public void testScopeRestartAndInvalidationRejectRepliesWithoutBlockingIo() throws Exception {
    Ticket request = receiver.begin(0);
    assertEquals(Outcome.WRONG_NAMESPACE, receiver.accept(request,
        new AutonomousReadBoundary("other", request.getReceiverId(), 1, 7)));
    assertEquals(Outcome.WRONG_RECEIVER, receiver.accept(request,
        new AutonomousReadBoundary("pool", "wrong/request", 1, 7)));
    AutonomousReadProofReceiver restarted =
        new AutonomousReadProofReceiver("pool", 200, clock::get);
    assertNotEquals(receiver.getIncarnation(), restarted.getIncarnation());
    assertEquals(Outcome.FOREIGN_REQUEST, restarted.accept(request, reply(request, 1, 7)));
    receiver.invalidate();
    assertEquals(Outcome.INVALIDATED, receiver.accept(request, reply(request, 1, 7)));

    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ClientProtocol blocked = mock(ClientProtocol.class);
    when(blocked.getAutonomousReadBoundary(anyString(),
        anyLong())).thenAnswer(call -> {
          entered.countDown();
          assertTrue(release.await(5, TimeUnit.SECONDS));
          return new AutonomousReadBoundary("pool", call.getArgument(0), 1, 7);
        });
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Outcome> pending = executor.submit(() -> receiver.refresh(blocked, 0));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      executor.submit(receiver::invalidate).get(2, TimeUnit.SECONDS);
      release.countDown();
      assertEquals(Outcome.INVALIDATED, pending.get(5, TimeUnit.SECONDS));
      assertFalse(decision(7).isAdmitted());
    } finally {
      release.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testOutOfOrderNewerEpochRevokesOlderCache() {
    Ticket older = receiver.begin(0);
    Ticket newer = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(newer, reply(newer, 2, 11)));
    assertEquals(Outcome.OLD_EPOCH, receiver.accept(older, reply(older, 1, 10)));
    assertTrue(decision(11).isAdmitted());
    assertEquals(Outcome.OUT_OF_ORDER, receiver.accept(older, reply(older, 2, 12)));
    assertEquals(12, receiver.getMinimumTxId());
    assertEquals(Reason.BELOW_CLIENT_MINIMUM, decision(11).getReason());
    assertEquals(Outcome.OUT_OF_ORDER, receiver.accept(older, reply(older, 3, 12)));
    assertEquals(3, receiver.getHighestEpoch());
    assertEquals(Reason.MISSING_BOUNDARY, decision(12).getReason());
    Ticket current = receiver.begin(0);
    assertEquals(Outcome.ACCEPTED, receiver.accept(current, reply(current, 3, 12)));
    NodeState changedEpoch = new NodeState(HAServiceState.STANDBY, Isolation.ADMITTED,
        4, 12, FileState.CLOSED_REPLICATED, new Access(true, true));
    assertEquals(Reason.DIFFERENT_EPOCH,
        receiver.evaluate(limits, true, 0, 1000, changedEpoch).getReason());
  }

  @Test
  public void testMinimumCannotFallAcrossRequestsOrInvalidation() {
    Ticket first = receiver.begin(5);
    assertEquals(Outcome.ACCEPTED, receiver.accept(first, reply(first, 1, 7)));
    Ticket stricter = receiver.begin(9);
    assertEquals(Outcome.BELOW_MINIMUM, receiver.accept(stricter, reply(stricter, 1, 8)));
    assertEquals(Reason.BELOW_CLIENT_MINIMUM, decision(7).getReason());
    Ticket lower = receiver.begin(0);
    assertEquals(9, lower.getMinimumTxId());
    assertEquals(Outcome.ACCEPTED, receiver.accept(lower, reply(lower, 1, 9)));
    receiver.invalidate();
    assertEquals(9, receiver.begin(0).getMinimumTxId());
    assertEquals(1, receiver.getHighestEpoch());
    assertFalse(decision(9).isAdmitted());
  }

  @Test
  public void testRealRpcFeedsCoherentStandbyCutWithoutOpeningStrictReads() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(3);
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      cluster.getNamesystem(1).getEditLogTailer().stop();
      cluster.getNamesystem(2).getEditLogTailer().stop();
      try (DistributedFileSystem dfs = HATestUtil.configureFailoverFs(cluster, conf)) {
        Path empty = new Path("/proof-empty-file");
        // Create and immediately close the empty file;no data blocks are allocated.
        dfs.create(empty, true, 4096, (short) 1, 4096).close();
        AutonomousReadProofReceiver live = new AutonomousReadProofReceiver(
            cluster.getNamesystem(2).getBlockPoolId(), 10000);
        assertEquals(Outcome.ACCEPTED, live.refresh(dfs.getClient().getNamenode(), 0));
        long required = live.getMinimumTxId();
        GenericTestUtils.waitFor(() -> {
          try {
            cluster.getNamesystem(2).getEditLogTailer().doTailEdits();
            return cluster.getNamesystem(2).getFSImage()
                .getLastAppliedOrWrittenTxId() >= required;
          } catch (Exception failure) {
            throw new RuntimeException(failure);
          }
        }, 20, 5000);
        FSNamesystem standby = cluster.getNamesystem(2);
        standby.readLock(RwLockMode.GLOBAL);
        try {
          assertEquals("standby", standby.getHAState());
          INodeFile inode = standby.getFSDirectory().getINode(empty.toString()).asFile();
          assertFalse(inode.isUnderConstruction());
          assertFalse(inode.isStriped());
          long applied = standby.getFSImage().getLastAppliedOrWrittenTxId();
          assertEquals(required, applied);
          NodeState notAdmitted = new NodeState(HAServiceState.STANDBY,
              Isolation.AUTHORITY_UNAVAILABLE, live.getHighestEpoch(), applied,
              FileState.CLOSED_REPLICATED, new Access(true, true));
          Limits liveLimits = new Limits(true, 10000);
          assertEquals(Reason.ISOLATION_NOT_ADMITTED,
              live.evaluate(liveLimits, true, 0, 10000, notAdmitted).getReason());
          NodeState admitted = new NodeState(HAServiceState.STANDBY, Isolation.ADMITTED,
              live.getHighestEpoch(), applied, FileState.CLOSED_REPLICATED, new Access(true, true));
          Decision result = live.evaluate(liveLimits, true, 0, 10000, admitted);
          assertTrue(result.isAdmitted());
          assertEquals(required, result.getConfirmedTxId());
          assertTrue(result.getBoundaryAgeMs() >= 0);
        } finally {
          standby.readUnlock(RwLockMode.GLOBAL, "testProofReceiver");
        }
        ClientProtocol strict = NameNodeProxies.createNonHAProxy(conf,
            cluster.getNameNode(2).getNameNodeAddress(), ClientProtocol.class,
            UserGroupInformation.getCurrentUser(), false).getProxy();
        try {
          IOException failure = assertThrows(IOException.class,
              () -> strict.getFileInfo(empty.toString()));
          IOException cause = failure instanceof RemoteException
              ? ((RemoteException) failure).unwrapRemoteException(StandbyException.class) : failure;
          assertTrue(cause instanceof StandbyException, cause.toString());
        } finally {
          RPC.stopProxy(strict);
        }
        System.out.println("PROOF_RECEIVER_RPC realRpc=true realStandbyCut=true"
            + " closedEmptyFile=true securityAndIsolationInputsSynthetic=true"
            + " strictReadStillRejected=true noDataReadEndpoint=true");
      }
    } finally {
      qjm.shutdown();
    }
  }
}
