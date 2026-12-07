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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Access;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Decision;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.FileState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Reachability;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Limits;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadView.MetadataOperation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadView.Policy;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Two new integration risks, without repeating unchanged receiver policy tests. */
@Timeout(90)
public class TestAutonomousReadView {
  private static MiniQJMHACluster build(Configuration conf) throws IOException {
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(2);
    builder.getDfsBuilder().numDataNodes(0);
    return builder.build();
  }

  private static void catchUp(FSNamesystem standby, long txId) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        standby.getEditLogTailer().doTailEdits();
        return standby.getFSImage().getLastAppliedTxId() >= txId;
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 20, 5000);
  }

  private static Settings settings() {
    return new Settings(true, 2, 1, 30000);
  }

  private static Policy policy(long epoch) {
    return new Policy(new Limits(true, 30000), true, 0, 30000, epoch);
  }

  private static void admitSyntheticIsolation(AutonomousReadView view) throws Exception {
    AutonomousReadIsolationController controller = view.getIsolationController();
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    long start = org.apache.hadoop.util.Time.monotonicNow();
    GenericTestUtils.waitFor(() -> org.apache.hadoop.util.Time.monotonicNow() > start, 1, 5000);
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
  }

  @Test
  public void testExpiryDuringMaterializationDiscardsResultAndUnlocks() throws Exception {
    AtomicLong clock = new AtomicLong(1000);
    AutonomousReadProofReceiver receiver = new AutonomousReadProofReceiver("pool", 200, clock::get);
    AutonomousReadProofReceiver.Ticket ticket = receiver.begin(0);
    receiver.accept(ticket, new AutonomousReadBoundary("pool", ticket.getReceiverId(), 1, 7));
    FSNamesystem namesystem = mock(FSNamesystem.class);
    FSImage image = mock(FSImage.class);
    Object generation = new Object();
    when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
    when(namesystem.getState()).thenReturn(HAServiceState.STANDBY);
    when(namesystem.getFSImage()).thenReturn(image);
    when(image.getLastAppliedTxId()).thenReturn(7L);
    AutonomousReadIsolationController controller =
        new AutonomousReadIsolationController(settings(), clock::get);
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    clock.incrementAndGet();
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    AutonomousReadView view = new AutonomousReadView(namesystem, receiver, generation, controller);
    IOException failure = assertThrows(IOException.class,
        () -> view.read(policy(1), new MetadataOperation<Long>() {
          @Override
          public FileState fileState() {
            return FileState.CLOSED_REPLICATED;
          }

          @Override
          public Access access() {
            return new Access(true, true);
          }

          @Override
          public Long materialize(Decision decision) {
            clock.set(1201);
            return 7L;
          }
        }));
    assertTrue(failure.getMessage().contains("BOUNDARY_EXPIRED"));
    org.mockito.Mockito.verify(namesystem).readUnlock(RwLockMode.GLOBAL, "autonomousReadView");
  }

  @Test
  public void testRejoinDuringMaterializationDiscardsResult() throws Exception {
    AtomicLong clock = new AtomicLong(1000);
    AutonomousReadProofReceiver receiver = new AutonomousReadProofReceiver("pool", 200, clock::get);
    AutonomousReadProofReceiver.Ticket ticket = receiver.begin(0);
    receiver.accept(ticket, new AutonomousReadBoundary("pool", ticket.getReceiverId(), 1, 7));
    FSNamesystem namesystem = mock(FSNamesystem.class);
    FSImage image = mock(FSImage.class);
    Object generation = new Object();
    when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
    when(namesystem.getState()).thenReturn(HAServiceState.STANDBY);
    when(namesystem.getFSImage()).thenReturn(image);
    when(image.getLastAppliedTxId()).thenReturn(7L);
    AutonomousReadIsolationController controller =
        new AutonomousReadIsolationController(settings(), clock::get);
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    clock.incrementAndGet();
    controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    AutonomousReadView view = new AutonomousReadView(namesystem, receiver, generation, controller);
    IOException failure = assertThrows(IOException.class,
        () -> view.read(policy(1), new MetadataOperation<Long>() {
          @Override
          public FileState fileState() {
            return FileState.CLOSED_REPLICATED;
          }

          @Override
          public Access access() {
            return new Access(true, true);
          }

          @Override
          public Long materialize(Decision decision) {
            controller.completeRound(controller.beginRound(), Reachability.AVAILABLE,
                Reachability.AVAILABLE);
            return 7L;
          }
        }));
    assertTrue(failure.getMessage().contains("isolation admission revoked"));
    org.mockito.Mockito.verify(namesystem).readUnlock(RwLockMode.GLOBAL, "autonomousReadView");
  }

  @Test
  public void testDisabledFactoryRejects() throws Exception {
    MiniQJMHACluster qjm = build(new Configuration());
    try {
      assertThrows(IOException.class,
          () -> qjm.getDfsCluster().getNamesystem(1).openAutonomousReadView(1000, settings()));
    } finally {
      qjm.shutdown();
    }
  }

  @Test
  public void testRealLockedViewAndRoleCycle() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    MiniQJMHACluster qjm = build(conf);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch releaseReply = new CountDownLatch(1);
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      FSNamesystem standby = cluster.getNamesystem(1);
      standby.getEditLogTailer().stop();
      assertThrows(StandbyException.class,
          () -> cluster.getNamesystem(0).openAutonomousReadView(30000, settings()));
      try (DistributedFileSystem dfs = HATestUtil.configureFailoverFs(cluster, conf)) {
        String path = "/view-empty";
        dfs.create(new Path(path), true, 4096, (short) 1, 4096).close();
        ClientProtocol active = dfs.getClient().getNamenode();
        AutonomousReadView view = standby.openAutonomousReadView(30000, settings());
        assertEquals(AutonomousReadProofReceiver.Outcome.ACCEPTED, view.refresh(active, 0));
        long txId = cluster.getNamesystem(0).getEditLog().getSyncTxId();
        catchUp(standby, txId);
        long epoch = cluster.getNamesystem(0).getAutonomousReadBoundary("test-epoch", 0)
            .getWriterEpoch();
        CountDownLatch writerAttempted = new CountDownLatch(1);
        CountDownLatch writerAcquired = new CountDownLatch(1);
        MetadataOperation<Long> op = new MetadataOperation<Long>() {
          @Override
          public FileState fileState() throws IOException {
            assertTrue(standby.hasReadLock(RwLockMode.GLOBAL));
            INodeFile inode = standby.getFSDirectory().getINode(path).asFile();
            assertFalse(inode.isUnderConstruction());
            assertFalse(inode.isStriped());
            return FileState.CLOSED_REPLICATED;
          }

          @Override
          public Access access() {
            assertTrue(standby.hasReadLock(RwLockMode.GLOBAL));
            // Synthetic eligibility only: no offline security controller exists.
            return new Access(true, true);
          }

          @Override
          public Long materialize(Decision decision) throws IOException {
            assertTrue(standby.hasReadLock(RwLockMode.GLOBAL));
            assertEquals(decision.getConfirmedTxId(), decision.getAppliedTxId());
            if (writerAttempted.getCount() == 0) {
              return decision.getAppliedTxId();
            }
            executor.submit(() -> {
              writerAttempted.countDown();
              standby.writeLock(RwLockMode.GLOBAL);
              try {
                writerAcquired.countDown();
              } finally {
                standby.writeUnlock(RwLockMode.GLOBAL, "testViewWriter");
              }
            });
            try {
              assertTrue(writerAttempted.await(5, TimeUnit.SECONDS));
              assertEquals(1, writerAcquired.getCount());
            } catch (InterruptedException failure) {
              Thread.currentThread().interrupt();
              throw new IOException(failure);
            }
            return decision.getAppliedTxId();
          }
        };
        assertTrue(assertThrows(IOException.class,
            () -> view.read(policy(epoch), op))
            .getMessage().contains("ISOLATION_NOT_ADMITTED"));
        admitSyntheticIsolation(view);
        assertEquals(txId, view.read(policy(epoch), op).longValue());
        assertTrue(writerAcquired.await(5, TimeUnit.SECONDS));
        dfs.mkdirs(new Path("/advance-view"));
        catchUp(standby, cluster.getNamesystem(0).getEditLog().getSyncTxId());
        assertTrue(assertThrows(IOException.class,
            () -> view.read(policy(epoch), op))
            .getMessage().contains("UNCONFIRMED_APPLIED_STATE"));
        assertEquals(AutonomousReadProofReceiver.Outcome.ACCEPTED, view.refresh(active, 0));
        assertEquals(standby.getFSImage().getLastAppliedTxId(),
            view.read(policy(epoch), op).longValue());

        CountDownLatch requested = new CountDownLatch(1);
        ClientProtocol delayed = mock(ClientProtocol.class);
        when(delayed.getAutonomousReadBoundary(anyString(), anyLong())).thenAnswer(call -> {
          requested.countDown();
          assertTrue(releaseReply.await(20, TimeUnit.SECONDS));
          return new AutonomousReadBoundary(standby.getBlockPoolId(), call.getArgument(0),
              epoch, txId);
        });
        Future<?> pending = executor.submit(() -> view.refresh(delayed, 0));
        assertTrue(requested.await(5, TimeUnit.SECONDS));
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        cluster.transitionToStandby(1);
        cluster.transitionToActive(0);
        assertEquals("standby", standby.getHAState());
        releaseReply.countDown();
        ExecutionException late = assertThrows(ExecutionException.class,
            () -> pending.get(10, TimeUnit.SECONDS));
        assertTrue(late.getCause() instanceof StandbyException, late.toString());
        assertThrows(StandbyException.class,
            () -> view.read(policy(epoch), op));
        AutonomousReadView replacement = standby.openAutonomousReadView(30000, settings());
        assertEquals(AutonomousReadProofReceiver.Outcome.ACCEPTED, replacement.refresh(active, 0));
        standby.getEditLogTailer().stop();
        standby.writeLock(RwLockMode.GLOBAL);
        try {
          standby.clear();
        } finally {
          standby.writeUnlock(RwLockMode.GLOBAL, "testClearView");
        }
        assertThrows(StandbyException.class,
            () -> replacement.read(policy(epoch), op));
        System.out.println("STANDBY_VIEW realRpc=true exactLockedCut=true writerExcluded=true"
            + " advancedCutRejected=true roleABARejected=true lateReplyRejected=true"
            + " imageClearRejected=true controllerDrivenAdmission=true"
            + " healthInputsSynthetic=true eligibilitySynthetic=true noDataEndpoint=true");
      }
    } finally {
      releaseReply.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      qjm.shutdown();
    }
  }
}
