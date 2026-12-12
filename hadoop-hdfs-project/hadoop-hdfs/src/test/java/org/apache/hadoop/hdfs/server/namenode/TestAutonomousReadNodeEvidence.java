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
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Access;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Decision;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.FileState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Limits;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Reachability;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadProofReceiver.Outcome;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadProofReceiver.Witness;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** New evidence handoff gates only;synthetic file/security inputs are not data qualification. */
public class TestAutonomousReadNodeEvidence {
  private static final class Fixture {
    private final AtomicLong clock = new AtomicLong(1000);
    private final AtomicLong applied = new AtomicLong(3);
    private final AutonomousReadProofReceiver receiver =
        new AutonomousReadProofReceiver("pool", 200, clock::get);
    private final AutonomousReadIsolationController controller =
        new AutonomousReadIsolationController(new Settings(true, 2, 50, 5000), clock::get);
    private final AutonomousReadView view;

    private Fixture() throws Exception {
      FSNamesystem namesystem = mock(FSNamesystem.class);
      FSImage image = mock(FSImage.class);
      Object generation = new Object();
      when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
      when(namesystem.getState()).thenReturn(HAServiceState.STANDBY);
      when(namesystem.getFSImage()).thenReturn(image);
      when(image.getLastAppliedTxId()).thenAnswer(call -> applied.get());
      view = new AutonomousReadView(namesystem, receiver, generation, controller);
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      clock.addAndGet(50);
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      assertEquals(Outcome.ACCEPTED, prove(3, 1));
    }

    private Outcome prove(long cut, long epoch) {
      AutonomousReadProofReceiver.Ticket ticket = receiver.begin(0);
      return receiver.accept(ticket,
          new AutonomousReadBoundary("pool", ticket.getReceiverId(), epoch, cut));
    }
  }

  private static AutonomousReadView.MetadataOperation<Decision> eligible(Runnable during) {
    return new AutonomousReadView.MetadataOperation<Decision>() {
      @Override
      public FileState fileState() {
        return FileState.CLOSED_REPLICATED;
      }

      @Override
      public Access access() {
        // No production authorization or local block lookup is claimed by this fixture.
        return new Access(true, true);
      }

      @Override
      public Decision materialize(Decision decision) {
        if (during != null) {
          during.run();
        }
        return decision;
      }
    };
  }

  private static Decision read(AutonomousReadNodeEvidence evidence, long minimum)
      throws IOException {
    return evidence.read(new Limits(true, 1000), true, minimum, 1000, eligible(null));
  }

  @Test
  public void testIndependentMinimaAndCurrentExactCutOnly() throws Exception {
    Fixture f = new Fixture();
    assertEquals(Outcome.ACCEPTED, f.prove(5, 1));
    assertEquals(5, f.receiver.getMinimumTxId());
    AutonomousReadNodeEvidence lower = f.view.exportNodeEvidence(0, 0);
    assertEquals(3, read(lower, 0).getAppliedTxId());
    assertThrows(IOException.class, () -> f.view.exportNodeEvidence(4, 0));
    assertThrows(IOException.class, () -> f.view.exportNodeEvidence(99999, 0));
    assertEquals(5, f.receiver.getMinimumTxId());
    assertEquals(3, read(lower, 0).getConfirmedTxId());
    f.applied.set(5);
    assertThrows(IOException.class, () -> read(lower, 0));
    AutonomousReadNodeEvidence higher = f.view.exportNodeEvidence(4, 0);
    assertEquals(5, read(higher, 4).getAppliedTxId());
    assertEquals(5, f.receiver.getMinimumTxId());
  }

  @Test
  public void testLateAndRepeatedExportNeverReagesProof() throws Exception {
    Fixture f = new Fixture();
    f.clock.addAndGet(150);
    AutonomousReadNodeEvidence first = f.view.exportNodeEvidence(0, 0);
    AutonomousReadNodeEvidence second = f.view.exportNodeEvidence(0, 0);
    assertEquals(50, first.getRemainingMs());
    assertEquals(10, first.getRemainingMs(160));
    assertEquals(-10, first.getRemainingMs(140));
    assertEquals(-1, first.getRemainingMs(0));
    assertEquals(150, read(first, 0).getBoundaryAgeMs());
    assertEquals(150, read(second, 0).getBoundaryAgeMs());
    f.clock.addAndGet(51);
    assertEquals(-1, first.getRemainingMs());
    assertThrows(IOException.class, () -> read(first, 0));
    assertThrows(IOException.class, () -> read(second, 0));
    assertThrows(IOException.class, () -> f.view.exportNodeEvidence(0, 0));
  }

  @Test
  public void testNewerEpochAndInvalidationCannotResurrectWitness() throws Exception {
    Fixture f = new Fixture();
    AutonomousReadNodeEvidence old = f.view.exportNodeEvidence(0, 0);
    assertEquals(Outcome.BELOW_MINIMUM, f.prove(2, 2));
    assertEquals(-1, old.getRemainingMs());
    assertThrows(IOException.class, () -> read(old, 0));
    assertEquals(Outcome.ACCEPTED, f.prove(3, 2));
    AutonomousReadNodeEvidence current = f.view.exportNodeEvidence(3, 2);
    assertEquals(2, current.getEpoch());
    f.receiver.invalidate();
    assertEquals(Outcome.ACCEPTED, f.prove(3, 2));
    assertEquals(-1, current.getRemainingMs());
    assertThrows(IOException.class, () -> read(current, 0));
    assertEquals(3, read(f.view.exportNodeEvidence(3, 2), 3).getAppliedTxId());
  }

  @Test
  public void testRejoinDuringEvidenceMaterializationDiscardsResult() throws Exception {
    Fixture f = new Fixture();
    AutonomousReadNodeEvidence evidence = f.view.exportNodeEvidence(0, 0);
    assertThrows(IOException.class, () -> evidence.read(new Limits(true, 1000), true, 0, 1000,
        eligible(() -> f.controller.completeRound(f.controller.beginRound(),
            Reachability.AVAILABLE, Reachability.AVAILABLE))));
    assertEquals(-1, evidence.getRemainingMs());
  }

  @Test
  public void testBoundedHistoryAndClockFaultFailClosed() throws Exception {
    Fixture f = new Fixture();
    AutonomousReadNodeEvidence earliest = f.view.exportNodeEvidence(0, 0);
    for (int cut = 4; cut <= 132; cut++) {
      assertEquals(Outcome.ACCEPTED, f.prove(cut, 1));
    }
    assertEquals(-1, earliest.getRemainingMs());
    assertThrows(IOException.class, () -> read(earliest, 0));
    f.applied.set(132);
    Witness latest = f.receiver.witnessFor(132, 0, 0);
    assertNotNull(latest);
    f.clock.set(800);
    assertNull(f.receiver.witnessFor(132, 0, 0));
    assertFalse(f.receiver.isWitnessCurrent(latest));
    assertEquals(Outcome.ACCEPTED, f.prove(132, 1));
    assertNull(f.receiver.witnessFor(132, 0, 0));
    f.receiver.invalidate();
    assertEquals(Outcome.ACCEPTED, f.prove(132, 1));
    assertNotNull(f.receiver.witnessFor(132, 0, 0));
    assertFalse(f.receiver.isWitnessCurrent(latest));
  }
}
