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

import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Isolation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Outcome;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Reachability;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Recovery;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Round;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Snapshot;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** New mode-transition risks only; network detection is intentionally not mocked as proof. */
public class TestAutonomousReadIsolationController {
  private final AtomicLong clock = new AtomicLong(1000);
  private final AutonomousReadIsolationController controller =
      new AutonomousReadIsolationController(new Settings(true, 2, 50, 200), clock::get);

  private void sample(Reachability active, Reachability journals) {
    assertEquals(Outcome.APPLIED,
        controller.completeRound(controller.beginRound(), active, journals));
  }

  private void admit() {
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    clock.addAndGet(50);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.ADMITTED, controller.snapshot().getIsolation());
  }

  @Test
  public void testAdmissionNeedsWindowMultipleRoundsAndOptIn() {
    assertEquals(Isolation.NORMAL, controller.snapshot().getIsolation());
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    clock.addAndGet(50);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.ADMITTED, controller.snapshot().getIsolation());
    AutonomousReadIsolationController disabled =
        new AutonomousReadIsolationController(new Settings(false, 2, 50, 200), clock::get);
    disabled.completeRound(disabled.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    clock.addAndGet(50);
    disabled.completeRound(disabled.beginRound(), Reachability.UNAVAILABLE,
        Reachability.UNAVAILABLE);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, disabled.snapshot().getIsolation());
    assertThrows(IllegalArgumentException.class, () -> new Settings(true, 1, 50, 200));
  }

  @Test
  public void testUnknownOrReachableChannelCannotGrantIsolation() {
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    clock.addAndGet(50);
    sample(Reachability.UNKNOWN, Reachability.UNAVAILABLE);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    clock.addAndGet(50);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.ADMITTED, controller.snapshot().getIsolation());
    sample(Reachability.UNAVAILABLE, Reachability.AVAILABLE);
    assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
    assertThrows(IllegalStateException.class, controller::beginRecoveryBarrier);
    clock.addAndGet(50);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
  }

  @Test
  public void testObservationExpirySlowRepliesAndSamplingGapRevoke() {
    admit();
    Snapshot admitted = controller.snapshot();
    clock.addAndGet(201);
    assertFalse(controller.isCurrent(admitted));
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    clock.addAndGet(201);
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    Round slow = controller.beginRound();
    clock.addAndGet(201);
    assertEquals(Outcome.EXPIRED_ROUND,
        controller.completeRound(slow, Reachability.UNAVAILABLE, Reachability.UNAVAILABLE));
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
  }

  @Test
  public void testOutOfOrderForeignAndBadClockCannotAdmit() {
    Round old = controller.beginRound();
    sample(Reachability.UNKNOWN, Reachability.UNKNOWN);
    assertEquals(Outcome.OLD_ROUND,
        controller.completeRound(old, Reachability.UNAVAILABLE, Reachability.UNAVAILABLE));
    AutonomousReadIsolationController foreign =
        new AutonomousReadIsolationController(new Settings(true, 2, 50, 200), clock::get);
    assertEquals(Outcome.FOREIGN_ROUND,
        controller.completeRound(foreign.beginRound(), Reachability.UNAVAILABLE,
            Reachability.UNAVAILABLE));
    Round future = controller.beginRound();
    clock.decrementAndGet();
    assertEquals(Outcome.INVALID_CLOCK,
        controller.completeRound(future, Reachability.UNAVAILABLE, Reachability.UNAVAILABLE));
    assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
    clock.set(Long.MIN_VALUE);
    Round overflow = controller.beginRound();
    clock.set(Long.MAX_VALUE);
    assertEquals(Outcome.INVALID_CLOCK,
        controller.completeRound(overflow, Reachability.UNAVAILABLE, Reachability.UNAVAILABLE));
  }

  @Test
  public void testRejoinRequiresFreshBarrierAndRejectsDelayedCompletion() {
    admit();
    sample(Reachability.AVAILABLE, Reachability.AVAILABLE);
    assertEquals(Isolation.RECOVERING, controller.snapshot().getIsolation());
    Recovery stale = controller.beginRecoveryBarrier();
    sample(Reachability.UNAVAILABLE, Reachability.UNAVAILABLE);
    assertFalse(controller.completeRecoveryBarrier(stale));
    assertThrows(IllegalStateException.class, controller::beginRecoveryBarrier);
    sample(Reachability.AVAILABLE, Reachability.AVAILABLE);
    Recovery expired = controller.beginRecoveryBarrier();
    clock.addAndGet(201);
    assertFalse(controller.completeRecoveryBarrier(expired));
    sample(Reachability.AVAILABLE, Reachability.AVAILABLE);
    Recovery fresh = controller.beginRecoveryBarrier();
    assertTrue(controller.completeRecoveryBarrier(fresh));
    assertEquals(Isolation.NORMAL, controller.snapshot().getIsolation());
    assertFalse(controller.completeRecoveryBarrier(fresh));
  }

  @Test
  public void testAdmissionRevisionSurvivesStateABA() {
    admit();
    Snapshot old = controller.snapshot();
    sample(Reachability.AVAILABLE, Reachability.AVAILABLE);
    assertTrue(controller.completeRecoveryBarrier(controller.beginRecoveryBarrier()));
    admit();
    assertFalse(controller.isCurrent(old));
    assertTrue(controller.isCurrent(controller.snapshot()));
  }
}
