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

import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Access;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Scope;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Boundary;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Decision;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.FileState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Isolation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Limits;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Proof;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Reason;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Request;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Snapshot;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Admission boundaries,not a simulation of a functioning disconnected RPC path. */
public class TestAutonomousReadAdmission {
  private final Limits limits = new Limits(true, 5000);
  private Request request = new Request(true, 5, 2000);
  private HAServiceState role = HAServiceState.STANDBY;
  private Isolation isolation = Isolation.ADMITTED;
  private String namespace = "pool-a";
  private String incarnation = "boot-a";
  private long epoch = 4;
  private long applied = 7;
  private FileState file = FileState.CLOSED_REPLICATED;
  private boolean blocks = true;
  private boolean security = true;
  private Boundary boundary = new Boundary("pool-a", "boot-a", 4, 7, 1000,
      Proof.QUORUM_EPOCH_CONFIRMED);

  private Snapshot snapshot() {
    return new Snapshot(role, isolation, new Scope(namespace, incarnation, epoch), applied,
        file, new Access(blocks, security), boundary);
  }

  private Decision evaluate(long now) {
    return AutonomousReadAdmission.evaluate(limits, request, snapshot(), now);
  }

  private void denied(Reason expected) {
    Decision decision = evaluate(1004);
    assertEquals(expected, decision.getReason());
    assertFalse(decision.isAdmitted());
    assertFalse(decision.isDegraded());
  }

  @Test
  public void testExplicitDegradedDiagnostics() {
    Decision decision = evaluate(1004);
    assertTrue(decision.isAdmitted());
    assertTrue(decision.isDegraded());
    assertEquals(Reason.DEGRADED_ADMITTED, decision.getReason());
    assertEquals(7, decision.getAppliedTxId());
    assertEquals(7, decision.getConfirmedTxId());
    assertEquals(4, decision.getBoundaryAgeMs());
  }

  @Test
  public void testDisabledServerCannotBeOverriddenByClient() {
    Decision decision = AutonomousReadAdmission.evaluate(new Limits(false, 0),
        request, snapshot(), 1004);
    assertEquals(Reason.SERVER_DISABLED, decision.getReason());
    assertFalse(decision.isAdmitted());
  }

  @Test
  public void testStrictClientCannotBeDegraded() {
    request = new Request(false, 0, 0);
    denied(Reason.CLIENT_NOT_OPTED_IN);
  }

  @Test
  public void testServerNeedsFinitePositiveCap() {
    assertThrows(IllegalArgumentException.class, () -> new Limits(true, 0));
    assertThrows(IllegalArgumentException.class, () -> new Limits(true, -1));
    assertThrows(IllegalArgumentException.class, () -> new Limits(false, -1));
  }

  @Test
  public void testNegativeClientMinimumRejected() {
    request = new Request(true, -1, 2000);
    denied(Reason.INVALID_REQUEST);
  }

  @Test
  public void testUnboundedClientAgeRejected() {
    request = new Request(true, 0, 0);
    denied(Reason.INVALID_REQUEST);
  }

  @ParameterizedTest
  @EnumSource(value = HAServiceState.class, names = {"ACTIVE", "OBSERVER"})
  public void testOnlyElectableStandby(HAServiceState otherRole) {
    role = otherRole;
    denied(Reason.NOT_STANDBY);
  }

  @ParameterizedTest
  @EnumSource(value = Isolation.class, names = {"NORMAL", "AUTHORITY_UNAVAILABLE", "RECOVERING"})
  public void testFailureAndRecoveryDoNotAdmitIsolation(Isolation otherState) {
    isolation = otherState;
    denied(Reason.ISOLATION_NOT_ADMITTED);
  }

  @Test
  public void testNoBoundaryIsNotInferredFromTimeout() {
    boundary = null;
    Decision decision = evaluate(1004);
    assertEquals(Reason.MISSING_BOUNDARY, decision.getReason());
    assertEquals(-1, decision.getConfirmedTxId());
    assertEquals(-1, decision.getBoundaryAgeMs());
    assertFalse(decision.isAdmitted());
  }

  @Test
  public void testOrdinarySuccessfulRpcIsNotQuorumProof() {
    boundary = new Boundary("pool-a", "boot-a", 4, 7, 1000, Proof.UNKNOWN);
    denied(Reason.UNVERIFIED_BOUNDARY);
  }

  @Test
  public void testNegativeConfirmedTxIdRejected() {
    boundary = new Boundary("pool-a", "boot-a", 4, -1, 1000, Proof.QUORUM_EPOCH_CONFIRMED);
    denied(Reason.INVALID_BOUNDARY);
  }

  @Test
  public void testNegativeAppliedTxIdRejected() {
    applied = -1;
    denied(Reason.INVALID_BOUNDARY);
  }

  @Test
  public void testMissingNamespaceRejected() {
    boundary = new Boundary(null, "boot-a", 4, 7, 1000, Proof.QUORUM_EPOCH_CONFIRMED);
    denied(Reason.INVALID_BOUNDARY);
  }

  @Test
  public void testMissingIncarnationRejected() {
    boundary = new Boundary("pool-a", "", 4, 7, 1000, Proof.QUORUM_EPOCH_CONFIRMED);
    denied(Reason.INVALID_BOUNDARY);
  }

  @Test
  public void testNamespaceMismatchRejected() {
    namespace = "pool-b";
    denied(Reason.DIFFERENT_NAMESPACE);
  }

  @Test
  public void testRestartRequiresNewConfirmation() {
    incarnation = "boot-b";
    denied(Reason.DIFFERENT_INCARNATION);
  }

  @Test
  public void testEpochChangeInvalidatesOldProof() {
    epoch = 5;
    denied(Reason.DIFFERENT_EPOCH);
  }

  @Test
  public void testFutureVerificationTimeRejected() {
    Decision decision = evaluate(999);
    assertEquals(Reason.INVALID_CLOCK, decision.getReason());
    assertFalse(decision.isAdmitted());
  }

  @Test
  public void testClockOverflowCannotGrantRead() {
    boundary = new Boundary("pool-a", "boot-a", 4, 7, Long.MIN_VALUE,
        Proof.QUORUM_EPOCH_CONFIRMED);
    Decision decision = evaluate(Long.MAX_VALUE);
    assertEquals(Reason.INVALID_CLOCK, decision.getReason());
    assertFalse(decision.isAdmitted());
  }

  @Test
  public void testVerificationAgeIsNotLastEditAge() {
    // The same quiet namespace cut remains usable after fresh authority verification.
    boundary = new Boundary("pool-a", "boot-a", 4, 7, 1000000,
        Proof.QUORUM_EPOCH_CONFIRMED);
    assertTrue(evaluate(1000004).isAdmitted());
    assertEquals(4, evaluate(1000004).getBoundaryAgeMs());
  }

  @Test
  public void testExactAgeLimitAllowedAndNextMillisecondDenied() {
    assertTrue(evaluate(3000).isAdmitted());
    Decision expired = evaluate(3001);
    assertEquals(Reason.BOUNDARY_EXPIRED, expired.getReason());
    assertEquals(2001, expired.getBoundaryAgeMs());
    assertFalse(expired.isAdmitted());
  }

  @Test
  public void testClientCannotExtendServerAgeCap() {
    request = new Request(true, 0, 9000);
    assertTrue(evaluate(6000).isAdmitted());
    assertEquals(Reason.BOUNDARY_EXPIRED, evaluate(6001).getReason());
  }

  @Test
  public void testEstablishedClientMinimumNotLowered() {
    request = new Request(true, 8, 2000);
    denied(Reason.BELOW_CLIENT_MINIMUM);
  }

  @Test
  public void testInitialClientMinimumZeroNeedsAllOtherProofs() {
    request = new Request(true, 0, 2000);
    assertTrue(evaluate(1004).isAdmitted());
    boundary = null;
    denied(Reason.MISSING_BOUNDARY);
  }

  @Test
  public void testReplicaMustReachConfirmedCut() {
    applied = 6;
    denied(Reason.BEHIND_CONFIRMED_BOUNDARY);
  }

  @Test
  public void testLaterAppliedStateIsNotConfirmedByOlderBoundary() {
    applied = 8;
    denied(Reason.UNCONFIRMED_APPLIED_STATE);
  }

  @ParameterizedTest
  @EnumSource(value = FileState.class, names = {"UNDER_CONSTRUCTION", "ERASURE_CODED",
      "ENCRYPTED", "NOT_REGULAR", "UNKNOWN"})
  public void testUnsupportedFilesRejected(FileState otherFile) {
    file = otherFile;
    denied(Reason.UNSUPPORTED_FILE_STATE);
  }

  @Test
  public void testMissingLocalDataDoesNotAuthorizeRemotePromise() {
    blocks = false;
    denied(Reason.LOCAL_BLOCKS_UNAVAILABLE);
  }

  @Test
  public void testIsolationCannotBypassSecurityValidation() {
    security = false;
    denied(Reason.SECURITY_NOT_VALIDATED);
  }
}
