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

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;

/**
 * Fail-closed admission for an explicitly requested autonomous namespace view.
 *
 * This is not an RPC authorization bypass. A future caller must obtain trusted
 * quorum/epoch evidence and a stable namespace snapshot under the NN lock, and
 * perform normal authentication, authorization and token checks. Neither an RPC
 * timeout nor a recent edit timestamp constitutes confirmation evidence.
 * No existing read path invokes this policy until the evidence/RPC integration
 * has been qualified.
 */
@InterfaceAudience.Private
final class AutonomousReadAdmission {
  enum Isolation {
    NORMAL, AUTHORITY_UNAVAILABLE, ADMITTED, RECOVERING
  }

  enum FileState {
    CLOSED_REPLICATED, UNDER_CONSTRUCTION, ERASURE_CODED, ENCRYPTED, NOT_REGULAR, UNKNOWN
  }

  enum Proof {
    QUORUM_EPOCH_CONFIRMED, UNKNOWN
  }

  enum Reason {
    DEGRADED_ADMITTED, SERVER_DISABLED, CLIENT_NOT_OPTED_IN, INVALID_REQUEST,
    NOT_STANDBY, ISOLATION_NOT_ADMITTED, SECURITY_NOT_VALIDATED,
    MISSING_BOUNDARY, INVALID_BOUNDARY, UNVERIFIED_BOUNDARY, DIFFERENT_NAMESPACE,
    DIFFERENT_INCARNATION, DIFFERENT_EPOCH, INVALID_CLOCK, BOUNDARY_EXPIRED,
    BELOW_CLIENT_MINIMUM, BEHIND_CONFIRMED_BOUNDARY, UNCONFIRMED_APPLIED_STATE,
    UNSUPPORTED_FILE_STATE, LOCAL_BLOCKS_UNAVAILABLE
  }

  static final class Limits {
    private final boolean enabled;
    private final long maxBoundaryAgeMs;

    Limits(boolean enabled, long maxBoundaryAgeMs) {
      if (maxBoundaryAgeMs < 0 || (enabled && maxBoundaryAgeMs == 0)) {
        throw new IllegalArgumentException("enabled autonomous reads require a positive age cap");
      }
      this.enabled = enabled;
      this.maxBoundaryAgeMs = maxBoundaryAgeMs;
    }
  }

  static final class Request {
    private final boolean optedIn;
    private final long minimumTxId;
    private final long maxBoundaryAgeMs;

    Request(boolean optedIn, long minimumTxId, long maxBoundaryAgeMs) {
      this.optedIn = optedIn;
      this.minimumTxId = minimumTxId;
      this.maxBoundaryAgeMs = maxBoundaryAgeMs;
    }
  }

  /** Server evidence, never a claim accepted directly from a client. */
  static final class Boundary {
    private final String namespace;
    private final String incarnation;
    private final long epoch;
    private final long confirmedTxId;
    private final long verifiedAtMs;
    private final Proof proof;

    Boundary(String namespace, String incarnation, long epoch, long confirmedTxId,
        long verifiedAtMs, Proof proof) {
      this.namespace = namespace;
      this.incarnation = incarnation;
      this.epoch = epoch;
      this.confirmedTxId = confirmedTxId;
      this.verifiedAtMs = verifiedAtMs;
      this.proof = proof;
    }
  }

  static final class Scope {
    private final String namespace;
    private final String incarnation;
    private final long epoch;

    Scope(String namespace, String incarnation, long epoch) {
      this.namespace = namespace;
      this.incarnation = incarnation;
      this.epoch = epoch;
    }
  }

  static final class Access {
    // Metadata operations establish candidate presence only. Exact physical
    // version/readability is independently checked by the DataNode operation.
    private final boolean localBlocksAvailable;
    private final boolean securityValidated;

    Access(boolean localBlocksAvailable, boolean securityValidated) {
      this.localBlocksAvailable = localBlocksAvailable;
      this.securityValidated = securityValidated;
    }
  }

  /** Immutable capture: evidence and applied state must refer to the same cut. */
  static final class Snapshot {
    private final HAServiceState role;
    private final Isolation isolation;
    private final Scope scope;
    private final long appliedTxId;
    private final FileState fileState;
    private final Access access;
    private final Boundary boundary;

    Snapshot(HAServiceState role, Isolation isolation, Scope scope, long appliedTxId,
        FileState fileState, Access access, Boundary boundary) {
      this.role = role;
      this.isolation = isolation;
      this.scope = scope;
      this.appliedTxId = appliedTxId;
      this.fileState = fileState;
      this.access = access;
      this.boundary = boundary;
    }
  }

  static final class Decision {
    private final Reason reason;
    private final boolean degraded;
    private final long appliedTxId;
    private final long confirmedTxId;
    private final long boundaryAgeMs;

    private Decision(Reason reason, Snapshot snapshot, long ageMs) {
      this.reason = reason;
      this.degraded = reason == Reason.DEGRADED_ADMITTED;
      this.appliedTxId = snapshot.appliedTxId;
      this.confirmedTxId = snapshot.boundary == null ? -1 : snapshot.boundary.confirmedTxId;
      this.boundaryAgeMs = ageMs;
    }

    boolean isAdmitted() {
      return degraded;
    }

    Reason getReason() {
      return reason;
    }

    boolean isDegraded() {
      return degraded;
    }

    long getAppliedTxId() {
      return appliedTxId;
    }

    long getConfirmedTxId() {
      return confirmedTxId;
    }

    long getBoundaryAgeMs() {
      return boundaryAgeMs;
    }
  }

  private AutonomousReadAdmission() {
  }

  static Decision evaluate(Limits limits, Request request, Snapshot view, long nowMs) {
    if (!limits.enabled) {
      return deny(Reason.SERVER_DISABLED, view);
    }
    if (!request.optedIn) {
      return deny(Reason.CLIENT_NOT_OPTED_IN, view);
    }
    if (request.minimumTxId < 0 || request.maxBoundaryAgeMs <= 0) {
      return deny(Reason.INVALID_REQUEST, view);
    }
    if (view.role != HAServiceState.STANDBY) {
      return deny(Reason.NOT_STANDBY, view);
    }
    if (view.isolation != Isolation.ADMITTED) {
      return deny(Reason.ISOLATION_NOT_ADMITTED, view);
    }
    if (!view.access.securityValidated) {
      return deny(Reason.SECURITY_NOT_VALIDATED, view);
    }
    Boundary boundary = view.boundary;
    if (boundary == null) {
      return deny(Reason.MISSING_BOUNDARY, view);
    }
    if (boundary.namespace == null || boundary.namespace.isEmpty()
        || boundary.incarnation == null || boundary.incarnation.isEmpty()
        || boundary.epoch < 0 || boundary.confirmedTxId < 0 || view.appliedTxId < 0) {
      return deny(Reason.INVALID_BOUNDARY, view);
    }
    if (boundary.proof != Proof.QUORUM_EPOCH_CONFIRMED) {
      return deny(Reason.UNVERIFIED_BOUNDARY, view);
    }
    if (!boundary.namespace.equals(view.scope.namespace)) {
      return deny(Reason.DIFFERENT_NAMESPACE, view);
    }
    if (!boundary.incarnation.equals(view.scope.incarnation)) {
      return deny(Reason.DIFFERENT_INCARNATION, view);
    }
    if (boundary.epoch != view.scope.epoch) {
      return deny(Reason.DIFFERENT_EPOCH, view);
    }
    final long age;
    try {
      age = Math.subtractExact(nowMs, boundary.verifiedAtMs);
    } catch (ArithmeticException invalidClock) {
      return deny(Reason.INVALID_CLOCK, view);
    }
    if (age < 0) {
      return deny(Reason.INVALID_CLOCK, view);
    }
    if (age > Math.min(limits.maxBoundaryAgeMs, request.maxBoundaryAgeMs)) {
      return new Decision(Reason.BOUNDARY_EXPIRED, view, age);
    }
    if (view.appliedTxId < request.minimumTxId) {
      return new Decision(Reason.BELOW_CLIENT_MINIMUM, view, age);
    }
    if (view.appliedTxId < boundary.confirmedTxId) {
      return new Decision(Reason.BEHIND_CONFIRMED_BOUNDARY, view, age);
    }
    // A later namespace cannot silently be served as an older confirmed cut.
    if (view.appliedTxId > boundary.confirmedTxId) {
      return new Decision(Reason.UNCONFIRMED_APPLIED_STATE, view, age);
    }
    if (view.fileState != FileState.CLOSED_REPLICATED) {
      return new Decision(Reason.UNSUPPORTED_FILE_STATE, view, age);
    }
    if (!view.access.localBlocksAvailable) {
      return new Decision(Reason.LOCAL_BLOCKS_UNAVAILABLE, view, age);
    }
    return new Decision(Reason.DEGRADED_ADMITTED, view, age);
  }

  private static Decision deny(Reason reason, Snapshot view) {
    return new Decision(reason, view, -1);
  }
}
