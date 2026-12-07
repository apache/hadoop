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
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.LongSupplier;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.util.Time;

/**
 * Receives authenticated active-RPC evidence without turning failure into isolation.
 * This cache is not an authorization token or an autonomous data-read endpoint.
 * Lifecycle callers must invalidate it on role/recovery changes and capture node
 * state under the namespace lock. Never accept client-supplied boundary assertions.
 */
@InterfaceAudience.Private
final class AutonomousReadProofReceiver {
  enum Outcome {
    ACCEPTED, INVALID_RESPONSE, FOREIGN_REQUEST, INVALIDATED, WRONG_NAMESPACE,
    WRONG_RECEIVER, OLD_EPOCH, OUT_OF_ORDER, INVALID_CLOCK, EXPIRED, BELOW_MINIMUM
  }

  static final class Ticket {
    private final AutonomousReadProofReceiver owner;
    private final Object generation;
    private final long sequence;
    private final long startedAtMs;
    private final long minimumTxId;
    private final String receiverId;

    private Ticket(AutonomousReadProofReceiver owner, long sequence, long start, long minimum) {
      this.owner = owner;
      this.generation = owner.generation;
      this.sequence = sequence;
      this.startedAtMs = start;
      this.minimumTxId = minimum;
      this.receiverId = owner.incarnation + "/" + sequence;
    }

    String getReceiverId() {
      return receiverId;
    }

    long getMinimumTxId() {
      return minimumTxId;
    }
  }

  /** Trusted node/lifecycle capture,not values copied from a read client. */
  static final class NodeState {
    private final HAServiceState role;
    private final AutonomousReadAdmission.Isolation isolation;
    private final long expectedEpoch;
    private final long appliedTxId;
    private final AutonomousReadAdmission.FileState file;
    private final AutonomousReadAdmission.Access access;

    NodeState(HAServiceState role, AutonomousReadAdmission.Isolation isolation,
        long expectedEpoch, long appliedTxId, AutonomousReadAdmission.FileState file,
        AutonomousReadAdmission.Access access) {
      this.role = role;
      this.isolation = isolation;
      this.expectedEpoch = expectedEpoch;
      this.appliedTxId = appliedTxId;
      this.file = file;
      this.access = access;
    }
  }

  /** Immutable server-only proof witness;not a user-supplied credential. */
  static final class Witness {
    private final AutonomousReadProofReceiver owner;
    private final Object generation;
    private final AutonomousReadBoundary boundary;
    private final long verifiedAtMs;

    private Witness(AutonomousReadProofReceiver owner, AutonomousReadBoundary boundary,
        long verifiedAtMs) {
      this.owner = owner;
      this.generation = owner.generation;
      this.boundary = boundary;
      this.verifiedAtMs = verifiedAtMs;
    }

    long getTxId() {
      return boundary.getSyncedTxId();
    }

    long getEpoch() {
      return boundary.getWriterEpoch();
    }

    String getStaticSecurityDigest() {
      return boundary.getTransportVerifiedStaticSecurityDigest();
    }

    long getVerifiedAtMs() {
      return verifiedAtMs;
    }
  }

  /** At most the applied anchor and one fully prepared candidate are retained. */
  final class Pin implements AutoCloseable {
    private final Witness witness;
    private boolean closed;

    private Pin(Witness witness) {
      this.witness = witness;
    }

    Witness getWitness() {
      return witness;
    }

    @Override
    public void close() {
      synchronized (AutonomousReadProofReceiver.this) {
        if (!closed) {
          closed = true;
          Integer count = pins.get(witness);
          if (count != null) {
            if (count == 1) {
              pins.remove(witness);
            } else {
              pins.put(witness, count - 1);
            }
          }
        }
      }
    }
  }

  private final Map<Witness, Integer> pins = new IdentityHashMap<>();

  synchronized Pin pinLatest() {
    Witness latest = witnesses.peekLast();
    return latest == null ? null : pin(latest);
  }

  synchronized Pin pin(Witness witness) {
    if (!isWitnessCurrent(witness) || !pins.containsKey(witness) && pins.size() >= 2) {
      return null;
    }
    pins.put(witness, pins.getOrDefault(witness, 0) + 1);
    return new Pin(witness);
  }

  private static final int MAX_WITNESSES = 128;
  private final Deque<Witness> witnesses = new ArrayDeque<>();
  private long witnessClock;
  private boolean witnessClockSeen;
  private boolean witnessClockFault;
  private final String blockPoolId;
  private final String incarnation = UUID.randomUUID().toString();
  private final long maxAgeMs;
  private final LongSupplier clock;
  private Object generation = new Object();
  private long sequence;
  private long acceptedSequence;
  private long highestEpoch;
  private long minimumTxId;
  private AutonomousReadBoundary cached;
  private long verifiedAtMs;

  AutonomousReadProofReceiver(String blockPoolId, long maxAgeMs) {
    this(blockPoolId, maxAgeMs, Time::monotonicNow);
  }

  AutonomousReadProofReceiver(String blockPoolId, long maxAgeMs, LongSupplier clock) {
    this.blockPoolId = Objects.requireNonNull(blockPoolId);
    this.clock = Objects.requireNonNull(clock);
    if (blockPoolId.isEmpty() || maxAgeMs <= 0) {
      throw new IllegalArgumentException("Receiver requires namespace and positive age cap");
    }
    this.maxAgeMs = maxAgeMs;
  }

  synchronized Ticket begin(long clientMinimumTxId) {
    observeMinimum(clientMinimumTxId);
    try {
      sequence = Math.incrementExact(sequence);
    } catch (ArithmeticException exhaustedIds) {
      invalidate();
      throw exhaustedIds;
    }
    return new Ticket(this, sequence, clock.getAsLong(), minimumTxId);
  }

  /** Network I/O deliberately occurs outside the receiver monitor. */
  Outcome refresh(ClientProtocol active, long clientMinimumTxId) throws IOException {
    Ticket ticket = begin(clientMinimumTxId);
    AutonomousReadBoundary response = active.getAutonomousReadBoundary(
        ticket.getReceiverId(), ticket.getMinimumTxId());
    return accept(ticket, response);
  }

  synchronized Outcome accept(Ticket ticket, AutonomousReadBoundary response) {
    if (ticket == null || ticket.owner != this) {
      return Outcome.FOREIGN_REQUEST;
    }
    if (ticket.generation != generation) {
      return Outcome.INVALIDATED;
    }
    if (response == null) {
      return Outcome.INVALID_RESPONSE;
    }
    if (!blockPoolId.equals(response.getBlockPoolId())) {
      return Outcome.WRONG_NAMESPACE;
    }
    if (!ticket.receiverId.equals(response.getReceiverId())) {
      return Outcome.WRONG_RECEIVER;
    }
    if (response.getWriterEpoch() < highestEpoch) {
      return Outcome.OLD_EPOCH;
    }
    // A scoped current/new-epoch reply conveys committed-prefix knowledge even
    // when too late to use as fresh proof. Never lower this observed minimum.
    minimumTxId = Math.max(minimumTxId, response.getSyncedTxId());
    if (response.getWriterEpoch() > highestEpoch) {
      // Even an unusably late but scoped newer epoch revokes the older proof.
      highestEpoch = response.getWriterEpoch();
      cached = null;
      witnesses.clear();
      pins.clear();
    }
    if (ticket.sequence <= acceptedSequence) {
      return Outcome.OUT_OF_ORDER;
    }
    final long age;
    long now = clock.getAsLong();
    try {
      age = Math.subtractExact(now, ticket.startedAtMs);
    } catch (ArithmeticException badClock) {
      cached = null;
      witnessClockFault = true;
      witnesses.clear();
      pins.clear();
      return Outcome.INVALID_CLOCK;
    }
    if (age < 0) {
      cached = null;
      witnessClockFault = true;
      witnesses.clear();
      pins.clear();
      return Outcome.INVALID_CLOCK;
    }
    if (age > maxAgeMs) {
      return Outcome.EXPIRED;
    }
    if (response.getSyncedTxId() < Math.max(minimumTxId, ticket.minimumTxId)) {
      return Outcome.BELOW_MINIMUM;
    }
    cached = response;
    verifiedAtMs = ticket.startedAtMs;
    acceptedSequence = ticket.sequence;
    if (checkWitnessClock(now)) {
      witnesses.addLast(new Witness(this, response, ticket.startedAtMs));
      while (witnesses.size() > MAX_WITNESSES) {
        witnesses.removeFirst();
      }
    }
    return Outcome.ACCEPTED;
  }

  synchronized void invalidate() {
    cached = null;
    generation = new Object();
    witnesses.clear();
    pins.clear();
    witnessClockFault = false;
    witnessClockSeen = false;
    // Known epoch/minimum must not be lowered when entering recovery.
  }

  synchronized long getMinimumTxId() {
    return minimumTxId;
  }

  synchronized long getHighestEpoch() {
    return highestEpoch;
  }

  String getIncarnation() {
    return incarnation;
  }

  /** Trusted node-owned knowledge only;does not create or re-age proof evidence. */
  synchronized void retainKnowledge(long knownMinimum, long knownEpoch) {
    if (knownEpoch < 0) {
      throw new IllegalArgumentException("Negative known epoch");
    }
    observeMinimum(knownMinimum);
    highestEpoch = Math.max(highestEpoch, knownEpoch);
    witnesses.removeIf(witness -> witness.getEpoch() < highestEpoch);
    pins.keySet().removeIf(witness -> witness.getEpoch() < highestEpoch);
    if (cached != null && cached.getWriterEpoch() < highestEpoch) {
      cached = null;
    }
  }

  /** Select an independently confirmed CURRENT namespace cut,not a historical namespace. */
  synchronized Witness witnessFor(long applied, long clientMinimum, long epochFloor) {
    if (clientMinimum < 0 || epochFloor < 0) {
      throw new IllegalArgumentException("Negative client knowledge");
    }
    long now = clock.getAsLong();
    if (applied < clientMinimum || !checkWitnessClock(now)) {
      return null;
    }
    Iterator<Witness> iterator = witnesses.descendingIterator();
    while (iterator.hasNext()) {
      Witness witness = iterator.next();
      if (witness.getTxId() == applied && witness.getEpoch() == highestEpoch
          && witness.getEpoch() >= epochFloor && witnessAge(witness, now) >= 0) {
        return witness;
      }
    }
    Witness pinned = null;
    for (Witness witness : pins.keySet()) {
      if (witness.getTxId() == applied && witness.getEpoch() == highestEpoch
          && witness.getEpoch() >= epochFloor && witnessAge(witness, now) >= 0
          && (pinned == null || witness.verifiedAtMs > pinned.verifiedAtMs)) {
        pinned = witness;
      }
    }
    return pinned;
  }

  synchronized boolean isWitnessCurrent(Witness witness) {
    return witnessCurrentAt(witness, clock.getAsLong());
  }

  private boolean witnessCurrentAt(Witness witness, long now) {
    return witness != null && witness.owner == this && witness.generation == generation
        && checkWitnessClock(now) && (witnesses.contains(witness) || pins.containsKey(witness))
        && witness.getEpoch() == highestEpoch && witnessAge(witness, now) >= 0;
  }

  synchronized long witnessRemainingMs(Witness witness) {
    return witnessRemainingMs(witness, maxAgeMs);
  }

  synchronized long witnessRemainingMs(Witness witness, long requestedMaxAgeMs) {
    long now = clock.getAsLong();
    return requestedMaxAgeMs > 0 && witnessCurrentAt(witness, now)
        ? Math.min(maxAgeMs, requestedMaxAgeMs) - witnessAge(witness, now) : -1;
  }

  private boolean checkWitnessClock(long now) {
    if (witnessClockFault || witnessClockSeen && now < witnessClock) {
      witnessClockFault = true;
      witnesses.clear();
      pins.clear();
      return false;
    }
    witnessClockSeen = true;
    witnessClock = now;
    return true;
  }

  private long witnessAge(Witness witness, long now) {
    try {
      long age = Math.subtractExact(now, witness.verifiedAtMs);
      return age >= 0 && age <= maxAgeMs ? age : -1;
    } catch (ArithmeticException invalidClock) {
      return -1;
    }
  }

  /** Client floors are independent;never observeMinimum on the shared node receiver here. */
  synchronized AutonomousReadAdmission.Decision evaluateWitness(Witness witness,
      AutonomousReadAdmission.Limits limits, boolean optedIn, long clientMinimum,
      long clientMaxAgeMs, NodeState node) {
    long now = clock.getAsLong();
    AutonomousReadAdmission.Boundary boundary = !witnessCurrentAt(witness, now) ? null
        : new AutonomousReadAdmission.Boundary(blockPoolId, incarnation, witness.getEpoch(),
            witness.getTxId(), witness.verifiedAtMs,
            AutonomousReadAdmission.Proof.QUORUM_EPOCH_CONFIRMED);
    long cap = clientMaxAgeMs <= 0 ? clientMaxAgeMs : Math.min(clientMaxAgeMs, maxAgeMs);
    AutonomousReadAdmission.Snapshot snapshot = new AutonomousReadAdmission.Snapshot(node.role,
        node.isolation,
        new AutonomousReadAdmission.Scope(blockPoolId, incarnation, node.expectedEpoch),
        node.appliedTxId, node.file, node.access, boundary);
    return AutonomousReadAdmission.evaluate(limits,
        new AutonomousReadAdmission.Request(optedIn, clientMinimum, cap), snapshot, now);
  }

  /** Fresh scoped prefix for recovery;independent of file/read-mode admission. */
  synchronized boolean hasFreshBoundary(long minimum, long epoch) {
    if (cached == null || highestEpoch != epoch || cached.getWriterEpoch() != epoch
        || cached.getSyncedTxId() < Math.max(minimum, minimumTxId)) {
      return false;
    }
    try {
      long age = Math.subtractExact(clock.getAsLong(), verifiedAtMs);
      return age >= 0 && age <= maxAgeMs;
    } catch (ArithmeticException invalidClock) {
      return false;
    }
  }

  /** Caller must keep the captured namespace view stable until use of the result. */
  synchronized AutonomousReadAdmission.Decision evaluate(AutonomousReadAdmission.Limits limits,
      boolean clientOptedIn, long clientMinimumTxId, long clientMaxAgeMs, NodeState node) {
    observeMinimum(clientMinimumTxId);
    AutonomousReadAdmission.Boundary boundary = cached == null ? null
        : new AutonomousReadAdmission.Boundary(blockPoolId, incarnation,
            cached.getWriterEpoch(), cached.getSyncedTxId(), verifiedAtMs,
            AutonomousReadAdmission.Proof.QUORUM_EPOCH_CONFIRMED);
    long effectiveAgeCap = clientMaxAgeMs <= 0 ? clientMaxAgeMs
        : Math.min(clientMaxAgeMs, maxAgeMs);
    AutonomousReadAdmission.Snapshot snapshot = new AutonomousReadAdmission.Snapshot(
        node.role, node.isolation,
        new AutonomousReadAdmission.Scope(blockPoolId, incarnation, node.expectedEpoch),
        node.appliedTxId, node.file, node.access, boundary);
    return AutonomousReadAdmission.evaluate(limits,
        new AutonomousReadAdmission.Request(clientOptedIn, minimumTxId, effectiveAgeCap),
        snapshot, clock.getAsLong());
  }

  private void observeMinimum(long value) {
    if (value < 0) {
      throw new IllegalArgumentException("Negative client minimum");
    }
    minimumTxId = Math.max(minimumTxId, value);
  }
}
