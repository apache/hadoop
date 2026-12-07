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
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.ipc.StandbyException;

/**
 * Short locked metadata materialization at the exact confirmed namespace cut.
 * This does not freeze a standby between requests or expose an autonomous RPC.
 * Ownership is per internal session; do not share client minima across principals.
 */
@InterfaceAudience.Private
final class AutonomousReadView {
  /** Server/controller inputs, never deserialize these as client assertions. */
  static final class Policy {
    private final AutonomousReadAdmission.Limits limits;
    private final boolean optedIn;
    private final long minimumTxId;
    private final long maxAgeMs;
    private final long expectedEpoch;

    Policy(AutonomousReadAdmission.Limits limits, boolean optedIn, long minimumTxId,
        long maxAgeMs, long expectedEpoch) {
      this.limits = limits;
      this.optedIn = optedIn;
      this.minimumTxId = minimumTxId;
      this.maxAgeMs = maxAgeMs;
      this.expectedEpoch = expectedEpoch;
    }
  }

  /**
   * All methods run under GLOBAL read lock. Only detach metadata; no network I/O,
   * lock upgrade, namespace mutation or inode references escaping the callback.
   * Access must include normal permission checks and offline authorization policy.
   */
  interface MetadataOperation<T> {
    AutonomousReadAdmission.FileState fileState() throws IOException;

    AutonomousReadAdmission.Access access() throws IOException;

    T materialize(AutonomousReadAdmission.Decision decision) throws IOException;
  }

  private volatile boolean closed;
  private AutonomousReadProofReceiver.Pin tailAnchor;
  private final FSNamesystem namesystem;
  private final AutonomousReadProofReceiver receiver;
  private final Object generation;
  private final AutonomousReadIsolationController isolationController;

  AutonomousReadView(FSNamesystem namesystem, AutonomousReadProofReceiver receiver,
      Object generation, AutonomousReadIsolationController isolationController) {
    this.namesystem = namesystem;
    this.receiver = receiver;
    this.generation = generation;
    this.isolationController = isolationController;
  }

  /** No namespace lock is retained over the active RPC. */
  AutonomousReadProofReceiver.Outcome refresh(ClientProtocol active, long minimumTxId)
      throws IOException {
    requireCurrent();
    try {
      return receiver.refresh(active, minimumTxId);
    } finally {
      // A late RPC cannot resurrect a context after a role change, including ABA.
      requireCurrent();
    }
  }

  /** Explicit server-owned collection; no namespace lock spans either RPC leg. */
  AutonomousReadIsolationController.Outcome probeHealth(ClientProtocol active,
      long minimumTxId, int journalTimeoutMs) throws IOException {
    requireCurrent();
    try {
      return AutonomousReadHealthProbe.sample(this, namesystem.getEditLog(), active,
          minimumTxId, journalTimeoutMs);
    } finally {
      requireCurrent();
    }
  }

  AutonomousReadIsolationController.Outcome probeHealth(ClientProtocol active,
      long minimumTxId, int journalTimeoutMs, ReadOnlyJournalProbes journal) throws IOException {
    requireCurrent();
    try {
      return AutonomousReadHealthProbe.sample(this, journal, active, minimumTxId, journalTimeoutMs);
    } finally {
      requireCurrent();
    }
  }

  <T> T read(Policy policy, MetadataOperation<T> operation) throws IOException {
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrent();
      AutonomousReadIsolationController.Snapshot isolation = isolationController.snapshot();
      AutonomousReadProofReceiver.NodeState node = new AutonomousReadProofReceiver.NodeState(
          namesystem.getState(), isolation.getIsolation(), policy.expectedEpoch,
          namesystem.getFSImage().getLastAppliedTxId(), operation.fileState(), operation.access());
      AutonomousReadAdmission.Decision decision = receiver.evaluate(policy.limits, policy.optedIn,
          policy.minimumTxId, policy.maxAgeMs, node);
      if (!decision.isAdmitted()) {
        throw new IOException("Autonomous view rejected: " + decision.getReason());
      }
      T result = operation.materialize(decision);
      // Preparation callbacks can revoke before a transition takes the write lock.
      requireCurrent();
      if (!isolationController.isCurrent(isolation)) {
        throw new IOException("Autonomous isolation admission revoked during materialization");
      }
      AutonomousReadAdmission.Decision finalDecision = receiver.evaluate(policy.limits,
          policy.optedIn, policy.minimumTxId, policy.maxAgeMs, node);
      if (!finalDecision.isAdmitted()) {
        throw new IOException("Autonomous view expired or revoked during materialization: "
            + finalDecision.getReason());
      }
      return result;
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "autonomousReadView");
    }
  }

  /** Wait for the ordinary tailer;never fetch journals or sleep under namespace lock. */
  long finishStrictRecovery(AutonomousReadIsolationController.Recovery attempt,
      long strictMinimum, long startedAtMs, long budgetMs) throws IOException {
    long epoch = receiver.getHighestEpoch();
    while (true) {
      final long age;
      try {
        age = Math.subtractExact(org.apache.hadoop.util.Time.monotonicNow(), startedAtMs);
      } catch (ArithmeticException invalidClock) {
        throw new IOException("Invalid recovery clock", invalidClock);
      }
      if (age < 0 || age >= budgetMs) {
        throw new java.net.SocketTimeoutException("Standby recovery catchup budget exhausted");
      }
      namesystem.readLock(RwLockMode.GLOBAL);
      try {
        requireCurrent();
        if (!receiver.hasFreshBoundary(strictMinimum, epoch)) {
          throw new IOException("Recovery proof expired or changed epoch/minimum");
        }
        long required = Math.max(strictMinimum, receiver.getMinimumTxId());
        if (namesystem.getFSImage().getLastAppliedTxId() >= required) {
          if (!receiver.hasFreshBoundary(required, epoch)) {
            throw new IOException("Recovery proof changed before barrier completion");
          }
          if (!isolationController.completeRecoveryBarrier(attempt)) {
            throw new IOException("Recovery attempt invalidated by newer health state");
          }
          return required;
        }
      } finally {
        namesystem.readUnlock(RwLockMode.GLOBAL, "autonomousStrictRecovery");
      }
      try {
        Thread.sleep(Math.min(25, budgetMs - age));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new java.io.InterruptedIOException("Interrupted waiting for standby catchup");
      }
    }
  }

  AutonomousReadNodeEvidence exportNodeEvidence(long clientMinimum, long epochFloor)
      throws IOException {
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrent();
      AutonomousReadIsolationController.Snapshot health = isolationController.snapshot();
      if (health.getIsolation() != AutonomousReadAdmission.Isolation.ADMITTED) {
        throw new IOException("Node isolation is not admitted");
      }
      AutonomousReadProofReceiver.Witness witness = receiver.witnessFor(
          namesystem.getFSImage().getLastAppliedTxId(), clientMinimum, epochFloor);
      if (witness == null || !isolationController.isCurrent(health)) {
        throw new IOException("No live confirmed witness for current applied cut/client minimum");
      }
      return new AutonomousReadNodeEvidence(this, health, witness);
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "exportAutonomousEvidence");
    }
  }

  long remainingEvidenceMs(AutonomousReadProofReceiver.Witness witness,
      AutonomousReadIsolationController.Snapshot health) {
    return remainingEvidenceMs(witness, health, Long.MAX_VALUE);
  }

  long remainingEvidenceMs(AutonomousReadProofReceiver.Witness witness,
      AutonomousReadIsolationController.Snapshot health, long requestedMaxAgeMs) {
    return isCurrent() && isolationController.isCurrent(health)
        ? receiver.witnessRemainingMs(witness, requestedMaxAgeMs) : -1;
  }

  <T> T readNodeEvidence(AutonomousReadProofReceiver.Witness witness,
      AutonomousReadIsolationController.Snapshot health, AutonomousReadAdmission.Limits limits,
      boolean optedIn, long clientMinimum, long maxAgeMs, MetadataOperation<T> operation)
      throws IOException {
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrent();
      if (!isolationController.isCurrent(health)) {
        throw new IOException("Node evidence health generation revoked");
      }
      AutonomousReadProofReceiver.NodeState node = new AutonomousReadProofReceiver.NodeState(
          namesystem.getState(), health.getIsolation(), receiver.getHighestEpoch(),
          namesystem.getFSImage().getLastAppliedTxId(), operation.fileState(), operation.access());
      AutonomousReadAdmission.Decision decision = receiver.evaluateWitness(witness, limits,
          optedIn, clientMinimum, maxAgeMs, node);
      if (!decision.isAdmitted()) {
        throw new IOException("Node evidence rejected: " + decision.getReason());
      }
      T result = operation.materialize(decision);
      requireCurrent();
      if (!isolationController.isCurrent(health)
          || !receiver.evaluateWitness(witness, limits, optedIn, clientMinimum, maxAgeMs,
              node).isAdmitted()) {
        throw new IOException("Node evidence revoked/expired during materialization");
      }
      return result;
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "readAutonomousNodeEvidence");
    }
  }

  void retainAuthorityKnowledge(long minimum, long epoch) {
    receiver.retainKnowledge(minimum, epoch);
  }

  long getKnownMinimumTxId() {
    return receiver.getMinimumTxId();
  }

  long getKnownEpoch() {
    return receiver.getHighestEpoch();
  }

  boolean isCurrent() {
    return !closed && namesystem.isAutonomousReadViewCurrent(generation);
  }

  boolean belongsTo(FSNamesystem owner) {
    return namesystem == owner;
  }

  /** GLOBAL lock precedes this monitor; no I/O or namespace lock acquisition here. */
  synchronized AutonomousReadProofReceiver.Pin prepareTail(long applied) throws IOException {
    requireCurrent();
    if (tailAnchor != null && !receiver.isWitnessCurrent(tailAnchor.getWitness())) {
      tailAnchor.close();
      tailAnchor = null;
    }
    if (tailAnchor == null || tailAnchor.getWitness().getTxId() != applied) {
      if (tailAnchor != null) {
        tailAnchor.close();
      }
      tailAnchor = receiver.pin(receiver.witnessFor(applied, 0, 0));
    }
    return receiver.pinLatest();
  }

  boolean hasConfirmedCut(long applied, long minimum) {
    return isCurrent() && receiver.witnessFor(applied, minimum, 0) != null;
  }

  synchronized boolean hasTailAnchor() {
    return tailAnchor != null && receiver.isWitnessCurrent(tailAnchor.getWitness());
  }

  synchronized boolean isTailCurrent(AutonomousReadProofReceiver.Pin target) {
    return isCurrent() && target != null && receiver.isWitnessCurrent(target.getWitness());
  }

  synchronized void appliedTail(AutonomousReadProofReceiver.Pin target) {
    if (tailAnchor != null) {
      tailAnchor.close();
    }
    tailAnchor = isTailCurrent(target) ? receiver.pin(target.getWitness()) : null;
  }

  synchronized void close() {
    closed = true;
    if (tailAnchor != null) {
      tailAnchor.close();
      tailAnchor = null;
    }
    receiver.invalidate();
  }

  AutonomousReadIsolationController getIsolationController() {
    return isolationController;
  }

  private void requireCurrent() throws StandbyException {
    if (!isCurrent()) {
      receiver.invalidate();
      throw new StandbyException("Autonomous view invalidated by NameNode lifecycle");
    }
  }
}
