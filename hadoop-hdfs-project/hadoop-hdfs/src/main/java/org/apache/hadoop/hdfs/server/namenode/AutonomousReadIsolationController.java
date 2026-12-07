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

import java.util.Objects;
import java.util.function.LongSupplier;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.util.Time;

/**
 * Conservative local read-mode controller, not a partition or writer-lease oracle.
 * Inputs must come from complete server-owned probe rounds, never client failures.
 * QJM/ZKFC/fencing authority is neither acquired nor changed here.
 */
@InterfaceAudience.Private
final class AutonomousReadIsolationController {
  enum Reachability {
    AVAILABLE, UNAVAILABLE, UNKNOWN
  }

  enum Outcome {
    APPLIED, FOREIGN_ROUND, OLD_ROUND, EXPIRED_ROUND, INVALID_CLOCK
  }

  static final class Settings {
    private final boolean allowIsolatedReads;
    private final int minimumFailedRounds;
    private final long minimumIsolationMs;
    private final long maximumObservationAgeMs;

    Settings(boolean allowIsolatedReads, int minimumFailedRounds, long minimumIsolationMs,
        long maximumObservationAgeMs) {
      if (minimumFailedRounds < 2 || minimumIsolationMs <= 0 || maximumObservationAgeMs <= 0) {
        throw new IllegalArgumentException("Isolation needs multiple rounds and positive bounds");
      }
      this.allowIsolatedReads = allowIsolatedReads;
      this.minimumFailedRounds = minimumFailedRounds;
      this.minimumIsolationMs = minimumIsolationMs;
      this.maximumObservationAgeMs = maximumObservationAgeMs;
    }
  }

  static final class Round {
    private final AutonomousReadIsolationController owner;
    private final long sequence;
    private final long startedAtMs;

    private Round(AutonomousReadIsolationController owner, long sequence, long startedAtMs) {
      this.owner = owner;
      this.sequence = sequence;
      this.startedAtMs = startedAtMs;
    }
  }

  static final class Snapshot {
    private final AutonomousReadAdmission.Isolation isolation;
    private final Object revision;

    private Snapshot(AutonomousReadAdmission.Isolation isolation, Object revision) {
      this.isolation = isolation;
      this.revision = revision;
    }

    AutonomousReadAdmission.Isolation getIsolation() {
      return isolation;
    }
  }

  /** Completion is a trusted callback after a fresh strict barrier and catchup. */
  static final class Recovery {
    private final AutonomousReadIsolationController owner;
    private final long observation;
    private final Object revision;

    private Recovery(AutonomousReadIsolationController owner) {
      this.owner = owner;
      this.observation = owner.completedSequence;
      this.revision = owner.revision;
    }
  }

  private final Settings settings;
  private final LongSupplier clock;
  private AutonomousReadAdmission.Isolation state = AutonomousReadAdmission.Isolation.NORMAL;
  private Object revision = new Object();
  private long sequence;
  private long completedSequence;
  private long lastCompletedAtMs;
  private long lastStartedAtMs;
  private long firstFailureAtMs;
  private int failedRounds;
  private boolean observed;
  private boolean healthy;

  AutonomousReadIsolationController(Settings settings) {
    this(settings, Time::monotonicNow);
  }

  AutonomousReadIsolationController(Settings settings, LongSupplier clock) {
    this.settings = Objects.requireNonNull(settings);
    this.clock = Objects.requireNonNull(clock);
  }

  synchronized Round beginRound() {
    sequence = Math.incrementExact(sequence);
    return new Round(this, sequence, clock.getAsLong());
  }

  /** Journal status describes reachability of its configured quorum, not ownership. */
  synchronized Outcome completeRound(Round round, Reachability active, Reachability journals) {
    if (round == null || round.owner != this) {
      return Outcome.FOREIGN_ROUND;
    }
    if (round.sequence <= completedSequence) {
      return Outcome.OLD_ROUND;
    }
    long now = clock.getAsLong();
    long requestAge = elapsed(now, round.startedAtMs);
    long gap = observed ? elapsed(now, lastCompletedAtMs) : 0;
    if (requestAge < 0 || gap < 0) {
      recover();
      return Outcome.INVALID_CLOCK;
    }
    completedSequence = round.sequence;
    if (requestAge > settings.maximumObservationAgeMs) {
      unavailable();
      return Outcome.EXPIRED_ROUND;
    }
    if (gap > settings.maximumObservationAgeMs) {
      failedRounds = 0;
    }
    observed = true;
    lastStartedAtMs = round.startedAtMs;
    lastCompletedAtMs = now;
    healthy = active == Reachability.AVAILABLE && journals == Reachability.AVAILABLE;
    if (active == Reachability.AVAILABLE || journals == Reachability.AVAILABLE) {
      failedRounds = 0;
      boolean fullyReachable = healthy;
      if (state != AutonomousReadAdmission.Isolation.NORMAL) {
        recover();
      }
      healthy = fullyReachable;
      return Outcome.APPLIED;
    }
    if (state == AutonomousReadAdmission.Isolation.RECOVERING) {
      healthy = false;
      return Outcome.APPLIED;
    }
    if (active != Reachability.UNAVAILABLE || journals != Reachability.UNAVAILABLE) {
      unavailable();
      return Outcome.APPLIED;
    }
    if (failedRounds == 0) {
      firstFailureAtMs = now;
    }
    if (failedRounds < settings.minimumFailedRounds) {
      failedRounds++;
    }
    long duration = elapsed(now, firstFailureAtMs);
    if (duration < 0) {
      recover();
      return Outcome.INVALID_CLOCK;
    }
    boolean admitted = settings.allowIsolatedReads
        && failedRounds >= settings.minimumFailedRounds && duration >= settings.minimumIsolationMs;
    transition(admitted ? AutonomousReadAdmission.Isolation.ADMITTED
        : AutonomousReadAdmission.Isolation.AUTHORITY_UNAVAILABLE);
    return Outcome.APPLIED;
  }

  synchronized Snapshot snapshot() {
    long age = observed ? elapsed(clock.getAsLong(), lastStartedAtMs) : 0;
    if (observed && age < 0) {
      recover();
    } else if (observed && age > settings.maximumObservationAgeMs) {
      unavailable();
    }
    return new Snapshot(state, revision);
  }

  synchronized boolean isCurrent(Snapshot snapshot) {
    Snapshot current = snapshot();
    return snapshot != null && snapshot.revision == current.revision;
  }

  synchronized Recovery beginRecoveryBarrier() {
    snapshot();
    if (state != AutonomousReadAdmission.Isolation.RECOVERING || !healthy) {
      throw new IllegalStateException("Recovery requires fresh active and quorum reachability");
    }
    return new Recovery(this);
  }

  synchronized boolean completeRecoveryBarrier(Recovery recovery) {
    snapshot();
    if (recovery == null || recovery.owner != this || recovery.revision != revision
        || recovery.observation != completedSequence || !healthy
        || state != AutonomousReadAdmission.Isolation.RECOVERING) {
      return false;
    }
    transition(AutonomousReadAdmission.Isolation.NORMAL);
    failedRounds = 0;
    return true;
  }

  private void recover() {
    healthy = false;
    failedRounds = 0;
    transition(AutonomousReadAdmission.Isolation.RECOVERING);
  }

  private void unavailable() {
    healthy = false;
    failedRounds = 0;
    if (state != AutonomousReadAdmission.Isolation.RECOVERING) {
      transition(AutonomousReadAdmission.Isolation.AUTHORITY_UNAVAILABLE);
    }
  }

  private void transition(AutonomousReadAdmission.Isolation next) {
    if (state != next) {
      state = next;
      revision = new Object();
    }
  }

  private static long elapsed(long now, long then) {
    try {
      return Math.subtractExact(now, then);
    } catch (ArithmeticException overflow) {
      return -1;
    }
  }
}
