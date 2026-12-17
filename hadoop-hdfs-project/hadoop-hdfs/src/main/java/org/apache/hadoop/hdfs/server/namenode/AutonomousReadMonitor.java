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

import java.io.Closeable;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;

/** Explicit internal monitor;no daemon starts from an ordinary/default-off data RPC. */
@InterfaceAudience.Private
final class AutonomousReadMonitor implements Closeable {
  private final ReadOnlyJournalProbes journal;
  private final AutonomousReadView view;
  private final AutonomousReadAuthorityClient authority;
  private final ScheduledExecutorService executor;
  private final AtomicBoolean closed = new AtomicBoolean();
  private final int journalTimeoutMs;
  private final long recoveryBudgetMs;
  private volatile ScheduledFuture<?> future;
  private volatile IOException lastFailure;

  AutonomousReadMonitor(AutonomousReadView view, AutonomousReadAuthorityClient authority,
      ReadOnlyJournalProbes journal, long intervalMs, int journalTimeoutMs, long recoveryBudgetMs) {
    if (intervalMs <= 0 || journalTimeoutMs <= 0 || recoveryBudgetMs <= 0) {
      throw new IllegalArgumentException("Monitor intervals and budgets must be positive");
    }
    this.journal = Objects.requireNonNull(journal);
    this.view = view;
    this.authority = authority;
    this.journalTimeoutMs = journalTimeoutMs;
    this.recoveryBudgetMs = recoveryBudgetMs;
    executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
      Thread thread = new Thread(runnable, "AutonomousReadMonitor");
      thread.setDaemon(true);
      return thread;
    });
    future = executor.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs,
        TimeUnit.MILLISECONDS);
    if (closed.get()) {
      future.cancel(true);
    }
  }

  private void tick() {
    if (closed.get()) {
      return;
    }
    try {
      if (!view.isCurrent()) {
        close();
        return;
      }
      authority.probe(view, 0, journalTimeoutMs, journal);
      if (view.getIsolationController().snapshot().getIsolation()
          == AutonomousReadAdmission.Isolation.RECOVERING) {
        authority.recover(view, 0, recoveryBudgetMs);
      }
      lastFailure = null;
    } catch (IOException | RuntimeException failure) {
      lastFailure = failure instanceof IOException ? (IOException) failure
          : new IOException("Autonomous monitor round failed", failure);
      if (!view.isCurrent()) {
        try {
          close();
        } catch (IOException closeFailure) {
          lastFailure.addSuppressed(closeFailure);
        }
      }
    }
  }

  IOException getLastFailure() {
    return lastFailure;
  }

  @Override
  public void close() throws IOException {
    if (closed.compareAndSet(false, true)) {
      view.close();
      ScheduledFuture<?> scheduled = future;
      if (scheduled != null) {
        scheduled.cancel(true);
      }
      executor.shutdownNow();
      try {
        authority.close();
      } finally {
        journal.close();
      }
    }
  }
}
