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
import java.util.Collection;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.util.RwLockMode;

/** Node-owned exact-cut preparation. No client boundary or authorization enters here. */
@InterfaceAudience.Private
public final class AutonomousReadTailPlan implements Closeable {
  private final FSNamesystem namesystem;
  private final AutonomousReadView view;
  private final AutonomousReadProofReceiver.Pin target;
  private final long base;
  private final int maxTransactions;
  private final int maxBytes;
  private final int maxOpBytes;
  private final long budgetMs;
  private AutonomousReadEditBatch batch;

  private AutonomousReadTailPlan(FSNamesystem namesystem, AutonomousReadView view,
      AutonomousReadProofReceiver.Pin target, long base, Configuration conf) {
    this.namesystem = namesystem;
    this.view = view;
    this.target = target;
    this.base = base;
    maxTransactions = conf.getInt(
        DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_TRANSACTIONS, 10000);
    maxBytes = conf.getInt(
        DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_BYTES, 16 * 1024 * 1024);
    maxOpBytes = conf.getInt(
        DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_OPERATION_BYTES, 1024 * 1024);
    budgetMs = conf.getLong(
        DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_TAILER_PREPARATION_BUDGET_MS, 5000);
    if (maxTransactions <= 0 || maxBytes <= 0 || maxOpBytes <= 0
        || maxOpBytes > maxBytes || budgetMs <= 0) {
      throw new IllegalArgumentException("Invalid autonomous tail preparation limits");
    }
  }

  /** Capture the target BEFORE selecting journals. Null means ordinary tailing. */
  public static AutonomousReadTailPlan begin(FSNamesystem namesystem, Configuration conf,
      long base) throws IOException, InterruptedException {
    if (!namesystem.areAutonomousReadSessionsEnabled()) {
      return null;
    }
    namesystem.readLockInterruptibly(RwLockMode.GLOBAL);
    try {
      AutonomousReadView view = namesystem.getAutonomousReadNodeService().getCurrentView();
      if (view == null || !view.isCurrent()) {
        return null;
      }
      AutonomousReadProofReceiver.Pin target = null;
      boolean success = false;
      try {
        if (namesystem.getFSImage().getLastAppliedTxId() == base) {
          target = view.prepareTail(base);
        }
        if (target == null && !view.hasTailAnchor()) {
          return null;
        }
        AutonomousReadTailPlan plan = new AutonomousReadTailPlan(
            namesystem, view, target, base, conf);
        // A too-large backlog must not permanently strand a healthy standby.
        // Revoke this view before ordinary catch-up; no older session survives.
        if (target != null && target.getWitness().getTxId() - base > plan.maxTransactions) {
          view.close();
          return null;
        }
        if (target != null && target.getWitness().getTxId() == base) {
          view.appliedTail(target);
        }
        success = true;
        return plan;
      } finally {
        if (!success && target != null) {
          target.close();
        }
      }
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "prepareAutonomousTail");
    }
  }

  public boolean needsEdits() {
    return target != null && target.getWitness().getTxId() > base && view.isTailCurrent(target);
  }

  /** Takes ownership of every selected source, including unused streams. */
  public Collection<EditLogInputStream> prefetch(Collection<EditLogInputStream> sources)
      throws IOException {
    if (batch != null || !needsEdits()) {
      FSEditLog.closeAllStreams(sources);
      throw new IOException("Autonomous tail plan no longer usable");
    }
    try {
      batch = AutonomousReadEditBatch.fetch(sources, base, target.getWitness().getTxId(),
          maxTransactions, maxBytes, maxOpBytes, budgetMs);
    } catch (AutonomousReadEditBatch.CapacityException oversized) {
      view.close();
      throw oversized;
    }
    return batch.claimStreams();
  }

  /** Caller holds GLOBAL write lock continuously through replay and completion. */
  public boolean canApply(long currentApplied) {
    return namesystem.hasWriteLock(RwLockMode.GLOBAL) && batch != null
        && currentApplied == base && view.isTailCurrent(target);
  }

  public long getTransactionCount() {
    return batch == null ? 0 : batch.getTransactionCount();
  }

  public void applied(long currentApplied) {
    if (namesystem.hasWriteLock(RwLockMode.GLOBAL) && batch != null
        && currentApplied == batch.getTargetTxId() && view.isTailCurrent(target)) {
      view.appliedTail(target);
    }
  }

  @Override
  public void close() {
    if (batch != null) {
      batch.close();
    }
    if (target != null) {
      target.close();
    }
  }
}
