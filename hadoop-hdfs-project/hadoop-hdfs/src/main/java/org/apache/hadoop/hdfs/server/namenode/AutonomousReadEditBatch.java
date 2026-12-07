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
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.LongSupplier;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.util.Time;

/**
 * Complete, bounded journal range prepared before taking the namespace lock.
 * Native decoding verifies checksums; each reused operation is serialized at once
 * with its original layout version. No journal I/O remains during replay.
 * Limits cover encoded payload; native decoding also has a per-operation cap.
 * Time checks are cooperative, not a replacement for journal transport timeouts.
 */
final class AutonomousReadEditBatch implements Closeable {
  static final class CapacityException extends IOException {
    private static final long serialVersionUID = 1L;

    private CapacityException(String message) {
      super(message);
    }
  }

  private final List<EditLogInputStream> streams = new ArrayList<>();
  private final long baseTxId;
  private final long targetTxId;
  private boolean closed;
  private boolean claimed;

  private AutonomousReadEditBatch(long baseTxId, long targetTxId) {
    this.baseTxId = baseTxId;
    this.targetTxId = targetTxId;
  }

  static AutonomousReadEditBatch fetch(Collection<EditLogInputStream> sources,
      long base, long target, int maxTransactions, int maxBytes, int maxOpBytes,
      long budgetMs) throws IOException {
    return fetch(sources, base, target, maxTransactions, maxBytes, maxOpBytes,
        budgetMs, Time::monotonicNow);
  }

  @SuppressWarnings("checkstyle:ParameterNumber") // Clock seam for deadline controls.
  static AutonomousReadEditBatch fetch(Collection<EditLogInputStream> sources,
      long base, long target, int maxTransactions, int maxBytes, int maxOpBytes,
      long budgetMs, LongSupplier clock) throws IOException {
    AutonomousReadEditBatch batch = new AutonomousReadEditBatch(base, target);
    boolean success = false;
    try {
      if (base < 0 || target <= base || target == Long.MAX_VALUE
          || target - base > maxTransactions
          || maxTransactions <= 0 || maxBytes <= 0 || maxOpBytes <= 0
          || maxOpBytes > maxBytes || budgetMs <= 0) {
        throw new IOException("Invalid or oversized autonomous edit range");
      }
      long started = clock.getAsLong();
      long next = base + 1;
      int total = 0;
      for (EditLogInputStream source : sources) {
        checkBudget(clock, started, budgetMs);
        if (next > target) {
          break;
        }
        int version = source.getVersion(true);
        if (version < NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION
            || !NameNodeLayoutVersion.supports(
                NameNodeLayoutVersion.Feature.EDITLOG_LENGTH, version)) {
          throw new IOException("Unsupported layout for autonomous edit buffering");
        }
        source.setMaxOpSize(maxOpBytes);
        DataOutputBuffer output = new DataOutputBuffer();
        long first = next;
        try {
          FSEditLogOp.Writer writer = new FSEditLogOp.Writer(output);
          while (next <= target) {
            checkBudget(clock, started, budgetMs);
            FSEditLogOp op = source.readOp();
            checkBudget(clock, started, budgetMs);
            if (op == null) {
              break;
            }
            if (op.getTransactionId() != next) {
              throw new IOException("Non-contiguous autonomous edit range");
            }
            int before = output.getLength();
            writer.writeOp(op, version);
            int size = output.getLength() - before;
            if (size > maxOpBytes || output.getLength() > maxBytes - total) {
              throw new CapacityException("Autonomous edit buffer limit exceeded");
            }
            next++;
          }
          if (next != first) {
            byte[] bytes = Arrays.copyOf(output.getData(), output.getLength());
            total += bytes.length;
            batch.streams.add(new MemoryStream(bytes, version, first, next - 1));
          }
        } finally {
          Arrays.fill(output.getData(), (byte) 0);
          output.close();
        }
      }
      if (next <= target) {
        throw new IOException("Autonomous edit range is not completely available");
      }
      checkBudget(clock, started, budgetMs);
      success = true;
      return batch;
    } finally {
      FSEditLog.closeAllStreams(sources);
      if (!success) {
        batch.close();
      }
    }
  }

  private static void checkBudget(LongSupplier clock, long started, long budget)
      throws IOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("Interrupted preparing autonomous edits");
    }
    long now = clock.getAsLong();
    if (now < started || now - started < 0 || now - started >= budget) {
      throw new IOException("Autonomous edit preparation budget exhausted");
    }
  }

  long getBaseTxId() {
    return baseTxId;
  }

  long getTargetTxId() {
    return targetTxId;
  }

  long getTransactionCount() {
    return targetTxId - baseTxId;
  }

  Collection<EditLogInputStream> claimStreams() throws IOException {
    if (closed || claimed) {
      throw new IOException("Autonomous edit batch already consumed or closed");
    }
    claimed = true;
    return Collections.unmodifiableList(new ArrayList<EditLogInputStream>(streams));
  }

  @Override
  public void close() {
    if (!closed) {
      closed = true;
      FSEditLog.closeAllStreams(streams);
      streams.clear();
    }
  }

  private static final class MemoryStream extends EditLogBackupInputStream {
    private final byte[] bytes;
    private final long first;
    private final long last;
    private boolean closed;

    private MemoryStream(byte[] bytes, int version, long first, long last)
        throws IOException {
      super("autonomous-buffer");
      this.bytes = bytes;
      this.first = first;
      this.last = last;
      setBytes(bytes, version);
      setMaxOpSize(bytes.length);
    }

    @Override
    public long getFirstTxId() {
      return first;
    }

    @Override
    public long getLastTxId() {
      return last;
    }

    @Override
    public boolean isInProgress() {
      return false;
    }

    @Override
    public void close() throws IOException {
      if (!closed) {
        closed = true;
        try {
          super.close();
        } finally {
          Arrays.fill(bytes, (byte) 0);
        }
      }
    }
  }
}
