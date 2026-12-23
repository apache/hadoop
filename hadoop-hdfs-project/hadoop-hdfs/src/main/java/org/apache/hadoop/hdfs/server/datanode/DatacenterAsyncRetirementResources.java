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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.util.Time;

/** Shared per-DN retirement read admission/rate. This context never grants storage authority. */
public final class DatacenterAsyncRetirementResources {
  static final String PREFIX = "dfs.datanode.datacenter.async.retirement.";
  static final String CONCURRENT_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_RETIREMENT_MAX_CONCURRENT_RPCS;
  static final String RATE_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_RETIREMENT_READ_BYTES_PER_SECOND;
  static final String BUDGET_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_RETIREMENT_MAX_READ_BYTES_PER_RPC;
  private static final ThreadLocal<Scope> CURRENT = new ThreadLocal<>();
  private final Semaphore permits;
  private final int maximum;
  private final long rate;
  private final long budget;
  private final Clock clock;
  private long nextRead;
  private final AtomicLong admitted = new AtomicLong();
  private final AtomicLong busy = new AtomicLong();
  private final AtomicLong rejected = new AtomicLong();
  private final AtomicLong readBytes = new AtomicLong();
  private final AtomicLong waitNanos = new AtomicLong();
  private final AtomicLong succeeded = new AtomicLong();

  interface Clock {
    long wall();
    long nano();
    void sleep(long nanos) throws InterruptedException;
  }
  private static final Clock SYSTEM = new Clock() {
    public long wall() {
      return Time.now();
    }
    public long nano() {
      return Time.monotonicNowNanos();
    }
    public void sleep(long nanos) throws InterruptedException {
      TimeUnit.NANOSECONDS.sleep(nanos);
    }
  };
  @FunctionalInterface
  interface Call {
    byte[] run() throws IOException;
  }

  DatacenterAsyncRetirementResources(Configuration conf) {
    this(conf, SYSTEM);
  }
  DatacenterAsyncRetirementResources(Configuration conf, Clock clock) {
    maximum = conf.getInt(CONCURRENT_KEY, 1);
    rate = conf.getLong(RATE_KEY, 0);
    budget = conf.getLong(BUDGET_KEY, 0);
    if (maximum < 1 || maximum > 64 || rate < 0 || budget < 0) {
      throw new IllegalArgumentException("Invalid retirement concurrent/read rate/budget limits");
    }
    permits = new Semaphore(maximum);
    this.clock = clock;
    nextRead = clock.nano();
  }

  byte[] execute(byte[] proof, Call work) throws IOException {
    // Decoding is bounded but not authentication. The controller still verifies MAC/scope.
    return execute(DatacenterAsyncProof.fromBytes(proof).getExpiresAt(), work);
  }
  byte[] execute(long expires, Call work) throws IOException {
    if (CURRENT.get() != null) {
      throw new IOException("Nested retirement resource context");
    }
    if (!permits.tryAcquire()) {
      busy.incrementAndGet();
      throw new IOException("Retirement resource capacity busy; retry later");
    }
    admitted.incrementAndGet();
    var scope = new Scope(Math.min(expires, clock.wall() + 30000));
    CURRENT.set(scope);
    try {
      scope.check();
      byte[] result = work.run();
      scope.check();
      succeeded.incrementAndGet();
      return result;
    } finally {
      CURRENT.remove();
      permits.release();
    }
  }

  private final class Scope {
    private final long deadline;
    private final long monotonicDeadline;
    private long consumed;
    private Scope(long deadline) {
      this.deadline = deadline;
      monotonicDeadline = clock.nano() + TimeUnit.MILLISECONDS.toNanos(
          Math.max(0, deadline - clock.wall()));
    }
    private void check() throws IOException {
      if (Thread.currentThread().isInterrupted() || clock.wall() >= deadline
          || clock.nano() >= monotonicDeadline) {
        rejected.incrementAndGet();
        throw new InterruptedIOException("Retirement resource deadline expired or interrupted");
      }
    }
    private void charge(long bytes) throws IOException {
      check();
      readBytes.addAndGet(bytes);
      try {
        consumed = Math.addExact(consumed, bytes);
      } catch (ArithmeticException overflow) {
        throw new IOException("Retirement read-byte counter overflow", overflow);
      }
      if (budget > 0 && consumed > budget) {
        rejected.incrementAndGet();
        throw new IOException("Retirement per-RPC read-byte budget exhausted");
      }
      if (rate == 0) {
        return;
      }
      long finish;
      synchronized (DatacenterAsyncRetirementResources.this) {
        long now = clock.nano();
        long duration = Math.max(1, (bytes * 1000000000L - 1) / rate + 1);
        finish = Math.max(now, nextRead) + duration;
        long remaining = Math.min(monotonicDeadline - now,
            TimeUnit.MILLISECONDS.toNanos(Math.max(0, deadline - clock.wall())));
        if (finish - now >= remaining) {
          rejected.incrementAndGet();
          throw new IOException("Retirement read rate cannot meet proof deadline");
        }
        nextRead = finish;
      }
      while (clock.nano() < finish) {
        check();
        long pause = Math.min(TimeUnit.MILLISECONDS.toNanos(50), finish - clock.nano());
        if (pause <= 0) {
          break;
        }
        long before = clock.nano();
        try {
          clock.sleep(pause);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Retirement read throttle interrupted");
        } finally {
          waitNanos.addAndGet(Math.max(0, clock.nano() - before));
        }
      }
      check();
    }
  }

  /** Charge actual bulk reads, including repeated DATA/META passes; no-op outside scoped RPCs. */
  public static void charge(long bytes) throws IOException {
    var scope = CURRENT.get();
    if (scope != null && bytes > 0) {
      if (bytes > 64 * 1024) {
        throw new IOException("Retirement read exceeds bounded accounting chunk");
      }
      scope.charge(bytes);
    }
  }
  public static InputStream track(InputStream stream) {
    if (CURRENT.get() == null) {
      return stream;
    }
    return new FilterInputStream(stream) {
      @Override
      public int read() throws IOException {
        int value = in.read();
        if (value >= 0) {
          charge(1);
        }
        return value;
      }
      @Override
      public int read(byte[] bytes, int offset, int length) throws IOException {
        int count = in.read(bytes, offset, Math.min(length, 64 * 1024));
        charge(count);
        return count;
      }
    };
  }

  Map<String, Object> status() {
    var result = new LinkedHashMap<String, Object>();
    result.put("activeRpcs", maximum - permits.availablePermits());
    result.put("maxConcurrentRpcs", maximum);
    result.put("readBytesPerSecond", rate);
    result.put("maxReadBytesPerRpc", budget);
    result.put("admitted", admitted.get());
    result.put("busyRejected", busy.get());
    result.put("budgetOrDeadlineRejected", rejected.get());
    result.put("readBytes", readBytes.get());
    result.put("throttleWaitNanos", waitNanos.get());
    result.put("succeeded", succeeded.get());
    return result;
  }
}
