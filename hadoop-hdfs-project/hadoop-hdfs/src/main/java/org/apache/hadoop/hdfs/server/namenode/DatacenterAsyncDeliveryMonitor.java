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
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;

/** Active-owned single bounded dispatcher; committed graph remains the durable queue. */
final class DatacenterAsyncDeliveryMonitor implements Runnable {
  static final String ENABLED_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_ENABLED;
  static final String PREFIX_ENABLED_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_PREFIX_ENABLED;
  static final String INTERVAL_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_INTERVAL_MS;
  static final String RPC_TIMEOUT_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_RPC_TIMEOUT_MS;
  static final String SCAN_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_SCAN_LIMIT;
  static final String RETRY_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_RETRY_MS;
  static final String MAX_RETRY_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_RETRY_MAX_MS;
  static final String ENTRIES_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_RETRY_ENTRIES;
  static final String BLOCK_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_MAX_BLOCK_BYTES;
  static final String RATE_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_ADMISSION_BYTES_PER_SECOND;
  private final int scanLimit;
  private final long maxBlock;
  private final long rate;
  private final int retry;
  private final int maxRetry;
  private final int retryEntries;
  private final AtomicLong attempts = new AtomicLong();
  private final AtomicLong completed = new AtomicLong();
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLong admittedBytes = new AtomicLong();
  private final AtomicLong deferredChecks = new AtomicLong();
  private final FSNamesystem ns;
  private final Configuration conf;
  private final boolean enabled;
  private final int interval;
  private final boolean prefixes;
  private volatile boolean stopping = true;
  private Thread worker;

  DatacenterAsyncDeliveryMonitor(FSNamesystem ns, Configuration original) throws IOException {
    this.ns = ns;
    conf = new Configuration(original);
    enabled = conf.getBoolean(DatacenterAsyncContract.ENABLED_KEY, false)
        && conf.getBoolean(ENABLED_KEY, true);
    prefixes = conf.getBoolean(PREFIX_ENABLED_KEY, false);
    interval = conf.getInt(INTERVAL_KEY, 1000);
    int timeout = conf.getInt(RPC_TIMEOUT_KEY, 30000);
    scanLimit = conf.getInt(SCAN_KEY, 32);
    retry = conf.getInt(RETRY_KEY, 1000);
    maxRetry = conf.getInt(MAX_RETRY_KEY, 10000);
    retryEntries = conf.getInt(ENTRIES_KEY, 256);
    maxBlock = conf.getLong(BLOCK_KEY, 0);
    rate = conf.getLong(RATE_KEY, 0);
    if (scanLimit < 1 || scanLimit > 1024 || retry < 10 || retry > 60000
        || maxRetry < retry || maxRetry > 60000 || retryEntries < 1 || retryEntries > 4096
        || maxBlock < 0 || rate < 0) {
      throw new IOException("Invalid async delivery scan/retry/admission policy");
    }
    if (interval < 10 || interval > 60000 || timeout <= 0 || timeout > 30000) {
      throw new IOException("Invalid native async delivery interval/RPC timeout");
    }
  }

  synchronized void start() throws IOException {
    if (!enabled) {
      return;
    }
    if (worker != null && worker.isAlive()) {
      throw new IOException("Previous native delivery dispatcher has not stopped");
    }
    stopping = false;
    worker = new Thread(this, "AsyncDelivery-NN");
    worker.setDaemon(true);
    worker.start();
  }

  void stop() {
    Thread previous;
    synchronized (this) {
      stopping = true;
      previous = worker;
      if (previous != null) {
        previous.interrupt();
      }
    }
    if (previous != null && !ns.hasWriteLock(
        org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL)) {
      try {
        // HAState may already hold the outer namespace lock. Never join under that lock.
        previous.join(5000);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  synchronized boolean isRunning() {
    return worker != null && worker.isAlive();
  }

  static String slot(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt a) {
    return a.getReservation().getFileId() + ":" + a.getBlock().getBlockId() + ":"
        + a.getBlock().getGenerationStamp() + ":"
        + a.getTargetIntent().getMembers().get(0).getDatacenter();
  }

  /** Volatile admission hints only. Logical bytes scheduled are not measured WAN traffic. */
  static final class Schedule {
    private final DatacenterAsyncReclamationMonitor.RetrySchedule retries;
    private final long maximumBlock;
    private final long bytesPerSecond;
    private long notBefore = Long.MIN_VALUE;
    Schedule(int initial, int maximum, int entries, long maxBlock, long rate) {
      retries = new DatacenterAsyncReclamationMonitor.RetrySchedule(initial, maximum, entries);
      maximumBlock = maxBlock;
      bytesPerSecond = rate;
    }
    boolean ready(String slot, long bytes, long now) {
      return bytes > 0 && (maximumBlock == 0 || bytes <= maximumBlock) && now >= notBefore
          && retries.ready(slot, now);
    }
    void admitted(long bytes, long now) {
      if (bytesPerSecond == 0) {
        return;
      }
      long delay;
      try {
        long whole = Math.multiplyExact(bytes / bytesPerSecond, 1000);
        long tail = (long) Math.ceil((bytes % bytesPerSecond) * 1000.0 / bytesPerSecond);
        delay = Math.addExact(whole, tail);
        notBefore = Math.addExact(now, delay);
      } catch (ArithmeticException overflow) {
        notBefore = Long.MAX_VALUE;
      }
    }
    void failed(String slot, long now) {
      retries.failed(slot, now);
    }
    void completed(String slot) {
      retries.completed(slot);
    }
  }

  java.util.Map<String, Object> status() {
    var result = new LinkedHashMap<String, Object>();
    result.put("workerRunning", isRunning());
    result.put("attempts", attempts.get());
    result.put("completedAttempts", completed.get());
    result.put("failedAttempts", failures.get());
    result.put("admittedLogicalBytes", admittedBytes.get());
    result.put("deferredCandidateChecks", deferredChecks.get());
    result.put("scanLimitPerKind", scanLimit);
    result.put("maxBlockBytes", maxBlock);
    result.put("admissionBytesPerSecond", rate);
    return result;
  }

  @Override
  public void run() {
    var schedule = new Schedule(retry, maxRetry, retryEntries, maxBlock, rate);
    boolean prefixFirst = true;
    boolean reported = false;
    while (!stopping) {
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt attempt = null;
      boolean choosePrefixFirst = prefixFirst;
      prefixFirst = !prefixFirst;
      try {
        var state = ns.getDatacenterAsyncNamespace();
        java.util.function.BiPredicate<String, Long> ready = (slot, bytes) -> {
          boolean allowed = schedule.ready(slot, bytes, Time.monotonicNow());
          if (!allowed) {
            deferredChecks.incrementAndGet();
          }
          return allowed;
        };
        attempt = prefixes && choosePrefixFirst ? state.nextPrefixDelivery(scanLimit, ready)
            : state.nextSealedDelivery(scanLimit, ready);
        if (attempt == null && prefixes) {
          attempt = !choosePrefixFirst ? state.nextPrefixDelivery(scanLimit, ready)
              : state.nextSealedDelivery(scanLimit, ready);
        }
        if (attempt != null && !stopping) {
          long bytes = attempt.getBlock().getNumBytes();
          schedule.admitted(bytes, Time.monotonicNow());
          admittedBytes.addAndGet(bytes);
          attempts.incrementAndGet();
          if (attempt.isSealedSource()) {
            state.dispatchSealedDelivery(attempt, conf);
          } else {
            state.dispatchPrefixDelivery(attempt, conf);
          }
          schedule.completed(slot(attempt));
          completed.incrementAndGet();
          reported = false;
        }
      } catch (IOException | RuntimeException unavailable) {
        if (stopping || Thread.currentThread().isInterrupted()) {
          break;
        }
        if (attempt != null) {
          schedule.failed(slot(attempt), Time.monotonicNow());
          failures.incrementAndGet();
        }
        if (!reported) {
          FSNamesystem.LOG.info("Native async delivery awaits retry: {}",
              unavailable.getClass().getSimpleName());
          reported = true;
        }
      }
      try {
        Thread.sleep(interval); // A failed slot no longer slows unrelated jobs globally.
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }
}
