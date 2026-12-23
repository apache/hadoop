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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.util.Time;

/** Serial active-owned cleanup worker; committed FINISH/completion records own progress. */
final class DatacenterAsyncReclamationMonitor implements Runnable {
  static final String DISPATCH_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_ENABLED;
  static final String ENABLED_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_AUTOMATIC_ENABLED;
  static final String BLOCK_RELEASE_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_BLOCK_RELEASE_ENABLED;
  static final String INTERVAL_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_INTERVAL_MS;
  static final String SCAN_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_SCAN_LIMIT;
  static final String RETRY_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_MS;
  static final String MAX_RETRY_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_MAX_MS;
  static final String ENTRIES_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_ENTRIES;
  static final String BLOCK_BYTES_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_RECLAMATION_MAX_BLOCK_BYTES;
  private final FSNamesystem ns;
  private final Configuration conf;
  private final boolean retirementEnabled;
  private final boolean blockReleaseEnabled;
  private final int interval;
  private final int scanLimit;
  private final int retryDelay;
  private final int maxRetry;
  private final int retryEntries;
  private final long maxBlockBytes;
  private final AtomicLong attempts = new AtomicLong();
  private final AtomicLong completed = new AtomicLong();
  private final AtomicLong failures = new AtomicLong();
  private volatile boolean stopping = true;
  private Thread worker;

  DatacenterAsyncReclamationMonitor(FSNamesystem ns, Configuration original) throws IOException {
    this.ns = ns;
    conf = new Configuration(original);
    boolean asyncEnabled = conf.getBoolean(DatacenterAsyncContract.ENABLED_KEY, false);
    retirementEnabled = asyncEnabled && conf.getBoolean(DISPATCH_KEY, false)
        && conf.getBoolean(ENABLED_KEY, false);
    blockReleaseEnabled = asyncEnabled && conf.getBoolean(BLOCK_RELEASE_KEY, false);
    interval = conf.getInt(INTERVAL_KEY, 1000);
    scanLimit = conf.getInt(SCAN_KEY, 32);
    retryDelay = conf.getInt(RETRY_KEY, 1000);
    maxRetry = conf.getInt(MAX_RETRY_KEY, 60000);
    retryEntries = conf.getInt(ENTRIES_KEY, 256);
    maxBlockBytes = conf.getLong(BLOCK_BYTES_KEY, 0);
    if (interval < 10 || interval > 60000 || scanLimit < 1 || scanLimit > 1024
        || retryDelay < 10 || retryDelay > 60000 || maxRetry < retryDelay || maxRetry > 60000
        || retryEntries < 1 || retryEntries > 4096 || maxBlockBytes < 0) {
      throw new IOException("Invalid async reclamation interval/scan/retry/block-size bounds");
    }
  }

  /** Bounded volatile scheduling hints only. Eviction never discards a durable cleanup job. */
  static final class RetrySchedule {
    private static final class Retry {
      private final long due;
      private final int delay;
      private Retry(long due, int delay) {
        this.due = due;
        this.delay = delay;
      }
    }
    private final LinkedHashMap<String, Retry> retries = new LinkedHashMap<>();
    private final int initial;
    private final int maximum;
    private final int capacity;
    RetrySchedule(int initial, int maximum, int capacity) {
      this.initial = initial;
      this.maximum = maximum;
      this.capacity = capacity;
    }
    boolean ready(String operation, long now) {
      var entry = retries.get(operation);
      return entry == null || now >= entry.due;
    }
    void failed(String operation, long now) {
      var previous = retries.get(operation);
      int delay = previous == null ? initial : Math.min(maximum, previous.delay * 2);
      long due;
      try {
        due = Math.addExact(now, delay);
      } catch (ArithmeticException overflow) {
        due = Long.MAX_VALUE;
      }
      retries.put(operation, new Retry(due, delay));
      if (retries.size() > capacity) {
        retries.remove(retries.keySet().iterator().next());
      }
    }
    void completed(String operation) {
      retries.remove(operation);
    }
    int size() {
      return retries.size();
    }
  }

  synchronized void start() throws IOException {
    if (!retirementEnabled && !blockReleaseEnabled) {
      return;
    }
    if (worker != null && worker.isAlive()) {
      throw new IOException("Previous async reclamation worker has not stopped");
    }
    stopping = false;
    worker = new Thread(this, "AsyncReclamation-NN");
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
    if (previous != null && !ns.hasWriteLock(RwLockMode.GLOBAL)) {
      try {
        previous.join(5000);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  synchronized boolean isRunning() {
    return worker != null && worker.isAlive();
  }
  long attempts() {
    return attempts.get();
  }
  long completed() {
    return completed.get();
  }
  long failures() {
    return failures.get();
  }

  @Override
  public void run() {
    var cursor = new DatacenterAsyncNamespace.ReclamationCursor();
    var retries = new RetrySchedule(retryDelay, maxRetry, retryEntries);
    var releaseCursor = new DatacenterAsyncNamespace.ReclamationCursor();
    var releaseRetries = new RetrySchedule(retryDelay, maxRetry, retryEntries);
    boolean reported = false;
    while (!stopping) {
      try {
        var state = ns.getDatacenterAsyncNamespace();
        long now = Time.monotonicNow();
        if (blockReleaseEnabled) {
          runBlockRelease(state, releaseCursor, releaseRetries, now);
        }
        var job = retirementEnabled ? state.nextReclamation(cursor, scanLimit, maxBlockBytes,
            operation -> retries.ready(operation, now)) : null;
        if (job != null) {
          attempts.incrementAndGet();
          try {
            state.dispatchReclamation(job, conf);
            retries.completed(job.getOperationId());
            completed.incrementAndGet();
            reported = false;
          } catch (IOException | RuntimeException unavailable) {
            retries.failed(job.getOperationId(), Time.monotonicNow());
            failures.incrementAndGet();
            throw unavailable;
          }
        }
      } catch (IOException | RuntimeException unavailable) {
        if (stopping || Thread.currentThread().isInterrupted()) {
          break;
        }
        if (!reported) {
          FSNamesystem.LOG.info("Async reclamation awaits retry: {}",
              unavailable.getClass().getSimpleName());
          reported = true;
        }
      }
      try {
        Thread.sleep(interval);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }

  private void runBlockRelease(DatacenterAsyncNamespace state,
      DatacenterAsyncNamespace.ReclamationCursor cursor, RetrySchedule retries, long now)
      throws IOException {
    var job = state.nextBlockReleaseJob(cursor, scanLimit, maxBlockBytes,
        key -> retries.ready(key, now));
    if (job != null) {
      try {
        state.dispatchBlockRelease(job, conf);
        retries.completed(job.key());
      } catch (IOException | RuntimeException unavailable) {
        retries.failed(job.key(), Time.monotonicNow());
        FSNamesystem.LOG.debug("Protected block release awaits retry", unavailable);
      }
    }
  }
}
