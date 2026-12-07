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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.util.RwLockMode;

/** Independent active-owned worker; one job per tick, durable native records own all progress. */
final class DatacenterAsyncRetirementMonitor implements Runnable {
  static final String ENABLED_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_ENABLED;
  static final String INTERVAL_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_INTERVAL_MS;
  static final String SCAN_LIMIT_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_RETIREMENT_SCAN_LIMIT;
  private final FSNamesystem ns;
  private final Configuration conf;
  private final boolean enabled;
  private final int interval;
  private final int scanLimit;
  private volatile boolean stopping = true;
  private Thread worker;

  DatacenterAsyncRetirementMonitor(FSNamesystem ns, Configuration original) throws IOException {
    this.ns = ns;
    conf = new Configuration(original);
    enabled = conf.getBoolean(DatacenterAsyncContract.ENABLED_KEY, false)
        && conf.getBoolean(ENABLED_KEY, false);
    interval = conf.getInt(INTERVAL_KEY, 1000);
    scanLimit = conf.getInt(SCAN_LIMIT_KEY, 32);
    if (interval < 10 || interval > 60000 || scanLimit <= 0 || scanLimit > 1024) {
      throw new IOException("Invalid native retirement interval/scan limit");
    }
  }

  synchronized void start() throws IOException {
    if (!enabled) {
      return;
    }
    if (worker != null && worker.isAlive()) {
      throw new IOException("Previous native retirement worker has not stopped");
    }
    stopping = false;
    worker = new Thread(this, "AsyncRetirement-NN");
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

  @Override
  public void run() {
    var cursor = new DatacenterAsyncNamespace.RetirementCursor();
    boolean reported = false;
    while (!stopping) {
      try {
        ns.getDatacenterAsyncNamespace().runRetirementPass(cursor, scanLimit, conf);
        reported = false;
      } catch (IOException | RuntimeException unavailable) {
        if (stopping || Thread.currentThread().isInterrupted()) {
          break;
        }
        if (!reported) {
          FSNamesystem.LOG.info("Native async retirement awaits retry: {}",
              unavailable.getClass().getSimpleName());
          reported = true;
        }
        // The fair cursor already advanced: a failed job does not monopolize selection.
      }
      try {
        Thread.sleep(interval);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }
}
