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
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.security.UserGroupInformation;

/** Node-owned monitor resources;native HA callbacks never perform transport cleanup. */
@InterfaceAudience.Private
final class AutonomousReadNodeService {
  static final String PREFIX = "dfs.namenode.autonomous.reads.monitor.";
  static final String ENABLED_KEY = DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_ENABLED;

  static final class Options {
    private final long intervalMs;
    private final int rpcTimeoutMs;
    private final int journalBudgetMs;
    private final long recoveryBudgetMs;
    private final long proofMaxAgeMs;
    private final AutonomousReadIsolationController.Settings isolation;

    private Options(Configuration conf) {
      intervalMs = conf.getLong(
          DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_INTERVAL_MS, 1000);
      rpcTimeoutMs = conf.getInt(
          DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_RPC_TIMEOUT_MS, 1000);
      journalBudgetMs = conf.getInt(
          DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_JOURNAL_BUDGET_MS, 1500);
      recoveryBudgetMs = conf.getLong(
          DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_RECOVERY_BUDGET_MS, 5000);
      proofMaxAgeMs = conf.getLong(
          DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_PROOF_MAX_AGE_MS, 30000);
      if (intervalMs <= 0 || rpcTimeoutMs <= 0 || journalBudgetMs <= 0
          || recoveryBudgetMs <= 0 || proofMaxAgeMs <= 0) {
        throw new IllegalArgumentException("Node monitor intervals/budgets must be positive");
      }
      isolation = new AutonomousReadIsolationController.Settings(
          conf.getBoolean(
              DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_ALLOW_ISOLATED, false),
          conf.getInt(
              DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_MINIMUM_FAILED_ROUNDS, 2),
          conf.getLong(
              DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_MINIMUM_ISOLATION_MS, 2000),
          conf.getLong(
              DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_HEALTH_MAX_AGE_MS, 5000));
    }
  }

  static final class Resources {
    private final AutonomousReadView view;
    private final AutonomousReadMonitor monitor;

    Resources(AutonomousReadView view, AutonomousReadMonitor monitor) {
      this.view = view;
      this.monitor = monitor;
    }
  }

  interface Factory {
    Resources create(Configuration conf, Options options, long minimum, long epoch)
        throws IOException;
  }

  private static final class Request {
    private final Configuration conf;
    private final Options options;
    private final Object generation;

    private Request(Configuration conf, Options options, Object generation) {
      this.conf = new Configuration(conf);
      this.options = options;
      this.generation = generation;
    }
  }

  private final FSNamesystem namesystem;
  private final Factory factory;
  private final ScheduledExecutorService coordinator = Executors.newSingleThreadScheduledExecutor(
      runnable -> daemon(runnable, "AutonomousNodeSupervisor"));
  private final ScheduledExecutorService cleanup = Executors.newSingleThreadScheduledExecutor(
      runnable -> daemon(runnable, "AutonomousNodeCleanup"));
  private final AtomicReference<Resources> current = new AtomicReference<>();
  private final AtomicLong minimum = new AtomicLong();
  private final AtomicLong epoch = new AtomicLong();
  private volatile Request desired;
  private volatile IOException lastFailure;
  private ScheduledFuture<?> reconcileTask;
  private boolean closed;

  AutonomousReadNodeService(FSNamesystem namesystem) {
    this.namesystem = namesystem;
    this.factory = this::openResources;
  }

  AutonomousReadNodeService(FSNamesystem namesystem, Factory factory) {
    this.namesystem = namesystem;
    this.factory = factory;
  }

  synchronized void start(Configuration conf, Object generation) {
    stop();
    if (closed || !conf.getBoolean(ENABLED_KEY, false)) {
      return;
    }
    if (!conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, false)) {
      throw new IllegalArgumentException(
          "Monitor requires autonomous boundary preparation enabled");
    }
    Options options = new Options(conf);
    Request request = new Request(conf, options, generation);
    desired = request;
    reconcileTask = coordinator.scheduleWithFixedDelay(() -> reconcile(request),
        0, options.intervalMs, TimeUnit.MILLISECONDS);
  }

  synchronized void stop() {
    desired = null;
    if (reconcileTask != null) {
      reconcileTask.cancel(false);
      reconcileTask = null;
    }
    Resources old = current.getAndSet(null);
    if (old != null) {
      retire(old);
    }
  }

  synchronized void close() {
    if (!closed) {
      closed = true;
      stop();
      coordinator.shutdownNow();
      cleanup.shutdown();
    }
  }

  private void reconcile(Request request) {
    if (desired != request || !namesystem.isAutonomousReadViewCurrent(request.generation)) {
      return;
    }
    Resources installed = current.get();
    if (installed != null && installed.view.isCurrent()) {
      return;
    }
    if (installed != null && current.compareAndSet(installed, null)) {
      retire(installed);
    }
    try {
      Resources created = factory.create(request.conf, request.options, minimum.get(), epoch.get());
      boolean accepted;
      synchronized (this) {
        accepted = !closed && desired == request
            && namesystem.isAutonomousReadViewCurrent(request.generation)
            && current.compareAndSet(null, created);
      }
      if (!accepted) {
        retire(created);
      } else {
        lastFailure = null;
      }
    } catch (IOException | RuntimeException failure) {
      lastFailure = failure instanceof IOException ? (IOException) failure
          : new IOException("Node monitor creation failed", failure);
    }
  }

  private Resources openResources(Configuration conf, Options options, long knownMinimum,
      long knownEpoch) throws IOException {
    String nsId = DFSUtil.getNamenodeNameServiceId(conf);
    String localId = conf.getTrimmed(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY);
    Map<String, InetSocketAddress> configured =
        DFSUtil.getRpcAddressesForNameserviceId(conf, nsId, null);
    List<InetSocketAddress> addresses = new ArrayList<>();
    configured.forEach((id, address) -> {
      if (!id.equals(localId)) {
        addresses.add(address);
      }
    });
    List<URI> journals = FSNamesystem.getSharedEditsDirs(conf);
    if (nsId == null || localId == null || addresses.isEmpty() || journals.size() != 1) {
      throw new IOException("Monitor requires HA identity,candidates and one shared QJM URI");
    }
    AutonomousReadView view = namesystem.openAutonomousReadView(options.proofMaxAgeMs,
        options.isolation);
    view.retainAuthorityKnowledge(knownMinimum, knownEpoch);
    AutonomousReadAuthorityClient authority = null;
    ReadOnlyJournalProbes journal = null;
    try {
      authority = AutonomousReadAuthorityClient.openCandidates(conf, addresses,
          namesystem.getBlockPoolId(), UserGroupInformation.getLoginUser(), options.rpcTimeoutMs);
      journal = ReadOnlyJournalProbes.open(conf, journals.get(0), nsId, options.rpcTimeoutMs);
      AutonomousReadMonitor monitor = new AutonomousReadMonitor(view, authority, journal,
          options.intervalMs, options.journalBudgetMs, options.recoveryBudgetMs);
      return new Resources(view, monitor);
    } catch (IOException | RuntimeException failure) {
      view.close();
      try {
        if (authority != null) {
          authority.close();
        }
      } finally {
        if (journal != null) {
          journal.close();
        }
      }
      throw failure;
    }
  }

  private void retire(Resources resources) {
    // Revoke synchronously,then capture stable knowledge;neither operation does I/O.
    resources.view.close();
    minimum.accumulateAndGet(resources.view.getKnownMinimumTxId(), Math::max);
    epoch.accumulateAndGet(resources.view.getKnownEpoch(), Math::max);
    Runnable closeResources = () -> {
      try {
        resources.monitor.close();
      } catch (IOException | RuntimeException failure) {
        lastFailure = new IOException("Node monitor cleanup failed", failure);
      }
    };
    try {
      cleanup.execute(closeResources);
    } catch (RejectedExecutionException shutdown) {
      // Only a late async creation can reach here after permanent close. The
      // coordinator thread,not an HA callback,owns this final disposal.
      closeResources.run();
    }
  }

  AutonomousReadNodeEvidence exportNodeEvidence(long clientMinimum, long epochFloor)
      throws IOException {
    Resources resources = current.get();
    if (resources == null) {
      throw new IOException("Node monitor has no proof context");
    }
    return resources.view.exportNodeEvidence(clientMinimum, epochFloor);
  }

  AutonomousReadView getCurrentView() {
    Resources resources = current.get();
    return resources == null ? null : resources.view;
  }

  boolean isRunning() {
    AutonomousReadView view = getCurrentView();
    return view != null && view.isCurrent();
  }

  long getKnownMinimumTxId() {
    AutonomousReadView view = getCurrentView();
    return Math.max(minimum.get(), view == null ? 0 : view.getKnownMinimumTxId());
  }

  long getKnownEpoch() {
    AutonomousReadView view = getCurrentView();
    return Math.max(epoch.get(), view == null ? 0 : view.getKnownEpoch());
  }

  IOException getLastFailure() {
    Resources resources = current.get();
    IOException monitorFailure = resources == null ? null : resources.monitor.getLastFailure();
    return monitorFailure == null ? lastFailure : monitorFailure;
  }

  private static Thread daemon(Runnable runnable, String name) {
    Thread thread = new Thread(runnable, name);
    thread.setDaemon(true);
    return thread;
  }
}
