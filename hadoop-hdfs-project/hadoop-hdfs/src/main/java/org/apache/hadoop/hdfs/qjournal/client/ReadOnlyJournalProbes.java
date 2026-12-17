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
package org.apache.hadoop.hdfs.qjournal.client;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolPB;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolTranslatorPB;
import org.apache.hadoop.hdfs.server.common.Util;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;

/** Owned bounded read RPCs,independent of native QJM/tailer queues and writer state. */
@InterfaceAudience.Private
public final class ReadOnlyJournalProbes implements Closeable {
  private final List<QJournalProtocolTranslatorPB> proxies;
  private final ThreadPoolExecutor executor;
  private final String journalId;
  private final String nameServiceId;
  private final AtomicBoolean closed = new AtomicBoolean();
  private volatile Thread probingThread;

  public static ReadOnlyJournalProbes open(Configuration original, URI journalUri,
      String serviceId, int rpcTimeoutMs) throws IOException {
    if (rpcTimeoutMs <= 0 || !"qjournal".equals(journalUri.getScheme())) {
      throw new IllegalArgumentException("QJM URI and positive timeout required");
    }
    Configuration conf = new Configuration(original);
    conf.setInt("ipc.client.connect.timeout", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    RPC.setProtocolEngine(conf, QJournalProtocolPB.class, ProtobufRpcEngine2.class);
    List<InetSocketAddress> addresses = Util.getAddressesList(journalUri, conf);
    if (addresses.isEmpty() || new HashSet<>(addresses).size() != addresses.size()) {
      throw new IllegalArgumentException("Journal membership must contain distinct endpoints");
    }
    String jid = QuorumJournalManager.parseJournalId(journalUri);
    List<QJournalProtocolTranslatorPB> connections = new ArrayList<>();
    try {
      UserGroupInformation user = UserGroupInformation.getLoginUser();
      for (InetSocketAddress address : addresses) {
        if (address.isUnresolved()) {
          throw new IOException("Journal endpoint is unresolved: " + address);
        }
        QJournalProtocolPB proxy = RPC.getProxy(QJournalProtocolPB.class,
            RPC.getProtocolVersion(QJournalProtocolPB.class), address, user, conf,
            NetUtils.getDefaultSocketFactory(conf), rpcTimeoutMs);
        connections.add(new QJournalProtocolTranslatorPB(proxy));
      }
      return new ReadOnlyJournalProbes(connections, jid, serviceId);
    } catch (IOException | RuntimeException failure) {
      connections.forEach(QJournalProtocolTranslatorPB::close);
      throw failure;
    }
  }

  private ReadOnlyJournalProbes(List<QJournalProtocolTranslatorPB> proxies, String journalId,
      String nameServiceId) {
    this.proxies = proxies;
    this.journalId = journalId;
    this.nameServiceId = nameServiceId;
    executor = new ThreadPoolExecutor(proxies.size(), proxies.size(), 0, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(proxies.size()), runnable -> {
          Thread thread = new Thread(runnable, "AutonomousJournalProbe");
          thread.setDaemon(true);
          return thread;
        });
  }

  /** Collection expiry/capacity does not turn unobserved peers into failed nodes. */
  public synchronized RpcReachability probe(int collectionBudgetMs) throws IOException {
    requireOpen();
    if (collectionBudgetMs <= 0) {
      throw new IllegalArgumentException("Positive journal collection budget required");
    }
    probingThread = Thread.currentThread();
    long started = System.nanoTime();
    long budget = TimeUnit.MILLISECONDS.toNanos(collectionBudgetMs);
    int majority = proxies.size() / 2 + 1;
    int successes = 0;
    int unavailable = 0;
    List<Future<RpcReachability>> pending = new ArrayList<>();
    ExecutorCompletionService<RpcReachability> completed =
        new ExecutorCompletionService<>(executor);
    try {
      for (QJournalProtocolTranslatorPB proxy : proxies) {
        try {
          pending.add(completed.submit(() -> {
            try {
              proxy.getJournalState(journalId, nameServiceId);
              return RpcReachability.AVAILABLE;
            } catch (IOException failure) {
              return RpcReachability.fromFailure(failure);
            }
          }));
        } catch (RejectedExecutionException capacityOrClose) {
          // Bounded local capacity is UNKNOWN,not a network outage.
        }
      }
      for (int received = 0; received < pending.size(); received++) {
        long remaining = budget - (System.nanoTime() - started);
        if (remaining <= 0) {
          break;
        }
        Future<RpcReachability> next = completed.poll(remaining, TimeUnit.NANOSECONDS);
        if (next == null) {
          break;
        }
        RpcReachability status;
        try {
          status = next.get();
        } catch (ExecutionException failed) {
          if (failed.getCause() instanceof Error) {
            throw (Error) failed.getCause();
          }
          status = RpcReachability.UNKNOWN;
        }
        successes += status == RpcReachability.AVAILABLE ? 1 : 0;
        unavailable += status == RpcReachability.UNAVAILABLE ? 1 : 0;
        if (successes >= majority) {
          break;
        }
      }
      requireOpen();
      return successes >= majority ? RpcReachability.AVAILABLE
          : proxies.size() - unavailable < majority ? RpcReachability.UNAVAILABLE
              : RpcReachability.UNKNOWN;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw (InterruptedIOException) new InterruptedIOException("Journal probe interrupted")
          .initCause(interrupted);
    } finally {
      pending.forEach(future -> future.cancel(true));
      probingThread = null;
    }
  }

  private void requireOpen() throws IOException {
    if (closed.get()) {
      throw new IOException("Journal probes are closed");
    }
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      Thread active = probingThread;
      if (active != null && active != Thread.currentThread()) {
        active.interrupt();
      }
      executor.shutdownNow();
      proxies.forEach(QJournalProtocolTranslatorPB::close);
    }
  }
}
