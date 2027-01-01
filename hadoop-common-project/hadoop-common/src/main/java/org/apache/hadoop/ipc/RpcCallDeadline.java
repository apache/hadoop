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
package org.apache.hadoop.ipc;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.security.AuthorizationContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.metrics2.util.MBeans;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Per-logical-call deadline; never changes a pooled connection's timeout. */
@InterfaceAudience.Private
public final class RpcCallDeadline {
  private static final Logger LOG = LoggerFactory.getLogger(RpcCallDeadline.class);
  private static final AtomicLong OUTSTANDING = new AtomicLong();
  private static final AtomicLong TIMEOUTS = new AtomicLong();
  private static final AtomicLong REJECTIONS = new AtomicLong();
  private static final AtomicLong INTERRUPTIONS = new AtomicLong();
  private static final AtomicLong CANCELLED_RPCS = new AtomicLong();
  private static final AtomicLong REGISTRATIONS = new AtomicLong();
  private static final AtomicLong CALLBACK_FAILURES = new AtomicLong();
  private static final ThreadLocal<RpcCallDeadline> CURRENT = new ThreadLocal<>();
  private static final AtomicInteger THREAD_ID = new AtomicInteger();
  // No unbounded queue or one-thread-per-timeout leak. A shared connection
  // setup may outlive its caller; never interrupt it and break other calls.
  private static final ThreadPoolExecutor WORKERS = new ThreadPoolExecutor(
      0, 64, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), task -> {
        Thread thread = new Thread(null, task,
            "ipc-deadline-" + THREAD_ID.incrementAndGet(), 0, false);
        thread.setDaemon(true);
        return thread;
      });

  private static final class Metrics implements RpcCallDeadlineMXBean {
    private Metrics() {
      MBeans.register("IPC", "RpcCallDeadlines", this);
    }

    @Override
    public int getMaxWorkers() {
      return WORKERS.getMaximumPoolSize();
    }
    @Override
    public int getActiveWorkers() {
      return WORKERS.getActiveCount();
    }
    @Override
    public int getPoolSize() {
      return WORKERS.getPoolSize();
    }
    @Override
    public long getOutstandingCalls() {
      return OUTSTANDING.get();
    }
    @Override
    public long getTimeouts() {
      return TIMEOUTS.get();
    }
    @Override
    public long getCapacityRejections() {
      return REJECTIONS.get();
    }
    @Override
    public long getCallerInterruptions() {
      return INTERRUPTIONS.get();
    }
    @Override
    public long getCancelledPendingRpcs() {
      return CANCELLED_RPCS.get();
    }
    @Override
    public long getPendingCancellationRegistrations() {
      return REGISTRATIONS.get();
    }
    @Override
    public long getCancellationCallbackFailures() {
      return CALLBACK_FAILURES.get();
    }
  }

  private static final class MetricsHolder {
    private static final Metrics INSTANCE = new Metrics();
  }

  /** @return read-only diagnostics, registering a local JMX bean on first use. */
  public static RpcCallDeadlineMXBean getMetrics() {
    return MetricsHolder.INSTANCE;
  }

  static void pendingRpcCancelled() {
    CANCELLED_RPCS.incrementAndGet();
  }

  private final long deadlineNanos;
  private final Set<Runnable> cancellations = new HashSet<>();
  private boolean cancelled;

  private RpcCallDeadline(long timeoutMs) {
    long duration = TimeUnit.MILLISECONDS.toNanos(
        Math.min(timeoutMs, Long.MAX_VALUE / 4000000));
    deadlineNanos = Time.monotonicNowNanos() + duration;
  }

  /** An invocation that preserves the original checked exception or Error. */
  @FunctionalInterface
  public interface Invocation<T> {
    T invoke() throws Throwable;
  }

  private static final class Outcome<T> {
    private T value;
    private Throwable failure;
  }

  /** @return this thread's logical-call deadline, or null. */
  public static RpcCallDeadline current() {
    return CURRENT.get();
  }

  /** @throws SocketTimeoutException if this thread's call has expired. */
  public static void checkCurrent() throws SocketTimeoutException {
    RpcCallDeadline deadline = current();
    if (deadline != null) {
      deadline.check();
    }
  }

  /** @return remaining monotonic budget in nanoseconds, zero after cancellation. */
  public synchronized long remainingNanos() {
    return cancelled ? 0 : Math.max(0, deadlineNanos - Time.monotonicNowNanos());
  }

  /** @throws SocketTimeoutException if the logical call has expired. */
  public void check() throws SocketTimeoutException {
    if (remainingNanos() == 0) {
      throw timeout();
    }
  }

  private SocketTimeoutException timeout() {
    return new SocketTimeoutException("Logical RPC read deadline exceeded");
  }

  /**
   * Registers cancellation of one pending call. Callbacks must not close a
   * shared connection. The returned handle unregisters it after completion.
   *
   * @param action nonblocking per-call cancellation
   * @return registration to release after completion
   */
  public AutoCloseable onCancel(Runnable action) {
    boolean run;
    synchronized (this) {
      run = cancelled || remainingNanos() == 0;
      if (!run) {
        if (cancellations.add(action)) {
          REGISTRATIONS.incrementAndGet();
        }
      }
    }
    if (run) {
      runCancellation(action);
    }
    return () -> {
      synchronized (this) {
        if (cancellations.remove(action)) {
          REGISTRATIONS.decrementAndGet();
        }
      }
    };
  }

  private void cancel() {
    ArrayList<Runnable> actions;
    synchronized (this) {
      cancelled = true;
      actions = new ArrayList<>(cancellations);
      REGISTRATIONS.addAndGet(-cancellations.size());
      cancellations.clear();
      notifyAll();
    }
    for (Runnable action : actions) {
      runCancellation(action);
    }
  }

  private static void runCancellation(Runnable action) {
    try {
      action.run();
    } catch (RuntimeException failure) {
      CALLBACK_FAILURES.incrementAndGet();
      // A faulty callback must not hide the caller's timeout or prevent
      // cancellation of the other pending calls in this logical invocation.
      LOG.warn("Logical RPC cancellation callback failed", failure);
    }
  }

  /** Retry backoff that wakes when its logical call is cancelled. */
  public static void sleep(long milliseconds) throws InterruptedException, IOException {
    RpcCallDeadline deadline = current();
    if (deadline == null) {
      Thread.sleep(milliseconds);
      return;
    }
    long until = Time.monotonicNowNanos() + TimeUnit.MILLISECONDS.toNanos(milliseconds);
    synchronized (deadline) {
      while (true) {
        deadline.check();
        long remaining = until - Time.monotonicNowNanos();
        if (remaining <= 0) {
          return;
        }
        TimeUnit.NANOSECONDS.timedWait(deadline,
            Math.min(remaining, deadline.remainingNanos()));
      }
    }
  }

  /** Propagates deadline and request identity to existing probe executors. */
  public static <T> Callable<T> wrap(Callable<T> task) throws IOException {
    RpcCallDeadline deadline = current();
    if (deadline == null) {
      return task;
    }
    UserGroupInformation user = UserGroupInformation.getCurrentUser();
    CallerContext caller = CallerContext.getCurrent();
    byte[] header = AuthorizationContext.getCurrentAuthorizationHeader();
    byte[] authorization = header == null ? null : header.clone();
    return () -> {
      RpcCallDeadline previous = CURRENT.get();
      CallerContext previousCaller = CallerContext.getCurrent();
      byte[] previousAuthorization = AuthorizationContext.getCurrentAuthorizationHeader();
      CURRENT.set(deadline);
      CallerContext.setCurrent(caller);
      AuthorizationContext.setCurrentAuthorizationHeader(authorization);
      try {
        deadline.check();
        return user.doAs((PrivilegedExceptionAction<T>) task::call);
      } finally {
        if (previous == null) {
          CURRENT.remove();
        } else {
          CURRENT.set(previous);
        }
        CallerContext.setCurrent(previousCaller);
        if (previousAuthorization == null) {
          AuthorizationContext.clear();
        } else {
          AuthorizationContext.setCurrentAuthorizationHeader(previousAuthorization);
        }
      }
    };
  }

  /**
   * Bounds a complete synchronous logical invocation, including connection
   * setup and retries. Timed-out workers are not interrupted: shared setup
   * must finish under existing transport policies, using bounded resources.
   */
  public static <T> T invoke(long timeoutMs, Invocation<T> invocation) throws Throwable {
    if (Client.isAsynchronousMode()) {
      throw new IOException("Logical read deadlines require synchronous IPC");
    }
    if (current() != null) {
      checkCurrent();
      return invocation.invoke();
    }
    getMetrics();
    OUTSTANDING.incrementAndGet();
    RpcCallDeadline deadline = new RpcCallDeadline(timeoutMs);
    Future<Outcome<T>> future = null;
    RpcCallDeadline previous = CURRENT.get();
    CURRENT.set(deadline);
    try {
      Callable<Outcome<T>> work = wrap(() -> {
        Outcome<T> outcome = new Outcome<>();
        try {
          outcome.value = invocation.invoke();
        } catch (Throwable failure) {
          outcome.failure = failure;
        } finally {
          Client.clearCallIdAndRetryCount();
        }
        return outcome;
      });
      try {
        future = WORKERS.submit(work);
      } catch (java.util.concurrent.RejectedExecutionException rejected) {
        REJECTIONS.incrementAndGet();
        throw new IOException("Logical RPC deadline worker capacity exhausted", rejected);
      }
      Outcome<T> result = future.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
      deadline.check();
      if (result.failure != null) {
        throw result.failure;
      }
      return result.value;
    } catch (TimeoutException timeout) {
      TIMEOUTS.incrementAndGet();
      throw deadline.timeout();
    } catch (SocketTimeoutException timeout) {
      if (deadline.remainingNanos() == 0) {
        TIMEOUTS.incrementAndGet();
      }
      throw timeout;
    } catch (ExecutionException failed) {
      throw failed.getCause();
    } catch (InterruptedException interrupted) {
      INTERRUPTIONS.incrementAndGet();
      Thread.currentThread().interrupt();
      java.io.InterruptedIOException error =
          new java.io.InterruptedIOException("Logical RPC call interrupted");
      error.initCause(interrupted);
      throw error;
    } finally {
      OUTSTANDING.decrementAndGet();
      deadline.cancel();
      if (future != null && !future.isDone()) {
        future.cancel(false);
      }
      if (previous == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(previous);
      }
    }
  }
}
