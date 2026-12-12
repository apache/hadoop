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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.retry.DefaultFailoverProxyProvider;
import org.apache.hadoop.io.retry.RetryPolicies;
import org.apache.hadoop.io.retry.RetryProxy;
import org.apache.hadoop.security.AuthorizationContext;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
public class TestRpcCallDeadline {
  @BeforeEach
  public void configure() throws Throwable {
    UserGroupInformation.setConfiguration(new Configuration());
    RpcCallDeadline.invoke(5000, () -> null); // warm up UGI and the worker pool
  }

  public interface Read {
    String read() throws IOException;
  }

  @Test
  public void testRetryBackoffDoesNotResetBudget() {
    AtomicInteger attempts = new AtomicInteger();
    Read implementation = () -> {
      attempts.incrementAndGet();
      throw new IOException("retry");
    };
    DefaultFailoverProxyProvider<Read> provider =
        new DefaultFailoverProxyProvider<Read>(Read.class, implementation) {
          @Override
          public long getCallTimeoutMillis(java.lang.reflect.Method method) {
            return 200;
          }
        };
    Read proxy = (Read) RetryProxy.create(Read.class, provider,
        RetryPolicies.retryForeverWithFixedSleep(5, TimeUnit.SECONDS));
    long started = System.nanoTime();
    assertThrows(SocketTimeoutException.class, proxy::read);
    assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 2000);
    assertEquals(1, attempts.get());
    assertNull(RpcCallDeadline.current());
  }

  @Test
  public void testBlockedWorkHasBoundedCallerWaitAndCancellation() throws Throwable {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch cancelled = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    try {
      assertThrows(SocketTimeoutException.class, () -> RpcCallDeadline.invoke(200, () -> {
        try (AutoCloseable ignored = RpcCallDeadline.current().onCancel(cancelled::countDown)) {
          release.await();
          RpcCallDeadline.checkCurrent();
          return null;
        } finally {
          finished.countDown();
        }
      }));
      assertTrue(cancelled.await(1, TimeUnit.SECONDS));
      assertFalse(Thread.currentThread().isInterrupted());
    } finally {
      release.countDown();
    }
    assertTrue(finished.await(2, TimeUnit.SECONDS));
  }

  @Test
  public void testCompletedRegistrationNotCancelled() throws Throwable {
    AtomicInteger cancelled = new AtomicInteger();
    assertEquals("ok", RpcCallDeadline.invoke(5000, () -> {
      try (AutoCloseable ignored = RpcCallDeadline.current().onCancel(
          cancelled::incrementAndGet)) {
        return "ok";
      }
    }));
    assertEquals(0, cancelled.get());
  }

  @Test
  public void testIdentityAndRequestContextPropagated() throws Exception {
    UserGroupInformation user = UserGroupInformation.createUserForTesting(
        "deadline-reader", new String[]{"readers"});
    CallerContext caller = new CallerContext.Builder("deadline-context").build();
    CallerContext previous = CallerContext.getCurrent();
    byte[] previousAuthorization = AuthorizationContext.getCurrentAuthorizationHeader();
    CallerContext.setCurrent(caller);
    AuthorizationContext.setCurrentAuthorizationHeader(new byte[]{42});
    try {
      user.doAs((PrivilegedExceptionAction<Void>) () -> {
        try {
          RpcCallDeadline.invoke(5000, () -> {
            assertEquals("deadline-reader", UserGroupInformation.getCurrentUser()
                .getShortUserName());
            assertSame(caller, CallerContext.getCurrent());
            assertArrayEquals(new byte[]{42},
                AuthorizationContext.getCurrentAuthorizationHeader());
            return null;
          });
        } catch (Throwable failure) {
          throw new AssertionError(failure);
        }
        return null;
      });
      assertSame(caller, CallerContext.getCurrent());
    } finally {
      CallerContext.setCurrent(previous);
      AuthorizationContext.setCurrentAuthorizationHeader(previousAuthorization);
    }
  }

  @Test
  public void testNestedCallKeepsOriginalDeadline() {
    assertThrows(SocketTimeoutException.class, () -> RpcCallDeadline.invoke(200, () -> {
      RpcCallDeadline original = RpcCallDeadline.current();
      return RpcCallDeadline.invoke(5000, () -> {
        assertSame(original, RpcCallDeadline.current());
        RpcCallDeadline.sleep(5000);
        return null;
      });
    }));
  }

  @Test
  public void testAsyncModeExplicitlyRejected() {
    Client.setAsynchronousMode(true);
    try {
      assertThrows(IOException.class, () -> RpcCallDeadline.invoke(1000, () -> null));
    } finally {
      Client.setAsynchronousMode(false);
    }
  }

  @Test
  public void testCancellationFailureDoesNotHideTimeoutOrSkipPeer() throws Exception {
    AtomicInteger peer = new AtomicInteger();
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    RpcCallDeadlineMXBean metrics = RpcCallDeadline.getMetrics();
    long failures = metrics.getCancellationCallbackFailures();
    long timeouts = metrics.getTimeouts();
    try {
      assertThrows(SocketTimeoutException.class, () -> RpcCallDeadline.invoke(200, () -> {
        try (AutoCloseable first = RpcCallDeadline.current().onCancel(() -> {
          throw new IllegalStateException("deliberate cancellation fault");
        }); AutoCloseable second = RpcCallDeadline.current().onCancel(peer::incrementAndGet)) {
          release.await();
          return null;
        } finally {
          finished.countDown();
        }
      }));
      assertEquals(1, peer.get());
      assertEquals(failures + 1, metrics.getCancellationCallbackFailures());
      assertEquals(timeouts + 1, metrics.getTimeouts());
      assertEquals(0, metrics.getPendingCancellationRegistrations());
    } finally {
      release.countDown();
    }
    assertTrue(finished.await(2, TimeUnit.SECONDS));
  }

  @Test
  public void testNestedAsyncRejectedAndWorkerStateCleared() throws Throwable {
    assertThrows(IOException.class, () -> RpcCallDeadline.invoke(5000, () -> {
      Client.setAsynchronousMode(true);
      return RpcCallDeadline.invoke(5000, () -> "must not execute");
    }));
    for (int i = 0; i < 8; i++) {
      RpcCallDeadline.invoke(5000, () -> {
        assertFalse(Client.isAsynchronousMode());
        return null;
      });
    }
  }

  @Test
  @Timeout(30)
  public void testSaturationCallerInterruptionsAndRecovery() throws Throwable {
    RpcCallDeadlineMXBean metrics = RpcCallDeadline.getMetrics();
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> metrics.getActiveWorkers() == 0, 10, 5000);
    int capacity = metrics.getMaxWorkers();
    assertEquals(64, capacity);
    long rejected = metrics.getCapacityRejections();
    long interrupted = metrics.getCallerInterruptions();
    CountDownLatch entered = new CountDownLatch(capacity);
    CountDownLatch callersFinished = new CountDownLatch(capacity);
    CountDownLatch workersFinished = new CountDownLatch(capacity);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger preservedInterruptions = new AtomicInteger();
    java.util.concurrent.ConcurrentLinkedQueue<Throwable> unexpected =
        new java.util.concurrent.ConcurrentLinkedQueue<>();
    java.util.concurrent.ExecutorService callers =
        java.util.concurrent.Executors.newFixedThreadPool(capacity);
    java.util.List<java.util.concurrent.Future<?>> tasks = new java.util.ArrayList<>();
    try {
      for (int i = 0; i < capacity; i++) {
        tasks.add(callers.submit(() -> {
          try {
            RpcCallDeadline.invoke(30000, () -> {
              entered.countDown();
              try {
                release.await();
                return null;
              } finally {
                workersFinished.countDown();
              }
            });
            unexpected.add(new AssertionError("Caller unexpectedly completed"));
          } catch (java.io.InterruptedIOException expected) {
            if (Thread.currentThread().isInterrupted()) {
              preservedInterruptions.incrementAndGet();
            }
          } catch (Throwable failure) {
            unexpected.add(failure);
          } finally {
            callersFinished.countDown();
          }
        }));
      }
      assertTrue(entered.await(8, TimeUnit.SECONDS));
      assertEquals(capacity, metrics.getActiveWorkers());
      assertEquals(capacity, metrics.getOutstandingCalls());
      for (java.util.concurrent.Future<?> task : tasks) {
        task.cancel(true); // interrupt the waiting callers, not shared setup workers
      }
      assertTrue(callersFinished.await(5, TimeUnit.SECONDS));
      assertTrue(unexpected.isEmpty(), unexpected.toString());
      assertEquals(capacity, preservedInterruptions.get());
      assertEquals(interrupted + capacity, metrics.getCallerInterruptions());
      assertEquals(0, metrics.getOutstandingCalls());
      assertEquals(capacity, metrics.getActiveWorkers());
      IOException failure = assertThrows(IOException.class,
          () -> RpcCallDeadline.invoke(5000, () -> "no capacity"));
      assertTrue(failure.getMessage().contains("capacity exhausted"));
      assertEquals(rejected + 1, metrics.getCapacityRejections());
      assertTrue(metrics.getPoolSize() <= capacity);
    } finally {
      release.countDown();
      callers.shutdownNow();
    }
    assertTrue(workersFinished.await(5, TimeUnit.SECONDS));
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> metrics.getActiveWorkers() == 0, 10, 5000);
    assertEquals("recovered", RpcCallDeadline.invoke(5000, () -> "recovered"));
    assertEquals(0, metrics.getPendingCancellationRegistrations());
  }

  @Test
  public void testReadOnlyJmxDiagnosticsRegistered() throws Exception {
    javax.management.MBeanServer server =
        java.lang.management.ManagementFactory.getPlatformMBeanServer();
    javax.management.ObjectName name =
        new javax.management.ObjectName("Hadoop:service=IPC,name=RpcCallDeadlines");
    assertTrue(server.isRegistered(name));
    assertEquals(64, server.getAttribute(name, "MaxWorkers"));
    assertEquals(0L, server.getAttribute(name, "OutstandingCalls"));
    assertEquals(0L, server.getAttribute(name, "PendingCancellationRegistrations"));
    for (javax.management.MBeanAttributeInfo attribute : server.getMBeanInfo(name)
        .getAttributes()) {
      assertFalse(attribute.isWritable());
    }
  }

}
