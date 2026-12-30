/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.fs.azurebfs.services;

import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsDriverException;
import org.apache.hadoop.fs.azurebfs.utils.TracingContext;
import org.apache.hadoop.test.GenericTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link AbfsSessionManager}: feature-gating, cache
 * behavior, invalidation, expiry, OAuth fallback, single-flight
 * concurrency, time-sensitive behavior via injected {@link Clock},
 * and the {@code supportsSession} eligibility rule.
 *
 */
@Timeout(value = TestAbfsSessionManager.TEST_TIMEOUT_SECONDS)
public class TestAbfsSessionManager {
  private static final String ACCOUNT_NAME = "myaccount";
  private static final String SESSION_ID = "session-id";
  private static final String SESSION_TOKEN = "session-token";
  private static final byte[] SESSION_KEY =
      "session-key-bytes".getBytes(StandardCharsets.UTF_8);
  private static final String AUTH_TYPE = "HMAC";

  private static final int REFRESH_THRESHOLD_SECONDS = 60;
  private static final int FALLBACK_DURATION_SECONDS = 300;
  static final int TEST_TIMEOUT_SECONDS = 30;
  private static final int SESSION_LIFETIME_SECONDS = 300;
  private static final int HUGE_REFRESH_THRESHOLD_SECONDS = 600;
  private static final int INSIDE_REFRESH_WINDOW_SECONDS = 30;
  private static final int SINGLE_FLIGHT_THREAD_COUNT = 32;
  private static final int CONCURRENT_REFRESH_THREAD_COUNT = 16;
  private static final int SIMULATED_CREATE_DELAY_MILLIS = 30;
  private static final int REFRESH_WAIT_TIMEOUT_MILLIS = 3000;
  private static final int REFRESH_POLL_INTERVAL_MILLIS = 20;
  private static final int SINGLE_FLIGHT_AWAIT_SECONDS = 10;

  @Mock private AbfsBlobClient client;
  @Mock private AbfsConfiguration configuration;
  @Mock private TracingContext tracingContext;
  @Mock private AbfsRestOperation restOp;

  private final List<AbfsSessionManager> managers = new ArrayList<>();
  private AbfsSessionManager manager;
  private AutoCloseable mocks;

  @BeforeEach
  public void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    when(client.getAccountName()).thenReturn(ACCOUNT_NAME);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionRefreshThresholdSeconds())
        .thenReturn(REFRESH_THRESHOLD_SECONDS);
    when(configuration.getSessionFallbackDurationSeconds())
        .thenReturn(FALLBACK_DURATION_SECONDS);
    manager = newManager();
  }

  @AfterEach
  public void tearDown() throws Exception {
    for (AbfsSessionManager mgr : managers) {
      mgr.close();
    }
    managers.clear();
    if (mocks != null) {
      mocks.close();
    }
  }

  /** Disabled feature must short-circuit without calling the client. */
  @Test
  public void testFeatureDisabledReturnsNullWithoutCallingClient()
      throws Exception {
    when(configuration.isSessionAuthEnabled()).thenReturn(false);
    manager = newManager();

    assertThat(manager.isEnabled()).isFalse();
    assertThat(manager.isEligible(restOp)).isFalse();
    assertThat(manager.getSessionCredentials(tracingContext)).isNull();

    verify(client, never()).createSession(any());
  }

  /** Enabled feature reports eligible for a plain operation. */
  @Test
  public void testFeatureEnabledIsEligibleReturnsTrue() throws Exception {
    // Stub the URL/method so supportsSession classifies this as eligible.
    when(restOp.getMethod()).thenReturn("GET");
    when(restOp.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer/myblob"));

    assertThat(manager.isEnabled()).isTrue();
    assertThat(manager.isEligible(restOp)).isTrue();
  }

  /** First call fires exactly one Create Session. */
  @Test
  public void testColdCacheTriggersCreateSession() throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    SessionKeyCredentials creds = manager.getSessionCredentials(tracingContext);

    assertThat(creds).isNotNull();
    assertThat(creds.getSessionToken()).isEqualTo(SESSION_TOKEN);
    verify(client, times(1)).createSession(any());
  }

  /** Warm cache returns the same instance without hitting the service. */
  @Test
  public void testWarmCacheReusesSession() throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    SessionKeyCredentials first = manager.getSessionCredentials(tracingContext);
    SessionKeyCredentials second = manager.getSessionCredentials(tracingContext);

    assertThat(first).isNotNull();
    assertThat(second).isSameAs(first);
    verify(client, times(1)).createSession(any());
  }

  /** After invalidation the next call must re-create. */
  @Test
  public void testInvalidateForcesFreshCreateOnNextCall() throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)),
            newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    SessionKeyCredentials sessionKeyCredentials = manager.getSessionCredentials(tracingContext);
    manager.invalidateCurrentSession(sessionKeyCredentials);
    manager.getSessionCredentials(tracingContext);

    verify(client, times(2)).createSession(any());
  }

  /** A delayed rejection of S1 must not discard the replacement S2. */
  @Test
  public void testStaleInvalidationDoesNotDiscardNewSession()
      throws Exception {
    final Instant expiry = Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS);
    when(client.createSession(any())).thenReturn(
        new SessionCredentials("id-1", "token-1", SESSION_KEY,
            AUTH_TYPE, expiry),
        new SessionCredentials("id-2", "token-2", SESSION_KEY,
            AUTH_TYPE, expiry));

    final SessionKeyCredentials first =
        manager.getSessionCredentials(tracingContext);
    assertThat(first).isNotNull();
    assertThat(first.getSessionToken()).isEqualTo("token-1");

    manager.invalidateCurrentSession(first);
    assertThat(manager.getCachedCredentialsForTesting()).isNull();

    final SessionKeyCredentials second =
        manager.getSessionCredentials(tracingContext);
    assertThat(second).isNotNull().isNotSameAs(first);
    assertThat(second.getSessionToken()).isEqualTo("token-2");
    assertThat(manager.getCachedCredentialsForTesting()).isSameAs(second);

    // Model a late 401 from a request that was signed with S1.
    manager.invalidateCurrentSession(first);

    assertThat(manager.getCachedCredentialsForTesting()).isSameAs(second);
    assertThat(manager.getSessionCredentials(tracingContext)).isSameAs(second);
    verify(client, times(2)).createSession(any());
  }

  /** Repeated invalidations are idempotent. */
  @Test
  public void testInvalidateIsIdempotent() throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    SessionKeyCredentials sessionKeyCredentials = manager.getSessionCredentials(tracingContext);
    manager.invalidateCurrentSession(sessionKeyCredentials);
    manager.invalidateCurrentSession(sessionKeyCredentials);
    manager.invalidateCurrentSession(sessionKeyCredentials);

    verify(client, times(1)).createSession(any());
  }

  /** Invalidation on an empty cache is a silent no-op. */
  @Test
  public void testInvalidateOnEmptyCacheIsNoOp() throws Exception {
    assertThat(manager.getCachedCredentialsForTesting()).isNull();
    manager.invalidateCurrentSession(null);
    assertThat(manager.getCachedCredentialsForTesting()).isNull();
    verify(client, never()).createSession(any());
  }

  /** Expired cached session triggers a fresh create. */
  @Test
  public void testExpiredSessionTriggersFreshCreate() throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().minusSeconds(1)),
            newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    manager.getSessionCredentials(tracingContext);
    manager.getSessionCredentials(tracingContext);

    verify(client, times(2)).createSession(any());
  }

  /**
   * ABFS exception triggers OAuth fallback and arms
   * the fallback window.
   */
  @Test
  public void testAbfsExceptionFallsBackAndArmsFallback()
      throws Exception {
    final Exception cause = new RuntimeException("Create Session failed");
    doThrow(new AbfsDriverException(
        "Create Session failed", cause))
        .when(client).createSession(any());

    assertThat(manager.getSessionCredentials(tracingContext)).isNull();
    assertThat(manager.getSessionCredentials(tracingContext)).isNull();

    assertThat(manager.getFallbackUntilForTesting()).isAfter(Instant.EPOCH);
    verify(client, times(1)).createSession(any());
  }

  /** Runtime failure degrades to null and arms the fallback window. */
  @Test
  public void testRuntimeExceptionDegradesToNullAndArmsFallback()
      throws Exception {
    doThrow(new IllegalStateException("unexpected"))
        .when(client).createSession(any());

    assertThat(manager.getSessionCredentials(tracingContext)).isNull();
    assertThat(manager.getSessionCredentials(tracingContext)).isNull();
    verify(client, times(1)).createSession(any());
  }

  /**
   * Fallback window suppresses further Create Session attempts.
   */
  @Test
  public void testFallbackWindowSuppressesRetries()
      throws Exception {
    final Exception cause = new RuntimeException("fail");
    doThrow(new AbfsDriverException("fail", cause)).when(client).createSession(any());
    assertThat(manager.getSessionCredentials(tracingContext)).isNull();
    for (int i = 0; i < 5; i++) {
      assertThat(manager.getSessionCredentials(tracingContext)).isNull();
    }
    verify(client, times(1)).createSession(any());
  }

  /**
   * Single-flight invariant: N concurrent cold-cache callers must
   * produce exactly one Create Session and share its result.
   */
  @Test
  public void testConcurrentRequestsIssueSingleCreateSession() throws Exception {
    final int threadCount = SINGLE_FLIGHT_THREAD_COUNT;
    final SessionCredentials response =
        newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS));
    final AtomicInteger createCount = new AtomicInteger(0);
    final CountDownLatch inFlight = new CountDownLatch(1);
    final CountDownLatch startGate = new CountDownLatch(1);
    final CountDownLatch createStarted = new CountDownLatch(1);

    doAnswer(inv -> {
      createCount.incrementAndGet();
      createStarted.countDown();
      assertThat(inFlight.await(5, TimeUnit.SECONDS)).isTrue();
      return response;
    }).when(client).createSession(any());

    ExecutorService pool = daemonPool(threadCount, "single-flight");
    try {
      CountDownLatch done = new CountDownLatch(threadCount);
      AtomicReference<SessionKeyCredentials> observed = new AtomicReference<>();
      AtomicReference<Throwable> firstError = new AtomicReference<>();
      AtomicInteger nonNullResults = new AtomicInteger(0);
      AtomicInteger matchingResults = new AtomicInteger(0);

      for (int i = 0; i < threadCount; i++) {
        pool.submit(() -> {
          try {
            startGate.await();
            SessionKeyCredentials c =
                manager.getSessionCredentials(tracingContext);
            if (c != null) {
              observed.compareAndSet(null, c);
              nonNullResults.incrementAndGet();
              if (c == observed.get()) {
                matchingResults.incrementAndGet();
              }
            }
          } catch (Throwable failure) {
            firstError.compareAndSet(null, failure);
          } finally {
            done.countDown();
          }
        });
      }

      startGate.countDown();
      assertThat(createStarted.await(5, TimeUnit.SECONDS)).isTrue();
      inFlight.countDown();

      assertThat(done.await(SINGLE_FLIGHT_AWAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(firstError.get())
          .as("Concurrent callers must complete without errors").isNull();
      assertThat(createCount.get()).isEqualTo(1);
      assertThat(nonNullResults.get()).isEqualTo(threadCount);
      assertThat(matchingResults.get()).isEqualTo(threadCount);
      assertThat(manager.getCachedCredentialsForTesting())
          .isSameAs(observed.get());
      verify(client, times(1)).createSession(any());
    } finally {
      inFlight.countDown();
      shutdownPool(pool);
    }
  }

  /** Concurrent invalidation followed by a get must trigger a re-create. */
  @Test
  public void testConcurrentInvalidationEventuallyForcesFreshCreate()
      throws Exception {
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)),
            newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    SessionKeyCredentials sessionKeyCredentials = manager.getSessionCredentials(tracingContext);

    ExecutorService pool = daemonPool(4, "invalidate");
    try {
      CountDownLatch done = new CountDownLatch(4);
      for (int i = 0; i < 4; i++) {
        pool.submit(() -> {
          manager.invalidateCurrentSession(sessionKeyCredentials);
          done.countDown();
        });
      }
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      shutdownPool(pool);
    }

    manager.getSessionCredentials(tracingContext);

    verify(client, times(2)).createSession(any());
  }

  /**
   * Inside the refresh-skew window, cached credentials are returned to the
   * caller immediately and a background refresh is triggered.
   */
  @Test
  public void testWithinRefreshSkewReturnsCachedAndTriggersBackgroundRefresh()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(SESSION_LIFETIME_SECONDS);
    final Instant insideSkew = expiry.minusSeconds(INSIDE_REFRESH_WINDOW_SECONDS);

    final CountDownLatch refreshDone = new CountDownLatch(1);
    final AtomicInteger createCount = new AtomicInteger();
    doAnswer(inv -> {
      if (createCount.incrementAndGet() >= 2) {
        refreshDone.countDown();
      }
      return newSession(expiry);
    }).when(client).createSession(any());

    MutableClock testClock = new MutableClock(t0);
    AbfsSessionManager mgr =
        newManager(testClock);

    SessionKeyCredentials first = mgr.getSessionCredentials(tracingContext);
    assertThat(first).isNotNull();
    assertThat(createCount.get()).isEqualTo(1);

    testClock.setTo(insideSkew);

    SessionKeyCredentials second = mgr.getSessionCredentials(tracingContext);
    assertThat(second).isSameAs(first);

    assertThat(refreshDone.await(2, TimeUnit.SECONDS)).isTrue();
    assertThat(createCount.get()).isEqualTo(2);
  }

  /**
   * Session creation resumes after the fallback window expires.
   */
  @Test
  public void testFallbackWindowExpiryAllowsRetry()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant afterFallback = t0.plusSeconds(FALLBACK_DURATION_SECONDS + 1);

    final Exception cause = new RuntimeException("simulated failure");
    when(client.createSession(any()))
        .thenThrow(new AbfsDriverException("boom", cause))
        .thenReturn(newSession(afterFallback.plusSeconds(SESSION_LIFETIME_SECONDS)));

    MutableClock testClock = new MutableClock(t0);
    try (AbfsSessionManager mgr = newManager(testClock)) {
      assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
      assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
      verify(client, times(1)).createSession(any());

      testClock.setTo(afterFallback);
      SessionKeyCredentials creds = mgr.getSessionCredentials(tracingContext);
      assertThat(creds).isNotNull();
      verify(client, times(2)).createSession(any());
      assertThat(mgr.getFallbackUntilForTesting()).isEqualTo(Instant.EPOCH);
    }
  }

  /**
   * Single-flight invariant for the refresh path: even when many callers
   * notice the refresh-skew window at the same simulated instant, at most
   * one Create Session call executes concurrently.
   */
  @Test
  public void testConcurrentRefreshIsSingleFlight() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(SESSION_LIFETIME_SECONDS);
    final Instant insideSkew = expiry.minusSeconds(INSIDE_REFRESH_WINDOW_SECONDS);

    final AtomicInteger concurrentCreates = new AtomicInteger();
    final AtomicInteger maxConcurrent = new AtomicInteger();
    final AtomicInteger totalCreates = new AtomicInteger();
    final AtomicReference<Throwable> firstError = new AtomicReference<>();

    doAnswer(inv -> {
      int inFlight = concurrentCreates.incrementAndGet();
      maxConcurrent.accumulateAndGet(inFlight, Math::max);
      totalCreates.incrementAndGet();
      try {
        Thread.sleep(SIMULATED_CREATE_DELAY_MILLIS);
        return newSession(expiry);
      } finally {
        concurrentCreates.decrementAndGet();
      }
    }).when(client).createSession(any());

    MutableClock testClock = new MutableClock(t0);
    AbfsSessionManager mgr =
        newManager(testClock);

    mgr.getSessionCredentials(tracingContext);

    testClock.setTo(insideSkew);

    final int callerThreads = CONCURRENT_REFRESH_THREAD_COUNT;
    ExecutorService pool = daemonPool(callerThreads, "refresh-flight");
    try {
      CountDownLatch startGate = new CountDownLatch(1);
      CountDownLatch done = new CountDownLatch(callerThreads);
      for (int i = 0; i < callerThreads; i++) {
        pool.submit(() -> {
          try {
            startGate.await();
            assertThat(mgr.getSessionCredentials(tracingContext)).isNotNull();
          } catch (Throwable failure) {
            firstError.compareAndSet(null, failure);
          } finally {
            done.countDown();
          }
        });
      }
      startGate.countDown();

      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      shutdownPool(pool);
    }

    long deadline = System.nanoTime()
        + TimeUnit.MILLISECONDS.toNanos(REFRESH_WAIT_TIMEOUT_MILLIS);
    while (totalCreates.get() < 2 && System.nanoTime() < deadline) {
      Thread.sleep(REFRESH_POLL_INTERVAL_MILLIS);
    }

    assertThat(firstError.get()).isNull();
    assertThat(totalCreates.get()).isGreaterThanOrEqualTo(2);
    assertThat(maxConcurrent.get()).isEqualTo(1);
  }

  /** GET on a plain blob URL is eligible for session auth. */
  @Test
  public void testSupportsSessionAcceptsGetBlob() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer/myblob"));

    assertThat(AbfsSessionManager.supportsSession(op)).isTrue();
  }

  /** PUT blob (create/write) is rejected. */
  @Test
  public void testSupportsSessionRejectsPut() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("PUT");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer/myblob"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** DELETE blob is rejected. */
  @Test
  public void testSupportsSessionRejectsDelete() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("DELETE");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer/myblob"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** POST (Create Session's request shape) is rejected. */
  @Test
  public void testSupportsSessionRejectsPost() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("POST");
    when(op.getUrl()).thenReturn(new URL(
        "https://acct.blob.core.windows.net/mycontainer"
            + "?restype=container&comp=session"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** GET blob ?comp=metadata is rejected. */
  @Test
  public void testSupportsSessionRejectsCompQueryParam() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(new URL(
        "https://acct.blob.core.windows.net/mycontainer/myblob?comp=metadata"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** HEAD blob ?comp=metadata is rejected (comp= trumps HEAD eligibility). */
  @Test
  public void testSupportsSessionRejectsHeadWithComp() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("HEAD");
    when(op.getUrl()).thenReturn(new URL(
        "https://acct.blob.core.windows.net/mycontainer/myblob?comp=metadata"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** GET container ?comp=list is rejected. */
  @Test
  public void testSupportsSessionRejectsListContainer() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(new URL(
        "https://acct.blob.core.windows.net/mycontainer"
            + "?restype=container&comp=list"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** Container-only path is rejected. */
  @Test
  public void testSupportsSessionRejectsContainerOnlyPath() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** HEAD on container-only path is rejected. */
  @Test
  public void testSupportsSessionRejectsHeadContainer() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("HEAD");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/mycontainer"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** Root path is rejected. */
  @Test
  public void testSupportsSessionRejectsRoot() throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(
        new URL("https://acct.blob.core.windows.net/"));

    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /** Null op is rejected without throwing. */
  @Test
  public void testSupportsSessionRejectsNullOp() {
    assertThat(AbfsSessionManager.supportsSession(null)).isFalse();
  }

  /** comp= detector must not match "composed=" or other substrings. */
  @Test
  public void testSupportsSessionCompDetectionAvoidsFalsePositives()
      throws Exception {
    AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(new URL(
        "https://acct.blob.core.windows.net/mycontainer/myblob?composed=xyz"));

    assertThat(AbfsSessionManager.supportsSession(op)).isTrue();
  }

  /** Creates a manager and registers it for cleanup. */
  private AbfsSessionManager newManager() {
    final AbfsSessionManager mgr = new AbfsSessionManager(client, configuration);
    managers.add(mgr);
    return mgr;
  }

  /** Creates a manager with a controlled clock and registers it for cleanup. */
  private AbfsSessionManager newManager(final Clock clock) {
    final AbfsSessionManager mgr =
        new AbfsSessionManager(client, configuration, clock);
    managers.add(mgr);
    return mgr;
  }

  private static SessionCredentials newSession(Instant expiration) {
    return new SessionCredentials(SESSION_ID, SESSION_TOKEN,
        SESSION_KEY, AUTH_TYPE, expiration);
  }

  /**
   * Build a fixed-size executor pool whose worker threads are daemons,
   * so the pool never blocks JVM exit even if a test fails before
   * calling {@link #shutdownPool}.
   *
   * @param size number of worker threads.
   * @param name label embedded in each thread's name for debugging.
   * @return a daemon-backed executor pool.
   */
  private static ExecutorService daemonPool(final int size,
      final String name) {
    final AtomicInteger id = new AtomicInteger();
    ThreadFactory factory = r -> {
      Thread t = new Thread(r);
      t.setDaemon(true);
      t.setName("session-test-" + name + "-" + id.incrementAndGet());
      return t;
    };
    return Executors.newFixedThreadPool(size, factory);
  }

  /**
   * Aggressively shut down an executor pool: interrupt any running
   * tasks and wait a bounded time for termination. Called from
   * {@code finally} blocks so it always runs, even after a failed
   * assertion.
   *
   * @param pool the pool to shut down.
   */
  private static void shutdownPool(final ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Test-only clock whose {@link #instant()} value can be advanced
   * atomically. Preferred over {@link Clock#fixed(Instant, ZoneId)}
   * because a single instance can simulate time progression across
   * multiple observations without allocating a new manager.
   */
  private static final class MutableClock extends Clock {
    private final AtomicReference<Instant> now;

    MutableClock(final Instant initial) {
      this.now = new AtomicReference<>(initial);
    }

    void setTo(final Instant t) {
      now.set(t);
    }

    @Override
    public Instant instant() {
      return now.get();
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(final ZoneId zone) {
      return this;
    }
  }

  /**
   * Verify that a zero refresh threshold does not cause the manager
   * to trigger a refresh on every request. With a threshold of zero,
   * only requests strictly at expiry would be inside the refresh
   * window  normal cached reads must not spawn a refresh.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testZeroRefreshThresholdDoesNotTriggerRefreshOnEveryCall()
      throws Exception {
    when(configuration.getSessionRefreshThresholdSeconds()).thenReturn(0);

    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    AbfsSessionManager mgr =
        newManager();

    mgr.getSessionCredentials(tracingContext);
    mgr.getSessionCredentials(tracingContext);
    mgr.getSessionCredentials(tracingContext);

    // With zero skew, refresh only triggers at/after expiry  cached
    // reads within the session lifetime issue exactly one create.
    verify(client, times(1)).createSession(any());
  }

  /**
   * Zero fallback duration permits session creation
   * on the next request.
   */
  @Test
  public void testZeroFallbackDurationAllowsImmediateRetry()
      throws Exception {
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(0);
    when(client.createSession(any()))
        .thenThrow(new AbfsDriverException(
            "boom", new RuntimeException("fail")))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));
    try (AbfsSessionManager mgr = newManager()) {
      // First request falls back to OAuth.
      assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
      // Second request immediately retries session creation.
      SessionKeyCredentials creds = mgr.getSessionCredentials(tracingContext);
      assertThat(creds).isNotNull();
      verify(client, times(2)).createSession(any());
    }
  }

  /**
   * Verify that a very large refresh threshold  larger than the
   * session's own lifetime  causes every request to be inside the
   * refresh-skew window and triggers proactive refreshes.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testHugeRefreshThresholdTriggersRefreshImmediately()
      throws Exception {
    when(configuration.getSessionRefreshThresholdSeconds())
        .thenReturn(HUGE_REFRESH_THRESHOLD_SECONDS);   // 600s, larger than 300s expiry

    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    AbfsSessionManager mgr =
        newManager();

    mgr.getSessionCredentials(tracingContext);
    // Give the background refresh a bounded window to fire.
    mgr.getSessionCredentials(tracingContext);
    GenericTestUtils.waitFor(
        () -> !mgr.isRefreshPendingForTesting(),
        REFRESH_POLL_INTERVAL_MILLIS,
        REFRESH_WAIT_TIMEOUT_MILLIS);

    // First call mints; second call triggers a background refresh
    // because the cached session is already inside the skew window.
    verify(client, times(2)).createSession(any());
  }

  // =========================================================================
// Construction and misconfiguration edge cases
// =========================================================================

  /**
   * Verify that constructing the manager against every plausible
   * auth type never throws. Session auth is layered on OAuth in
   * production, but a driver initialized against SharedKey or SAS
   * accounts must not blow up just because the feature flag is set.
   */
  @Test
  public void testConstructionSucceedsForEveryAuthType() throws Exception {
    when(configuration.isSessionAuthEnabled()).thenReturn(true);

    for (AuthType authType : AuthType.values()) {
      when(client.getAuthType()).thenReturn(authType);
      org.assertj.core.api.Assertions.assertThatCode(
              () -> newManager())
          .as("Construction must succeed for authType=" + authType)
          .doesNotThrowAnyException();
    }
  }

  /**
   * Verify that when session auth is disabled by configuration, the
   * manager constructs cleanly with all session getters at zero.
   */
  @Test
  public void testConstructionSucceedsWhenDisabledWithZeroConfig()
      throws Exception {
    when(configuration.isSessionAuthEnabled()).thenReturn(false);
    when(configuration.getSessionRefreshThresholdSeconds()).thenReturn(0);
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(0);

    AbfsSessionManager mgr =
        newManager();

    assertThat(mgr.isEnabled()).isFalse();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    verify(client, never()).createSession(any());
  }

  /**
   * Verify that a null operation passed to isEligible does not throw
   * and returns false.
   */
  @Test
  public void testEligibilityHandlesNullOperation() {
    assertThat(manager.isEligible(null)).isFalse();
  }

  /**
   * Verify that a disabled feature flag beats every other config 
   * eligible operation, valid client, healthy Create Session all get
   * ignored because the flag is off.
   */
  @Test
  public void testDisabledFeatureFlagOverridesEverythingElse()
      throws Exception {
    when(configuration.isSessionAuthEnabled()).thenReturn(false);
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    AbfsSessionManager mgr =
        newManager();
    when(restOp.getMethod()).thenReturn("GET");
    when(restOp.getUrl()).thenReturn(
        new java.net.URL(
            "https://acct.blob.core.windows.net/mycontainer/myblob"));

    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    assertThat(mgr.isEligible(restOp)).isFalse();
    verify(client, never()).createSession(any());
  }

  /**
   * Verify that a huge refresh threshold  larger than the session
   * lifetime  does not block the caller. Cached credentials are
   * served immediately on the calling thread while the background
   * refresh runs.
   */
  @Test
  public void testHugeRefreshThresholdDoesNotBlockCaller() throws Exception {
    when(configuration.getSessionRefreshThresholdSeconds())
        .thenReturn(HUGE_REFRESH_THRESHOLD_SECONDS);
    when(client.createSession(any()))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    AbfsSessionManager mgr =
        newManager();

    SessionKeyCredentials first =
        mgr.getSessionCredentials(tracingContext);
    SessionKeyCredentials second =
        mgr.getSessionCredentials(tracingContext);

    assertThat(first).isNotNull();
    assertThat(second).isSameAs(first);
  }

  /**
   * Verify that a zero-second fallback duration lets the manager
   * retry Create Session on the next call after a failure. Guards
   * against a 0 config producing infinite cool-off.
   */
  @Test
  public void testZeroFallbackDurationPermitsImmediateRetry()
      throws Exception {
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(0);
    when(client.createSession(any()))
        .thenThrow(new RuntimeException("first fails"))
        .thenReturn(newSession(Instant.now().plusSeconds(SESSION_LIFETIME_SECONDS)));

    AbfsSessionManager mgr =
        newManager();

    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();

    SessionKeyCredentials creds =
        mgr.getSessionCredentials(tracingContext);
    assertThat(creds).isNotNull();
  }
}