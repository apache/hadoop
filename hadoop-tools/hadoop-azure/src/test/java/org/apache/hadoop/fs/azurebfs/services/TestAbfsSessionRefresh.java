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

import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.UUID;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.apache.hadoop.fs.azurebfs.constants.FSOperationType;
import org.apache.hadoop.fs.azurebfs.constants.HttpHeaderConfigurations;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsDriverException;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsRestOperationException;
import org.apache.hadoop.fs.azurebfs.utils.TracingContext;
import org.apache.hadoop.fs.azurebfs.utils.TracingHeaderFormat;
import org.apache.hadoop.fs.azurebfs.utils.TracingHeaderValidator;
import org.apache.hadoop.test.GenericTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for proactive session refresh, Create Session retry, OAuth
 * fallback and operation-eligibility behavior in
 * {@link AbfsSessionManager}.
 * <p>
 * Verifies that the manager refreshes cached credentials before the
 * server-reported expiry, coalesces concurrent create and refresh
 * requests into a single wire call, preserves still-valid cached
 * credentials across refresh failures and arms and releases the OAuth
 * fallback window correctly. Create Session retry handling is exercised
 * through the real REST operation with a mocked HTTP transport.
 * Expiry and fallback use an injected clock; the retry regression uses
 * real elapsed time with a shortened test-only retry interval.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
public class TestAbfsSessionRefresh {
  private static final String ACCOUNT_NAME = "myaccount";
  private static final String AUTH_TYPE = "HMAC";
  private static final int REFRESH_THRESHOLD_SECONDS = 60;
  private static final int FALLBACK_DURATION_SECONDS = 300;
  private static final int DEFAULT_MAX_RETRY_COUNT = 3;
  /**
   * Bound for {@link GenericTestUtils#waitFor} polls, in milliseconds.
   */
  private static final int WAIT_TIMEOUT_MILLIS = 5_000;
  /**
   * Poll interval for {@link GenericTestUtils#waitFor}, in milliseconds.
   */
  private static final int WAIT_INTERVAL_MILLIS = 10;
  @Mock
  private AbfsBlobClient client;
  @Mock
  private AbfsConfiguration configuration;
  @Mock
  private TracingContext tracingContext;
  private AutoCloseable mocks;

  /**
   * Every manager created by a test, closed in {@link #tearDown()}. The
   * manager owns a background refresh executor, so leaking instances
   * leaks threads across the suite.
   */
  private final List<AbfsSessionManager> managers = new ArrayList<>();

  @BeforeEach
  public void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    when(client.getAccountName()).thenReturn(ACCOUNT_NAME);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionRefreshThresholdSeconds())
        .thenReturn(REFRESH_THRESHOLD_SECONDS);
    when(configuration.getSessionFallbackDurationSeconds())
        .thenReturn(FALLBACK_DURATION_SECONDS);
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

  // =========================================================================
  // Proactive refresh
  // =========================================================================

  /**
   * Verify that a request inside the refresh-skew window returns the
   * still-valid cached credentials immediately and triggers exactly one
   * background refresh that eventually replaces the cache with the
   * newly-minted session.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRefreshReplacesCachedSessionAfterSkew() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant firstExpiry = t0.plusSeconds(300);
    final Instant insideSkew = firstExpiry.minusSeconds(30);
    // The refreshed session must itself sit outside the skew window, so
    // that observing the cache cannot trigger a further refresh.
    final Instant secondExpiry =
        insideSkew.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> {
      final int n = callCount.incrementAndGet();
      return n == 1
          ? newSession("token-original", firstExpiry)
          : newSession("token-refreshed", secondExpiry);
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);
    assertThat(original.getSessionToken()).isEqualTo("token-original");

    // Enter the refresh-skew window and request again.
    clock.setTo(insideSkew);
    final SessionKeyCredentials duringSkew =
        mgr.getSessionCredentials(tracingContext);

    // The caller must observe the still-valid cached credentials
    // immediately, not the background-refresh result.
    assertThat(duringSkew).isSameAs(original);

    // Poll the cache directly: calling the public API here would be a
    // second observation that could itself schedule work.
    awaitCachedToken(mgr, "token-refreshed");

    final SessionKeyCredentials afterRefresh =
        mgr.getSessionCredentials(tracingContext);
    assertThat(afterRefresh).isNotSameAs(original);
    assertThat(afterRefresh.getSessionToken()).isEqualTo("token-refreshed");

    // The refresh guard must coalesce: exactly one create for the mint
    // plus one for the refresh.
    assertThat(callCount.get()).isEqualTo(2);
  }

  /**
   * Verify that the refreshed expiry is published together with the
   * refreshed credentials. Guards against the torn-read window that
   * exists when credentials and expiry live in separate atomics.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRefreshPublishesCredentialsAndExpiryTogether()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant firstExpiry = t0.plusSeconds(300);
    final Instant insideSkew = firstExpiry.minusSeconds(30);
    final Instant secondExpiry =
        insideSkew.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> callCount.incrementAndGet() == 1
        ? newSession("token-original", firstExpiry)
        : newSession("token-refreshed", secondExpiry))
        .when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    mgr.getSessionCredentials(tracingContext);
    assertThat(mgr.getCachedExpiryForTesting()).isEqualTo(firstExpiry);

    clock.setTo(insideSkew);
    mgr.getSessionCredentials(tracingContext);

    awaitCachedToken(mgr, "token-refreshed");

    // Credentials and expiry must have moved as one snapshot.
    assertThat(mgr.getCachedCredentialsForTesting().getSessionToken())
        .isEqualTo("token-refreshed");
    assertThat(mgr.getCachedExpiryForTesting()).isEqualTo(secondExpiry);
  }

  /**
   * Verify that a request outside the refresh-skew window does not
   * trigger a background refresh. Guards against premature refresh that
   * would generate needless service load.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRefreshDoesNotFireOutsideSkewWindow() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant wellBeforeSkew =
        expiry.minusSeconds(REFRESH_THRESHOLD_SECONDS + 60L);

    when(client.createSession(any()))
        .thenReturn(newSession("token-original", expiry));

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    mgr.getSessionCredentials(tracingContext);

    // Advance the clock, but stay outside the refresh window.
    clock.setTo(wellBeforeSkew);
    final SessionKeyCredentials cached =
        mgr.getSessionCredentials(tracingContext);
    assertThat(cached).isNotNull();

    // Give any background task a chance to run. If a refresh were
    // spawned, it would land here.
    Thread.sleep(100);

    verify(client, times(1)).createSession(any());
    assertThat(mgr.isRefreshPendingForTesting()).isFalse();
  }

  /**
   * Verify that the refresh fires at the exact skew boundary. The
   * manager treats {@code now == expiry - refreshSkew} as inside the
   * window, so the boundary instant must schedule a refresh.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRefreshFiresExactlyAtSkewBoundary() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant boundary =
        expiry.minusSeconds(REFRESH_THRESHOLD_SECONDS);
    final Instant secondExpiry =
        boundary.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> callCount.incrementAndGet() == 1
        ? newSession("token-original", expiry)
        : newSession("token-boundary", secondExpiry))
        .when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    mgr.getSessionCredentials(tracingContext);

    clock.setTo(boundary);
    mgr.getSessionCredentials(tracingContext);

    awaitCachedToken(mgr, "token-boundary");
    assertThat(callCount.get()).isEqualTo(2);
  }

  /**
   * Verify that a background refresh failure preserves the still-valid
   * cached session. Callers must continue to observe the cached
   * credentials for as long as they have not truly expired.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRefreshFailurePreservesStillValidCachedSession()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant insideSkew = expiry.minusSeconds(30);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> {
      if (callCount.incrementAndGet() == 1) {
        return newSession("token-original", expiry);
      }
      throw new AbfsDriverException("refresh failure",
          new RuntimeException("service transient error"));
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);
    assertThat(original.getSessionToken()).isEqualTo("token-original");

    // Enter the refresh window; spawn the doomed background refresh.
    clock.setTo(insideSkew);
    final SessionKeyCredentials duringRefresh =
        mgr.getSessionCredentials(tracingContext);
    assertThat(duringRefresh).isSameAs(original);

    awaitRefreshSettled(mgr, callCount, 2);

    // The cache must still hold the original: a refresh failure is
    // best-effort and must not wipe still-valid credentials, nor arm
    // the fallback window.
    assertThat(mgr.getCachedCredentialsForTesting()).isSameAs(original);
    assertThat(mgr.getFallbackUntilForTesting()).isEqualTo(Instant.EPOCH);
  }

  /**
   * Verify that a failed background refresh does not permanently disable
   * subsequent refresh attempts. Once the first attempt has settled, the
   * next call inside the skew window must schedule another attempt.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSubsequentRefreshAttemptsAllowedAfterFailure()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant insideSkew1 = expiry.minusSeconds(30);
    // A second later, still inside the skew window.
    final Instant insideSkew2 = insideSkew1.plusSeconds(1);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> {
      final int n = callCount.incrementAndGet();
      if (n == 1) {
        return newSession("token-original", expiry);
      }
      if (n == 2) {
        throw new AbfsDriverException("first refresh failed",
            new RuntimeException("transient"));
      }
      return newSession("token-refreshed",
          insideSkew2.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L));
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    mgr.getSessionCredentials(tracingContext);

    // First refresh attempt: fails.
    clock.setTo(insideSkew1);
    mgr.getSessionCredentials(tracingContext);

    // Wait for the attempt to run *and* for the refresh guard to be
    // released. Waiting only on the wire call would race the guard,
    // causing the second request below to skip scheduling.
    awaitRefreshSettled(mgr, callCount, 2);

    // Second refresh attempt must be allowed.
    clock.setTo(insideSkew2);
    mgr.getSessionCredentials(tracingContext);

    awaitCachedToken(mgr, "token-refreshed");
    assertThat(callCount.get()).isEqualTo(3);
  }

  /**
   * Verify that a burst of concurrent requests inside the refresh-skew
   * window is coalesced into exactly one background refresh. Without the
   * refresh guard, every request in the window schedules its own Create
   * Session call.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testConcurrentSkewRequestsTriggerSingleRefresh()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant firstExpiry = t0.plusSeconds(300);
    final Instant insideSkew = firstExpiry.minusSeconds(30);
    final Instant secondExpiry =
        insideSkew.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L);

    final Semaphore holdRefresh = new Semaphore(0);
    final CountDownLatch refreshStarted = new CountDownLatch(1);
    final AtomicInteger callCount = new AtomicInteger();

    doAnswer(inv -> {
      if (callCount.incrementAndGet() == 1) {
        return newSession("token-original", firstExpiry);
      }
      refreshStarted.countDown();
      // Hold the refresh open for the duration of the burst so the
      // guard cannot be released and re-acquired mid-test.
      holdRefresh.acquire();
      return newSession("token-refreshed", secondExpiry);
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);

    clock.setTo(insideSkew);

    final int workerThreads = 16;
    final CyclicBarrier startBarrier = new CyclicBarrier(workerThreads);
    final CountDownLatch done = new CountDownLatch(workerThreads);
    final AtomicReference<Throwable> firstError = new AtomicReference<>();

    final ExecutorService pool = daemonPool(workerThreads, "skew-burst");
    try {
      for (int i = 0; i < workerThreads; i++) {
        pool.submit(() -> {
          try {
            startBarrier.await();
            // Every caller must be served the cached credentials
            // without blocking on the in-flight refresh.
            assertThat(mgr.getSessionCredentials(tracingContext))
                .isSameAs(original);
          } catch (Throwable t) {
            firstError.compareAndSet(null, t);
          } finally {
            done.countDown();
          }
        });
      }
      assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
    } finally {
      holdRefresh.release(workerThreads + 1);
      shutdownPool(pool);
    }

    assertThat(firstError.get()).isNull();

    awaitCachedToken(mgr, "token-refreshed");
    assertThat(refreshStarted.getCount()).isZero();

    // One mint plus exactly one coalesced refresh, regardless of how
    // many callers observed the skew window.
    assertThat(callCount.get()).isEqualTo(2);
  }

  // =========================================================================
  // Create Session single-flight
  // =========================================================================

  /**
   * Verify that a burst of concurrent requests against a cold cache
   * issues exactly one Create Session call, with all other callers
   * joining the same in-flight future.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testConcurrentColdCacheRequestsIssueSingleCreate()
      throws Exception {
    final Instant expiry = Instant.now().plusSeconds(3600);
    final AtomicInteger callCount = new AtomicInteger();

    doAnswer(inv -> {
      callCount.incrementAndGet();
      // Stay in flight long enough for the other callers to arrive and
      // observe the single-flight future.
      Thread.sleep(200);
      return newSession("token-single-flight", expiry);
    }).when(client).createSession(any());

    final AbfsSessionManager mgr = newManager();

    final int workerThreads = 16;
    final CyclicBarrier startBarrier = new CyclicBarrier(workerThreads);
    final CountDownLatch done = new CountDownLatch(workerThreads);
    final AtomicReference<Throwable> firstError = new AtomicReference<>();
    final AtomicInteger nonNullResults = new AtomicInteger();

    final ExecutorService pool = daemonPool(workerThreads, "cold-burst");
    try {
      for (int i = 0; i < workerThreads; i++) {
        pool.submit(() -> {
          try {
            startBarrier.await();
            final SessionKeyCredentials creds =
                mgr.getSessionCredentials(tracingContext);
            if (creds != null) {
              nonNullResults.incrementAndGet();
            }
          } catch (Throwable t) {
            firstError.compareAndSet(null, t);
          } finally {
            done.countDown();
          }
        });
      }
      assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
    } finally {
      shutdownPool(pool);
    }

    assertThat(firstError.get()).isNull();
    assertThat(nonNullResults.get()).isEqualTo(workerThreads);
    assertThat(callCount.get()).isEqualTo(1);
  }

  /**
   * Verify that concurrent cold-cache requests fall back
   * to OAuth when Create Session fails.
   */
  @Test
  public void testConcurrentColdCacheFailureFallsBackToOAuth()
      throws Exception {
    final int workerThreads = 16;
    final AtomicInteger callCount = new AtomicInteger();
    final AtomicInteger nullResults = new AtomicInteger();
    final AtomicReference<Throwable> firstError = new AtomicReference<>();
    final CyclicBarrier startBarrier = new CyclicBarrier(workerThreads);
    final CountDownLatch done = new CountDownLatch(workerThreads);

    doAnswer(inv -> {callCount.incrementAndGet();
      // Allow concurrent callers to join the in-flight creation.
      Thread.sleep(200);
      throw newAbfsRestOperationException(
          403, "FeatureNotEnabled",
          "The feature is not enabled for this account.");
    }).when(client).createSession(any());
    final AbfsSessionManager mgr = newManager();
    final ExecutorService pool = daemonPool(workerThreads, "cold-failure");
    try {
      for (int i = 0; i < workerThreads; i++) {
        pool.submit(() -> {
          try {startBarrier.await();

            final SessionKeyCredentials creds = mgr.getSessionCredentials(tracingContext);
            if (creds == null) {
              nullResults.incrementAndGet();
            }
          } catch (Throwable t) {
            firstError.compareAndSet(null, t);
          } finally {
            done.countDown();
          }
        });
      }
      assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
    } finally {
      shutdownPool(pool);
    }
    assertThat(firstError.get()).isNull();
    assertThat(nullResults.get()).isEqualTo(workerThreads);
    assertThat(callCount.get()).isEqualTo(1);
    assertThat(mgr.getCachedCredentialsForTesting()).isNull();
    assertThat(mgr.getFallbackUntilForTesting()).isAfter(Instant.EPOCH);
    verify(client, times(1)).createSession(any());
  }

  // =========================================================================
  // Cache lifetime
  // =========================================================================

  /**
   * Verify that a single Create Session response is reused across a long
   * series of {@code getSessionCredentials} calls until the cached
   * session actually expires. Proves that the cache is not silently
   * wiped by request volume or lifecycle events.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionPersistsUntilExactExpiry() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant justBeforeSkew =
        expiry.minusSeconds(REFRESH_THRESHOLD_SECONDS + 1L);
    final Instant afterExpiry = expiry.plusSeconds(1);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> callCount.incrementAndGet() == 1
        ? newSession("token-1", expiry)
        : newSession("token-2", expiry.plusSeconds(300)))
        .when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    // Mint at t0.
    final SessionKeyCredentials first =
        mgr.getSessionCredentials(tracingContext);

    // Fifty requests spanning most of the session's lifetime: all must
    // be served from the same cached instance.
    final long stepSeconds =
        (justBeforeSkew.getEpochSecond() - t0.getEpochSecond()) / 50;
    for (int i = 0; i < 50; i++) {
      clock.setTo(t0.plusSeconds(stepSeconds * i));
      assertThat(mgr.getSessionCredentials(tracingContext))
          .isSameAs(first);
    }

    // Exactly one Create Session call issued so far.
    verify(client, times(1)).createSession(any());

    // At the expiry instant the cached session is considered expired:
    // the manager tests now.isBefore(expiry), and equality is "not
    // before", so the cache is invalid.
    clock.setTo(expiry);
    assertThat(mgr.getSessionCredentials(tracingContext).getSessionToken())
        .isEqualTo("token-2");
    verify(client, times(2)).createSession(any());

    // After expiry, calls continue to serve the freshly-minted second
    // session: no drift back to the first.
    clock.setTo(afterExpiry);
    assertThat(mgr.getSessionCredentials(tracingContext).getSessionToken())
        .isEqualTo("token-2");
  }

  // =========================================================================
  // Create Session retry
  // =========================================================================

  /**
   * Persistent HTTP 503 responses exhaust exactly one REST retry budget
   * before the caller falls back to OAuth.
   */
  @Test
  public void testCreateSessionRetriesRecoverableFailureUpToMaxCount()
      throws Exception {
    final int retryIntervalSeconds = 1;
    when(configuration.getSessionMaxRetryCount())
        .thenReturn(DEFAULT_MAX_RETRY_COUNT);
    when(configuration.getSessionRetryIntervalSeconds())
        .thenReturn(retryIntervalSeconds);
    when(client.getAbfsConfiguration()).thenReturn(configuration);
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.getAccessToken()).thenReturn("Bearer test-token");
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getIntercept())
        .thenReturn(mock(AbfsThrottlingIntercept.class));
    final ExponentialRetryPolicy normalPolicy =
        mock(ExponentialRetryPolicy.class);
    when(client.getExponentialRetryPolicy()).thenReturn(normalPolicy);
    when(client.getRetryPolicy(nullable(String.class)))
        .thenReturn(normalPolicy);
    final CreateSessionRetryPolicy retryPolicy =
        new CreateSessionRetryPolicy(configuration);
    when(client.getCreateSessionRetryPolicy()).thenReturn(retryPolicy);

    final AbfsSessionManager mgr = newManager();
    when(client.getSessionManager()).thenReturn(mgr);
    final Thread caller = Thread.currentThread();
    final AtomicInteger attempts = new AtomicInteger();
    final AbfsHttpOperation http = mock(AbfsHttpOperation.class);
    when(http.getStatusCode())
        .thenReturn(HttpURLConnection.HTTP_UNAVAILABLE);
    when(http.getStorageErrorCode()).thenReturn("ServerBusy");
    when(http.getStorageErrorMessage()).thenReturn("The server is busy.");
    when(http.getRequestProperties()).thenReturn(Collections.emptyMap());

    final byte[] body = new byte[0];
    final AbfsRestOperation op = spy(new AbfsRestOperation(
        AbfsRestOperationType.CreateSession, client, "POST",
        new URL("https://myaccount.blob.core.windows.net/container"
            + "?restype=container&comp=session"),
        new ArrayList<>(), body, 0, body.length, null, configuration));
    doReturn(null).when(op).getClientLatency();
    doReturn(tracingContext).when(op).createNewTracingContext(any());
    doAnswer(inv -> {
      assertThat(Thread.currentThread()).isSameAs(caller);
      assertThat(attempts.incrementAndGet())
          .isLessThanOrEqualTo(DEFAULT_MAX_RETRY_COUNT + 1);
      return http;
    }).when(op).createHttpOperation();
    doAnswer(inv -> {
      op.execute(inv.getArgument(0));
      throw new AssertionError("Persistent 503 must fail Create Session");
    }).when(client).createSession(any());

    final long start = System.nanoTime();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(
        System.nanoTime() - start);

    assertThat(attempts.get()).isEqualTo(DEFAULT_MAX_RETRY_COUNT + 1);
    verify(op, times(DEFAULT_MAX_RETRY_COUNT + 1)).createHttpOperation();
    verify(http, times(DEFAULT_MAX_RETRY_COUNT + 1))
        .processResponse(body, 0, body.length);
    verify(client, times(1)).createSession(any());
    assertThat(elapsedMillis).isBetween(3000L, 10000L);
    assertThat(mgr.getFallbackUntilForTesting()).isAfter(Instant.EPOCH);
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    verify(client, times(1)).createSession(any());
  }

  /** Verify that the manager does not retry a terminal REST failure. */
  @Test
  public void testCreateSessionDoesNotRetryNonRecoverableFailure()
      throws Exception {
    when(client.createSession(any()))
        .thenThrow(newAbfsRestOperationException(
            403, "FeatureNotEnabled", "Session auth is not enabled."));
    final AbfsSessionManager mgr = newManager();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    verify(client, times(1)).createSession(any());
    assertThat(mgr.getFallbackUntilForTesting()).isAfter(Instant.EPOCH);
  }

  /**
   * Verify that an unexpected {@link RuntimeException} from Create
   * Session is not retried and does not fail the caller's request. The
   * manager arms fallback and returns {@code null} so that the request
   * proceeds over OAuth.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testRuntimeExceptionFallsBackToOAuthWithoutRetry()
      throws Exception {
    when(client.createSession(any()))
        .thenThrow(new IllegalStateException("unexpected parser state"));

    final AbfsSessionManager mgr = newManager();

    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();

    verify(client, times(1)).createSession(any());
    assertThat(mgr.getFallbackUntilForTesting())
        .isAfter(Instant.EPOCH);
  }

  /** Verify that failure to construct the signer arms OAuth fallback. */
  @Test
  public void testInvalidSessionKeyArmsFallback() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final MutableClock clock = new MutableClock(t0);
    when(client.createSession(any())).thenReturn(new SessionCredentials(
        "id-invalid-key", "token-invalid-key", new byte[0], AUTH_TYPE,
        t0.plusSeconds(300)));

    final AbfsSessionManager mgr = newManager(clock);
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    assertThat(mgr.getCachedCredentialsForTesting()).isNull();
    assertThat(mgr.getFallbackUntilForTesting())
        .isEqualTo(t0.plusSeconds(FALLBACK_DURATION_SECONDS));

    for (int i = 0; i < 5; i++) {
      assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    }
    verify(client, times(1)).createSession(any());
  }

  // =========================================================================
  // OAuth fallback window
  // =========================================================================

  /**
   * Fallback suppresses further Create Session attempts
   * after the retry budget is exhausted.
   */
  @Test
  public void testFallbackWindowSuppressesAttemptsAfterRetriesExhausted()
      throws Exception {
    when(client.createSession(any()))
        .thenThrow(newAbfsRestOperationException(
            503, "ServerBusy", "busy"));
    final AbfsSessionManager mgr = newManager();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    for (int i = 0; i < 20; i++) {
      assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    }
    verify(client, times(1)).createSession(any());
  }

  /**
   * Session creation resumes after the OAuth fallback
   * window expires.
   */
  @Test
  public void testFallbackWindowExpiresAndAllowsFreshAttempt()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant afterWindow = t0.plusSeconds(FALLBACK_DURATION_SECONDS + 1L);
    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> {
      if (callCount.incrementAndGet() == 1) {
        throw newAbfsRestOperationException(
            503, "ServerBusy", "busy");
      }
      return newSession(
          "token-after-fallback",
          afterWindow.plusSeconds(3600));
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    verify(client, times(1)).createSession(any());
    clock.setTo(afterWindow);
    final SessionKeyCredentials creds = mgr.getSessionCredentials(tracingContext);
    assertThat(creds).isNotNull();
    assertThat(creds.getSessionToken()).isEqualTo("token-after-fallback");
    verify(client, times(2)).createSession(any());
  }

  /**
   * Successful session creation clears the previous
   * OAuth fallback window.
   */
  @Test
  public void testSuccessfulCreateClearsFallbackWindow()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant afterWindow = t0.plusSeconds(FALLBACK_DURATION_SECONDS + 1L);
    final AtomicInteger callCount = new AtomicInteger();

    doAnswer(inv -> {
      if (callCount.incrementAndGet() == 1) {
        throw newAbfsRestOperationException(
            503, "ServerBusy", "busy");
      }
      return newSession(
          "token-recovered",
          afterWindow.plusSeconds(3600));
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();

    assertThat(mgr.getFallbackUntilForTesting()).isAfter(Instant.EPOCH);
    clock.setTo(afterWindow);
    assertThat(mgr.getSessionCredentials(tracingContext)).isNotNull();
    assertThat(mgr.getFallbackUntilForTesting()).isEqualTo(Instant.EPOCH);
    verify(client, times(2)).createSession(any());
  }

  // =========================================================================
  // Invalidation
  // =========================================================================

  /**
   * Verify that when invalidation runs while a background refresh is in
   * flight, the manager reaches a stable state without deadlock. Invalidation
   * must clear the old session without discarding the fresh session returned
   * by the in-flight refresh. The next request must reuse that session.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testInvalidateDuringRefreshReachesStableState()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant firstExpiry = t0.plusSeconds(300);
    final Instant insideSkew = firstExpiry.minusSeconds(30);
    final Instant secondExpiry =
        insideSkew.plusSeconds(REFRESH_THRESHOLD_SECONDS + 300L);

    final Semaphore holdRefresh = new Semaphore(0);
    final CountDownLatch refreshStarted = new CountDownLatch(1);
    final AtomicInteger callCount = new AtomicInteger();

    doAnswer(inv -> {
      final int n = callCount.incrementAndGet();
      if (n == 1) {
        return newSession("token-original", firstExpiry);
      }
      refreshStarted.countDown();
      if (n == 2) {
        holdRefresh.acquire();
      }
      return newSession("token-refreshed-" + n, secondExpiry);
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);
    assertThat(original).isNotNull();
    clock.setTo(insideSkew);
    mgr.getSessionCredentials(tracingContext);
    try {
      assertThat(refreshStarted.await(5, TimeUnit.SECONDS)).isTrue();
      mgr.invalidateCurrentSession(original);
      assertThat(mgr.getCachedCredentialsForTesting()).isNull();
    } finally {
      holdRefresh.release();
    }
    awaitRefreshSettled(mgr, callCount, 2);
    final SessionKeyCredentials refreshed = mgr.getCachedCredentialsForTesting();
    assertThat(refreshed).isNotNull().isNotSameAs(original);
    assertThat(refreshed.getSessionToken()).isEqualTo("token-refreshed-2");
    assertThat(mgr.getCachedExpiryForTesting()).isEqualTo(secondExpiry);
    assertThat(mgr.getSessionCredentials(tracingContext)).isSameAs(refreshed);
    verify(client, times(2)).createSession(any());
  }

  /**
   * Verify that invalidating an empty cache is a no-op and that the next
   * request mints a fresh session.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testInvalidateOnEmptyCacheIsIdempotent() throws Exception {
    final Instant expiry = Instant.now().plusSeconds(3600);
    when(client.createSession(any()))
        .thenReturn(newSession("token-fresh", expiry));

    final AbfsSessionManager mgr = newManager();

    mgr.invalidateCurrentSession(mgr.getCachedCredentialsForTesting());
    mgr.invalidateCurrentSession(mgr.getCachedCredentialsForTesting());

    verify(client, never()).createSession(any());
    assertThat(mgr.getCachedCredentialsForTesting()).isNull();

    final SessionKeyCredentials creds =
        mgr.getSessionCredentials(tracingContext);
    assertThat(creds.getSessionToken()).isEqualTo("token-fresh");
    verify(client, times(1)).createSession(any());
  }

  /**
   * Verify that concurrent invalidation and get calls make forward
   * progress: no deadlocks, no unhandled exceptions, and every get
   * returns a definite result.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testConcurrentInvalidateAndGetCallsMakeForwardProgress()
      throws Exception {
    final Instant expiry = Instant.now().plusSeconds(3600);
    when(client.createSession(any()))
        .thenAnswer(inv -> newSession("token-cycle", expiry));

    final AbfsSessionManager mgr = newManager();

    final int workerThreads = 16;
    final int iterations = 50;
    final CyclicBarrier startBarrier = new CyclicBarrier(workerThreads);
    final AtomicInteger definedResults = new AtomicInteger();
    final AtomicReference<Throwable> firstError = new AtomicReference<>();

    final ExecutorService pool = daemonPool(workerThreads, "race");
    try {
      final CountDownLatch done = new CountDownLatch(workerThreads);
      for (int i = 0; i < workerThreads; i++) {
        final boolean isInvalidator = i % 2 == 0;
        pool.submit(() -> {
          try {
            startBarrier.await();
            for (int j = 0; j < iterations; j++) {
              if (isInvalidator) {
                mgr.invalidateCurrentSession(mgr.getSessionCredentials(tracingContext));
              } else {
                mgr.getSessionCredentials(tracingContext);
                definedResults.incrementAndGet();
              }
            }
          } catch (Throwable t) {
            firstError.compareAndSet(null, t);
          } finally {
            done.countDown();
          }
        });
      }
      assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
    } finally {
      shutdownPool(pool);
    }

    assertThat(firstError.get()).isNull();
    assertThat(definedResults.get())
        .isEqualTo(iterations * (workerThreads / 2));
  }

  // =========================================================================
  // Configuration gating and tracing
  // =========================================================================

  /**
   * Verify that a manager with session authentication disabled never
   * touches the wire and always defers to OAuth.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testDisabledSessionAuthNeverCallsCreateSession()
      throws Exception {
    when(configuration.isSessionAuthEnabled()).thenReturn(false);

    final AbfsSessionManager mgr = newManager();

    assertThat(mgr.isEnabled()).isFalse();
    assertThat(mgr.getSessionCredentials(tracingContext)).isNull();
    assertThat(mgr.isEligible(operation("GET",
        "https://myaccount.blob.core.windows.net/container/blob")))
        .isFalse();

    verify(client, never()).createSession(any());
  }

  /** Verify that foreground creation has its own Create Session context. */
  @Test
  public void testForegroundCreateSessionUsesDistinctTracingContext()
      throws Exception {
    final String correlationId = "session-foreground";
    final String fileSystemId = UUID.randomUUID().toString();
    final TracingContext caller = new TracingContext(correlationId,
        fileSystemId, FSOperationType.READ,
        TracingHeaderFormat.ALL_ID_FORMAT, null);
    caller.setRetryCount(2);
    when(client.createSession(any())).thenReturn(
        newSession("token-traced", Instant.now().plusSeconds(3600)));

    final AbfsSessionManager mgr = newManager();
    assertThat(mgr.getSessionCredentials(caller)).isNotNull();
    final ArgumentCaptor<TracingContext> captor =
        ArgumentCaptor.forClass(TracingContext.class);
    verify(client).createSession(captor.capture());
    final TracingContext actual = captor.getValue();
    assertThat(actual).isNotSameAs(caller);
    assertThat(actual.getOpType()).isEqualTo(FSOperationType.CREATE_SESSION);
    assertThat(actual.getRetryCount()).isZero();
    assertThat(caller.getOpType()).isEqualTo(FSOperationType.READ);
    assertThat(caller.getRetryCount()).isEqualTo(2);

    final AbfsHttpOperation http = mock(AbfsHttpOperation.class);
    when(http.getTracingContextSuffix()).thenReturn("");
    actual.constructHeader(http, null, "CSR");
    final ArgumentCaptor<String> header = ArgumentCaptor.forClass(String.class);
    verify(http).setRequestProperty(
        eq(HttpHeaderConfigurations.X_MS_CLIENT_REQUEST_ID),
        header.capture());
    new TracingHeaderValidator(correlationId, fileSystemId,
        FSOperationType.CREATE_SESSION, false, 0)
        .callTracingHeaderValidator(header.getValue(),
            TracingHeaderFormat.ALL_ID_FORMAT);
    assertThat(caller.getHeader()).isEmpty();
  }

  /** Verify that asynchronous refresh owns its tracing context and header. */
  @Test
  public void testBackgroundRefreshUsesDistinctTracingContext()
      throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final String correlationId = "session-background";
    final String fileSystemId = UUID.randomUUID().toString();
    final TracingHeaderValidator callerValidator = new TracingHeaderValidator(
        correlationId, fileSystemId, FSOperationType.READ, false, 0);
    final TracingContext caller = new TracingContext(correlationId,
        fileSystemId, FSOperationType.READ,
        TracingHeaderFormat.ALL_ID_FORMAT, callerValidator);
    final Thread callerThread = Thread.currentThread();
    final AtomicReference<Thread> refreshThread = new AtomicReference<>();
    final AtomicReference<TracingContext> refreshContext = new AtomicReference<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger calls = new AtomicInteger();
    final CountDownLatch refreshDone = new CountDownLatch(1);
    final AbfsHttpOperation http = mock(AbfsHttpOperation.class);
    when(http.getTracingContextSuffix()).thenReturn("");

    doAnswer(inv -> {
      if (calls.incrementAndGet() == 1) {
        return newSession("token-original", expiry);
      }
      try {
        final TracingContext context = inv.getArgument(0);
        refreshContext.set(context);
        refreshThread.set(Thread.currentThread());
        context.constructHeader(http, null, "CSR");
        return newSession("token-refreshed", expiry.plusSeconds(300));
      } catch (Throwable t) {
        failure.set(t);
        throw t;
      } finally {
        refreshDone.countDown();
      }
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);
    final SessionKeyCredentials original = mgr.getSessionCredentials(caller);
    assertThat(original).isNotNull();
    clock.setTo(expiry.minusSeconds(30));
    assertThat(mgr.getSessionCredentials(caller)).isSameAs(original);
    assertThat(refreshDone.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(failure.get()).isNull();
    awaitRefreshSettled(mgr, calls, 2);

    assertThat(refreshThread.get()).isNotNull().isNotSameAs(callerThread);
    assertThat(refreshContext.get()).isNotNull().isNotSameAs(caller);
    assertThat(refreshContext.get().getOpType())
        .isEqualTo(FSOperationType.CREATE_SESSION);
    assertThat(refreshContext.get().getRetryCount()).isZero();
    final ArgumentCaptor<String> header = ArgumentCaptor.forClass(String.class);
    verify(http).setRequestProperty(
        eq(HttpHeaderConfigurations.X_MS_CLIENT_REQUEST_ID),
        header.capture());
    new TracingHeaderValidator(correlationId, fileSystemId,
        FSOperationType.CREATE_SESSION, false, 0)
        .callTracingHeaderValidator(header.getValue(),
            TracingHeaderFormat.ALL_ID_FORMAT);

    // The original context and its listener must still describe the read.
    assertThat(caller.getOpType()).isEqualTo(FSOperationType.READ);
    assertThat(caller.getRetryCount()).isZero();
    assertThat(caller.getHeader()).isEmpty();
    final AbfsHttpOperation readHttp = mock(AbfsHttpOperation.class);
    when(readHttp.getTracingContextSuffix()).thenReturn("");
    caller.constructHeader(readHttp, null, "EXP");
    verify(client, times(2)).createSession(any());
  }

  // =========================================================================
  // Operation eligibility
  // =========================================================================

  /**
   * Verify that a plain blob-level GET is eligible for session
   * authentication.
   *
   * @throws Exception if the test URL cannot be constructed.
   */
  @Test
  public void testEligibilityAcceptsBlobLevelGet() throws Exception {
    assertThat(AbfsSessionManager.supportsSession(operation("GET",
        "https://myaccount.blob.core.windows.net/container/dir/blob.txt")))
        .isTrue();
  }

  /**
   * Verify that HEAD is rejected. HEAD is deliberately excluded from
   * session authentication and must continue to use OAuth; this test
   * exists so that the exclusion is not silently reverted.
   *
   * @throws Exception if the test URL cannot be constructed.
   */
  @Test
  public void testEligibilityRejectsHead() throws Exception {
    assertThat(AbfsSessionManager.supportsSession(operation("HEAD",
        "https://myaccount.blob.core.windows.net/container/blob")))
        .isFalse();
  }

  /**
   * Verify that mutating methods are rejected.
   *
   * @throws Exception if the test URL cannot be constructed.
   */
  @Test
  public void testEligibilityRejectsMutatingMethods() throws Exception {
    final String url =
        "https://myaccount.blob.core.windows.net/container/blob";
    for (String method : new String[] {"PUT", "POST", "DELETE", "PATCH"}) {
      assertThat(AbfsSessionManager.supportsSession(operation(method, url)))
          .as("method %s must not be session-eligible", method)
          .isFalse();
    }
  }

  /**
   * Verify that a {@code comp} query parameter disqualifies an
   * operation, in every position and with or without a value, while a
   * parameter that merely starts with {@code comp} does not.
   *
   * @throws Exception if the test URL cannot be constructed.
   */
  @Test
  public void testEligibilityHandlesCompParameterVariants()
      throws Exception {
    final String base =
        "https://myaccount.blob.core.windows.net/container/blob";

    // Disqualifying forms.
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?comp=list"))).isFalse();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?restype=container&comp=list"))).isFalse();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?COMP=metadata"))).isFalse();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?comp&x=1"))).isFalse();

    // Not a comp parameter: must remain eligible.
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?composed=x"))).isTrue();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?x=comp"))).isTrue();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", base + "?x=1&composite=2"))).isTrue();
  }

  /**
   * Verify that container-level and directory-style paths are rejected:
   * session authentication applies to blobs only.
   *
   * @throws Exception if the test URL cannot be constructed.
   */
  @Test
  public void testEligibilityRejectsNonBlobPaths() throws Exception {
    final String host = "https://myaccount.blob.core.windows.net";

    // Container root, with and without a trailing slash.
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", host + "/container"))).isFalse();
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", host + "/container/"))).isFalse();

    // Account root.
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", host + "/"))).isFalse();

    // Directory-style path with a trailing slash.
    assertThat(AbfsSessionManager.supportsSession(
        operation("GET", host + "/container/dir/"))).isFalse();
  }

  /**
   * Verify the defensive null paths: a null operation and an operation
   * carrying a null URL are both ineligible rather than throwing.
   */
  @Test
  public void testEligibilityHandlesNullInputs() {
    assertThat(AbfsSessionManager.supportsSession(null)).isFalse();

    final AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn("GET");
    when(op.getUrl()).thenReturn(null);
    assertThat(AbfsSessionManager.supportsSession(op)).isFalse();
  }

  /**
   * Verify that a closed manager stops scheduling background refreshes.
   * A request entering the refresh-skew window after {@code close()}
   * must still be served the cached credentials, but must not issue a
   * further Create Session call.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testCloseStopsSchedulingRefresh() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant insideSkew = expiry.minusSeconds(30);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> {
      callCount.incrementAndGet();
      return newSession("token-original", expiry);
    }).when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);
    assertThat(callCount.get()).isEqualTo(1);

    mgr.close();

    // Enter the refresh-skew window after close.
    clock.setTo(insideSkew);
    final SessionKeyCredentials afterClose =
        mgr.getSessionCredentials(tracingContext);

    // The cache is still valid, so the caller is served rather than
    // pushed to OAuth.
    assertThat(afterClose).isSameAs(original);

    // Give a stray background task a chance to land, then confirm none
    // was scheduled and the guard was not left armed.
    Thread.sleep(200);
    assertThat(callCount.get()).isEqualTo(1);
    assertThat(mgr.isRefreshPendingForTesting()).isFalse();
    verify(client, times(1)).createSession(any());
  }

  /**
   * Characterize session refresh behavior when the client clock is
   * ahead of the server by more than the session lifetime minus the
   * refresh threshold.
   *
   * The manager compares the absolute server-reported expiration
   * against the client clock. Consequently, a freshly minted session
   * may immediately enter the proactive refresh window even though
   * it still has its full lifetime remaining on the server.
   *
   * This test documents the current behavior without introducing
   * server-relative expiration or clock-skew compensation.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionRefreshWhenClientClockAhead()
      throws Exception {
    final Instant serverNow =
        Instant.parse("2026-07-02T10:00:00Z");
    final Instant serverExpiry = serverNow.plusSeconds(300);
    final Instant clientNow = serverNow.plusSeconds(270);

    final AtomicInteger callCount = new AtomicInteger();

    doAnswer(inv -> newSession(
        "token-" + callCount.incrementAndGet(),
        serverExpiry))
        .when(client).createSession(any());

    final MutableClock clock = new MutableClock(clientNow);
    final AbfsSessionManager mgr = newManager(clock);

    // The server has minted a session with a 300-second lifetime,
    // but the client perceives only 30 seconds of remaining validity.
    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);

    assertThat(original)
        .describedAs("Initial session creation should succeed")
        .isNotNull();

    assertThat(original.getSessionToken())
        .isEqualTo("token-1");

    assertThat(mgr.getCachedExpiryForTesting())
        .describedAs("Manager should retain the server-reported expiry")
        .isEqualTo(serverExpiry);

    assertThat(callCount.get()).isEqualTo(1);

    // The next request enters the proactive refresh window even
    // though no server-side time has elapsed.
    final SessionKeyCredentials duringRefresh =
        mgr.getSessionCredentials(tracingContext);

    assertThat(duringRefresh)
        .describedAs("Still-valid cached session should be returned")
        .isSameAs(original);

    awaitCachedToken(mgr, "token-2");

    assertThat(mgr.getCachedCredentialsForTesting())
        .describedAs("Premature refresh should replace the cached session")
        .isNotSameAs(original);

    assertThat(callCount.get())
        .describedAs("Client clock skew should trigger an early refresh")
        .isEqualTo(2);

    assertThat(mgr.getCachedExpiryForTesting())
        .isEqualTo(serverExpiry);

    // The replacement session has the same server-side expiry
    // because the server clock has not advanced. It therefore
    // remains inside the client's proactive refresh window.
    final SessionKeyCredentials refreshed =
        mgr.getCachedCredentialsForTesting();

    assertThat(mgr.getSessionCredentials(tracingContext))
        .isSameAs(refreshed);

    awaitCachedToken(mgr, "token-3");

    assertThat(callCount.get())
        .describedAs("Clock skew can cause repeated premature refreshes")
        .isEqualTo(3);

    verify(client, times(3)).createSession(any());
  }

  /**
   * Characterize session expiration behavior when the client clock
   * is behind the server.
   *
   * Since expiration is evaluated using the client clock, the
   * manager may return cached credentials after the session has
   * already expired on the server.
   *
   * Explicit invalidation must still allow a fresh session to be
   * obtained, as would happen when the service rejects a request
   * signed with expired credentials.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionExpiryWhenClientClockBehind()
      throws Exception {
    final Instant serverNow =
        Instant.parse("2026-07-02T10:00:00Z");
    final Instant serverExpiry = serverNow.plusSeconds(300);
    final long clockSkewSeconds = 120;

    final Instant clientNow =
        serverNow.minusSeconds(clockSkewSeconds);

    final Instant secondExpiry =
        serverExpiry.plusSeconds(300);

    when(client.createSession(any()))
        .thenReturn(newSession("token-original", serverExpiry))
        .thenReturn(newSession("token-refreshed", secondExpiry));

    final MutableClock clock = new MutableClock(clientNow);
    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);

    assertThat(original).isNotNull();

    assertThat(original.getSessionToken())
        .isEqualTo("token-original");

    assertThat(mgr.getCachedExpiryForTesting())
        .isEqualTo(serverExpiry);

    // Advance both clocks by the session lifetime. The session
    // has expired on the server, but the client clock is still
    // 120 seconds behind the server-reported expiration.
    clock.setTo(serverExpiry.minusSeconds(clockSkewSeconds));

    final SessionKeyCredentials atServerExpiry =
        mgr.getSessionCredentials(tracingContext);

    assertThat(atServerExpiry)
        .describedAs("Current implementation still considers "
            + "the server-expired session valid")
        .isSameAs(original);

    assertThat(mgr.isRefreshPendingForTesting())
        .describedAs("Client still perceives sufficient session lifetime")
        .isFalse();

    verify(client, times(1)).createSession(any());

    // Advance one second beyond the actual server-side expiry.
    // The client still perceives 119 seconds of remaining validity,
    // which is outside the configured refresh threshold.
    clock.setTo(
        serverExpiry.minusSeconds(clockSkewSeconds).plusSeconds(1));

    assertThat(mgr.getSessionCredentials(tracingContext))
        .describedAs("Cached credentials remain usable from "
            + "the client's perspective after server expiry")
        .isSameAs(original);

    assertThat(mgr.isRefreshPendingForTesting()).isFalse();

    verify(client, times(1)).createSession(any());

    // Simulate invalidation following rejection of the expired
    // session credentials by the service.
    mgr.invalidateCurrentSession(original);

    assertThat(mgr.getCachedCredentialsForTesting())
        .describedAs("Invalidated credentials must be removed")
        .isNull();

    final SessionKeyCredentials replacement =
        mgr.getSessionCredentials(tracingContext);

    assertThat(replacement).isNotNull();

    assertThat(replacement)
        .describedAs("Invalidation must force fresh session creation")
        .isNotSameAs(original);

    assertThat(replacement.getSessionToken())
        .isEqualTo("token-refreshed");

    assertThat(mgr.getCachedExpiryForTesting())
        .isEqualTo(secondExpiry);

    verify(client, times(2)).createSession(any());
  }

  /**
   * Verify that a small positive client clock skew does not cause
   * unnecessary session creation while the cached session remains
   * outside the proactive refresh window.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionReuseWithSmallClockSkew()
      throws Exception {
    final Instant serverNow =
        Instant.parse("2026-07-02T10:00:00Z");
    final Instant serverExpiry = serverNow.plusSeconds(300);
    final long clockSkewSeconds = 10;

    final MutableClock clock =
        new MutableClock(serverNow.plusSeconds(clockSkewSeconds));

    when(client.createSession(any()))
        .thenReturn(newSession("token-original", serverExpiry));

    final AbfsSessionManager mgr = newManager(clock);

    final SessionKeyCredentials original =
        mgr.getSessionCredentials(tracingContext);

    assertThat(original).isNotNull();

    assertThat(original.getSessionToken())
        .isEqualTo("token-original");

    assertThat(mgr.getCachedExpiryForTesting())
        .isEqualTo(serverExpiry);

    // Advance time in ten-second increments while remaining
    // outside the proactive refresh window.
    for (int i = 1; i <= 10; i++) {
      clock.setTo(
          serverNow.plusSeconds(clockSkewSeconds + i * 10L));

      final SessionKeyCredentials cached =
          mgr.getSessionCredentials(tracingContext);

      assertThat(cached)
          .describedAs("Request %s should reuse the cached session", i)
          .isSameAs(original);

      assertThat(mgr.isRefreshPendingForTesting())
          .describedAs("Request %s must not trigger refresh", i)
          .isFalse();
    }

    verify(client, times(1)).createSession(any());
  }

  /**
   * Verify that {@code close()} is idempotent and does not throw, so it
   * is safe in a {@code finally} block and safe under a double close
   * from {@code FileSystem.close()}.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testCloseIsIdempotent() throws Exception {
    final Instant expiry = Instant.now().plusSeconds(3600);
    when(client.createSession(any()))
        .thenReturn(newSession("token-original", expiry));

    final AbfsSessionManager mgr = newManager();
    mgr.getSessionCredentials(tracingContext);

    mgr.close();
    mgr.close();

    verify(client, times(1)).createSession(any());
  }

  /**
   * Verify that a closed manager can still mint a session on the
   * caller's thread once the cache has expired. Close disables only the
   * background refresh path, so a filesystem closed concurrently with an
   * in-progress read does not fail that read.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testCloseDoesNotBlockForegroundCreate() throws Exception {
    final Instant t0 = Instant.parse("2026-07-02T10:00:00Z");
    final Instant expiry = t0.plusSeconds(300);
    final Instant afterExpiry = expiry.plusSeconds(1);

    final AtomicInteger callCount = new AtomicInteger();
    doAnswer(inv -> callCount.incrementAndGet() == 1
        ? newSession("token-1", expiry)
        : newSession("token-2", afterExpiry.plusSeconds(3600)))
        .when(client).createSession(any());

    final MutableClock clock = new MutableClock(t0);
    final AbfsSessionManager mgr = newManager(clock);

    mgr.getSessionCredentials(tracingContext);
    mgr.close();

    // The cache has expired, so this must go to the wire on the
    // caller's own thread.
    clock.setTo(afterExpiry);
    final SessionKeyCredentials afterClose =
        mgr.getSessionCredentials(tracingContext);

    assertThat(afterClose.getSessionToken()).isEqualTo("token-2");
    verify(client, times(2)).createSession(any());
  }

  /**
   * Creates a manager backed by the supplied clock and registers it for
   * shutdown in {@link #tearDown()}.
   *
   * @param clock the simulated time source.
   * @return a registered session manager.
   */
  private AbfsSessionManager newManager(final Clock clock) {
    final AbfsSessionManager mgr =
        new AbfsSessionManager(client, configuration, clock);
    managers.add(mgr);
    return mgr;
  }

  /**
   * Creates a manager backed by the system clock and registers it for
   * shutdown in {@link #tearDown()}.
   *
   * @return a registered session manager.
   */
  private AbfsSessionManager newManager() {
    final AbfsSessionManager mgr =
        new AbfsSessionManager(client, configuration);
    managers.add(mgr);
    return mgr;
  }

  /**
   * Waits until the cached session carries the expected token. Polls the
   * cache directly rather than calling
   * {@code getSessionCredentials(...)}, because each such call is itself
   * an observation that could schedule further work and perturb the wire
   * call count under test.
   *
   * @param mgr the manager under test.
   * @param expectedToken the token the refreshed session should carry.
   * @throws Exception if the condition is not met within the timeout.
   */
  private static void awaitCachedToken(final AbfsSessionManager mgr,
      final String expectedToken) throws Exception {
    GenericTestUtils.waitFor(() -> {
      final SessionKeyCredentials cached =
          mgr.getCachedCredentialsForTesting();
      return cached != null
          && expectedToken.equals(cached.getSessionToken());
    }, WAIT_INTERVAL_MILLIS, WAIT_TIMEOUT_MILLIS);
  }

  /**
   * Waits until a background refresh has both issued its wire call and
   * released the refresh guard. Waiting on the call count alone races
   * the guard, because the guard is released only after the refresh task
   * unwinds.
   *
   * @param mgr the manager under test.
   * @param callCount counter incremented by the mocked Create Session.
   * @param expectedCalls the call count to wait for.
   * @throws Exception if the condition is not met within the timeout.
   */
  private static void awaitRefreshSettled(final AbfsSessionManager mgr,
      final AtomicInteger callCount, final int expectedCalls)
      throws Exception {
    GenericTestUtils.waitFor(
        () -> callCount.get() >= expectedCalls
            && !mgr.isRefreshPendingForTesting(),
        WAIT_INTERVAL_MILLIS, WAIT_TIMEOUT_MILLIS);
  }

  /**
   * Builds a mocked REST operation with the given method and URL.
   *
   * @param method the HTTP method.
   * @param url the request URL.
   * @return a mocked operation for eligibility checks.
   * @throws Exception if the URL is malformed.
   */
  private static AbfsRestOperation operation(final String method,
      final String url) throws Exception {
    final AbfsRestOperation op = mock(AbfsRestOperation.class);
    when(op.getMethod()).thenReturn(method);
    when(op.getUrl()).thenReturn(new URL(url));
    return op;
  }

  /**
   * Builds a Create Session response carrying the given token and
   * expiry.
   *
   * @param token the session token.
   * @param expiry the absolute expiry of the session.
   * @return the synthesized response.
   */
  private static SessionCredentials newSession(final String token,
      final Instant expiry) {
    return new SessionCredentials("id-" + token, token,
        (token + "-key").getBytes(), AUTH_TYPE, expiry);
  }

  /**
   * Builds a REST failure with the given status and error code.
   *
   * @param statusCode the HTTP status code.
   * @param errorCode the service error code.
   * @param message the error message.
   * @return the synthesized exception.
   */
  private static AbfsRestOperationException newAbfsRestOperationException(
      final int statusCode, final String errorCode, final String message) {
    return new AbfsRestOperationException(statusCode, errorCode, message,
        null /* innerException */);
  }

  /**
   * Builds a fixed-size executor pool whose worker threads are daemons,
   * so that the pool never blocks JVM exit even if a test fails before
   * calling {@link #shutdownPool(ExecutorService)}.
   *
   * @param size number of worker threads.
   * @param name label embedded in each thread's name for debugging.
   * @return a daemon-backed executor pool.
   */
  private static ExecutorService daemonPool(final int size,
      final String name) {
    final AtomicInteger id = new AtomicInteger();
    final ThreadFactory factory = r -> {
      final Thread t = new Thread(r);
      t.setDaemon(true);
      t.setName("refresh-test-" + name + "-" + id.incrementAndGet());
      return t;
    };
    return Executors.newFixedThreadPool(size, factory);
  }

  /**
   * Aggressively shuts down an executor pool: interrupts any running
   * tasks and waits a bounded time for termination. Called from
   * {@code finally} blocks so that it always runs, even after a failed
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

    /**
     * The current simulated instant.
     */
    private final AtomicReference<Instant> now;

    /**
     * Creates a clock positioned at the given instant.
     *
     * @param initial the starting instant.
     */
    MutableClock(final Instant initial) {
      this.now = new AtomicReference<>(initial);
    }

    /**
     * Moves the clock to the given instant.
     *
     * @param t the new simulated instant.
     */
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
}