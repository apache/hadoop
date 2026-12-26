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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.apache.hadoop.fs.azurebfs.constants.AbfsServiceType;
import org.apache.hadoop.fs.azurebfs.constants.HttpHeaderConfigurations;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsDriverException;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsRestOperationException;
import org.apache.hadoop.fs.azurebfs.utils.TracingContext;

import static org.apache.hadoop.fs.azurebfs.services.RetryReasonConstants.SESSION_INVALIDATION_ABBREVIATION;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests that verify the request-signing switch in
 * {@link AbfsRestOperation} routes correctly between session
 * authentication and the underlying wire credential.
 *
 * <p>Directly asserts the observable outcomes of {@code signRequest} for
 * every combination of client authentication type, feature-gate state,
 * per-operation opt-out, and session-manager response:
 *
 * <ul>
 *   <li>When session auth is available and eligible, requests are
 *       session-signed and the OAuth {@code Authorization} header is
 *       not set.</li>
 *   <li>When session auth is unavailable because the manager returns
 *       {@code null}, the feature is disabled, or the operation is
 *       opted out requests fall back to the OAuth bearer token
 *       without touching the session code path.</li>
 *   <li>When session creation fails, the request falls back
 *       to OAuth authentication.</li>
 *   <li>SharedKey and SAS authentication types are unaffected by
 *       session code and continue to sign requests as before.</li>
 * </ul>
 *
 */
@Timeout(value = TestAbfsRestOperationSessionAuth.TEST_TIMEOUT_SECONDS)
public class TestAbfsRestOperationSessionAuth {

  private static final String OAUTH_HEADER = "Bearer test-oauth-token";
  private static final int BYTES_TO_SIGN = 42;
  static final int TEST_TIMEOUT_SECONDS = 15;
  private static final int TEST_CONTENT_LENGTH = 8192;
  private static final int FALLBACK_DURATION_SECONDS = 300;
  private static final int DFS_READ_COUNT = 5;
  private static final int CONCURRENT_READER_COUNT = 8;
  private static final URL BLOB_URL;

  static {
    try {
      BLOB_URL = new URL(
          "https://acct.blob.core.windows.net/mycontainer/myblob");
    } catch (Exception ex) {
      throw new ExceptionInInitializerError(ex);
    }
  }

  @Mock private AbfsBlobClient client;
  @Mock private AbfsConfiguration configuration;
  @Mock private AbfsHttpOperation httpOperation;
  @Mock private TracingContext tracingContext;
  @Mock private AbfsSessionManager sessionManager;
  @Mock private SessionKeyCredentials sessionCreds;
  @Mock private SharedKeyCredentials sharedKeyCreds;
  @Mock private ExponentialRetryPolicy retryPolicy;
  @Mock private AbfsThrottlingIntercept intercept;
  @Mock private SessionKeyCredentials freshSessionCreds;

  private AbfsRestOperation op;
  private AutoCloseable mocks;

  @BeforeEach
  public void setUp() throws Exception {
    mocks = MockitoAnnotations.openMocks(this);

    // The AbfsRestOperation constructor requires these stubs. All other
    // client-side collaborators are consulted only from paths outside
    // signRequest, so leaving them null is safe.
    when(configuration.getMaxIoRetries()).thenReturn(0);

    op = new AbfsRestOperation(
        AbfsRestOperationType.GetPathStatus,
        client, "GET", BLOB_URL, new ArrayList<>(), configuration);
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (mocks != null) {
      mocks.close();
    }
  }

  /**
   * Verify that a session-eligible OAuth-authenticated request is
   * signed with session credentials when the manager returns a live
   * session. The session signer is invoked exactly once with the
   * caller-supplied byte length, and the OAuth {@code Authorization}
   * header is not set.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesSessionCredentialsWhenAvailable()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(sessionCreds, times(1)).signRequest(httpOperation, BYTES_TO_SIGN);
    verify(client, never()).getAccessToken();
    verify(httpOperation, never()).setRequestProperty(
        eq(HttpHeaderConfigurations.AUTHORIZATION), anyString());
    verify(sharedKeyCreds, never()).signRequest(any(), anyLong());
  }

  /**
   * Verify that a Custom authentication type follows the same session
   * routing as OAuth. The {@code Custom} branch of the auth switch
   * shares its body with {@code OAuth}.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesSessionForCustomAuthType() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.Custom);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(sessionCreds, times(1)).signRequest(httpOperation, BYTES_TO_SIGN);
    verify(httpOperation, never()).setRequestProperty(
        eq(HttpHeaderConfigurations.AUTHORIZATION), anyString());
  }

  /**
   * Verify that when the session manager returns {@code null}, the
   * auth switch falls through to the OAuth bearer token path. The
   * OAuth token is set as the {@code Authorization} header and the
   * session signer is not invoked.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestFallsBackToOAuthWhenSessionIsNull()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(null);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(sessionCreds, never()).signRequest(any(), anyLong());
  }

  /**
   * Verify that when session auth is disabled globally via
   * configuration, the manager is not consulted and the request goes
   * directly through the OAuth path.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesOAuthWhenSessionAuthDisabledGlobally()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(false);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(client, never()).getSessionManager();
    verify(sessionManager, never()).getSessionCredentials(any());
  }

  /**
   * Verify that when the operation opts out of session auth via
   * {@link AbfsRestOperation#setSessionAuthDisabledForOperation}, the
   * manager is not consulted even though the feature is enabled
   * globally. Used by the Create Session request itself.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesOAuthWhenSessionAuthDisabledPerOperation()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.setSessionAuthDisabledForOperation(true);
    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(sessionManager, never()).getSessionCredentials(any());
  }

  /**
   * Verify that when the session manager reports the operation
   * ineligible (for example, a non-GET/HEAD request per
   * {@code supportsSession}), the manager is not asked to produce
   * credentials and the request falls through to OAuth.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesOAuthWhenOperationIneligible()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(false);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(sessionManager, never()).getSessionCredentials(any());
    verify(sessionCreds, never()).signRequest(any(), anyLong());
  }

  /**
   * Verify that DFS reads use OAuth even when session authentication
   * is enabled, without attempting Create Session or entering fallback.
   */
  @Test
  public void testDfsReadWithSessionAuthEnabledUsesOAuth() throws Exception {
    final AbfsDfsClient dfsClient = mock(AbfsDfsClient.class);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    // The filesystem configuration must not override the actual DFS client.
    when(configuration.getFsConfiguredServiceType()).thenReturn(AbfsServiceType.BLOB);
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(FALLBACK_DURATION_SECONDS);
    when(dfsClient.getAbfsConfiguration()).thenReturn(configuration);
    when(dfsClient.getAuthType()).thenReturn(AuthType.OAuth);
    when(dfsClient.isSessionAuthEnabled()).thenReturn(true);
    when(dfsClient.getAccessToken()).thenReturn(OAUTH_HEADER);
    when(dfsClient.getIntercept()).thenReturn(intercept);
    when(dfsClient.getExponentialRetryPolicy()).thenReturn(retryPolicy);
    when(dfsClient.getRetryPolicy(nullable(String.class))).thenReturn(retryPolicy);
    when(retryPolicy.getAbbreviation()).thenReturn("EXP");

    // Model the actual DFS client's unsupported Create Session API.
    // This must never be invoked.
    when(dfsClient.createSession(any()))
        .thenThrow(new UnsupportedOperationException(
            "Create session not supported on DFS Endpoint"));

    final URL dfsUrl = new URL("https://acct.dfs.core.windows.net/mycontainer/myblob");

    try (AbfsSessionManager realManager = new AbfsSessionManager(dfsClient, configuration)) {
      when(dfsClient.getSessionManager()).thenReturn(realManager);

      // Multiple independent reads must bypass session authentication.
      for (int i = 0; i < DFS_READ_COUNT; i++) {
        final AbfsRestOperation restOp = spy(new AbfsRestOperation(
            AbfsRestOperationType.ReadFile,
            dfsClient,
            "GET",
            dfsUrl,
            new ArrayList<>(),
            configuration));
        final AbfsHttpOperation successfulRead = mockHttpOperation(HttpURLConnection.HTTP_OK);
        final TracingContext readContext = mock(TracingContext.class);

        doReturn(null).when(restOp).getClientLatency();
        doReturn(readContext).when(restOp).createNewTracingContext(any());
        doReturn(successfulRead).when(restOp).createHttpOperation();

        // Verify actual eligibility logic, not mocked eligibility.
        Assertions.assertThat(realManager.isEligible(restOp)).isFalse();

        // Execute the real REST operation.
        restOp.execute(readContext);

        // The DFS read must be signed using OAuth.
        verify(successfulRead, times(1))
            .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
        verify(successfulRead, times(1)).processResponse(any(), anyInt(), anyInt());
        verify(restOp, times(1)).createHttpOperation();
        Assertions.assertThat(restOp.getResult().getStatusCode())
            .isEqualTo(HttpURLConnection.HTTP_OK);
        Assertions.assertThat(restOp.getRetryCount()).isZero();

        // No session credentials or fallback window should exist.
        Assertions.assertThat(realManager.getCachedCredentialsForTesting()).isNull();
        Assertions.assertThat(realManager.getFallbackUntilForTesting())
            .isEqualTo(Instant.EPOCH);
      }

      // No DFS read must attempt Create Session.
      verify(dfsClient, never()).createSession(any());
      verify(dfsClient, times(DFS_READ_COUNT)).getAccessToken();

      // No retry backoff is needed.
      verify(retryPolicy, never()).getRetryInterval(anyInt());
    }
  }

  /**
   * Verify that a Create Session failure does not fail the original
   * request and that the request falls back to OAuth authentication.
   */
  @Test
  public void testSignRequestFallsBackToOAuthOnCreateSessionFailure()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    when(client.getAbfsConfiguration()).thenReturn(configuration);
    when(configuration.getFsConfiguredServiceType())
        .thenReturn(AbfsServiceType.BLOB);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionFallbackDurationSeconds())
        .thenReturn(FALLBACK_DURATION_SECONDS);
    when(client.createSession(any()))
        .thenThrow(new AbfsDriverException(
            "Create Session failed",
            new RuntimeException("boom")));

    try (AbfsSessionManager realManager =
             new AbfsSessionManager(client, configuration)) {

      when(client.getSessionManager()).thenReturn(realManager);
      op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);
      verify(client, times(1)).createSession(any());
      verify(client, times(1)).getAccessToken();

      verify(httpOperation, times(1)).setRequestProperty(
          HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);

      verify(sessionCreds, never()).signRequest(any(), anyLong());
      Assertions.assertThat(realManager.getCachedCredentialsForTesting()).isNull();
      Assertions.assertThat(realManager.getFallbackUntilForTesting())
          .isAfter(Instant.EPOCH);
    }
  }

  /**
   * Verify that a Create Session failure on a cold cache does
   * not fail the original read, which completes using OAuth.
   */
  @Test
  public void testExecuteFallsBackToOAuthOnCreateSessionFailure() throws Exception {
    final AbfsRestOperation restOp = createExecutableRestOperation();
    final AbfsHttpOperation successfulRead = mockHttpOperation(HttpURLConnection.HTTP_OK);

    doReturn(successfulRead).when(restOp).createHttpOperation();
    when(client.getAbfsConfiguration()).thenReturn(configuration);
    when(configuration.getFsConfiguredServiceType()).thenReturn(AbfsServiceType.BLOB);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(FALLBACK_DURATION_SECONDS);
    when(client.createSession(any()))
        .thenThrow(new AbfsRestOperationException(
            HttpURLConnection.HTTP_FORBIDDEN,
            "FeatureNotEnabled",
            "Session authentication is not enabled.",
            null));

    try (AbfsSessionManager realManager = new AbfsSessionManager(client, configuration)) {
      when(client.getSessionManager()).thenReturn(realManager);

      // Execute the actual read operation.
      restOp.execute(tracingContext);

      // Create Session was attempted exactly once.
      verify(client, times(1)).createSession(any());

      // The original request must complete using OAuth.
      verify(client, times(1)).getAccessToken();
      verify(successfulRead, times(1))
          .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
      verify(successfulRead, times(1)).processResponse(any(), anyInt(), anyInt());

      // The original read must not require a retry.
      verify(restOp, times(1)).createHttpOperation();
      Assertions.assertThat(restOp.getRetryCount()).isZero();
      Assertions.assertThat(restOp.getResult()).isSameAs(successfulRead);
      Assertions.assertThat(restOp.getResult().getStatusCode())
          .isEqualTo(HttpURLConnection.HTTP_OK);
      Assertions.assertThat(realManager.getCachedCredentialsForTesting()).isNull();
      Assertions.assertThat(realManager.getFallbackUntilForTesting())
          .isAfter(Instant.EPOCH);
    }
  }

  /**
   * Verify that concurrent reads sharing a failing Create Session
   * attempt complete successfully using OAuth authentication.
   */
  @Test
  public void testConcurrentReadsFallBackToOAuthOnCreateSessionFailure() throws Exception {
    final int readerCount = CONCURRENT_READER_COUNT;
    final CountDownLatch readersReady = new CountDownLatch(readerCount);
    final CountDownLatch startReaders = new CountDownLatch(1);
    final CountDownLatch createStarted = new CountDownLatch(1);
    final CountDownLatch releaseCreate = new CountDownLatch(1);
    final CountDownLatch readersRequestingCredentials = new CountDownLatch(readerCount);

    when(client.getAbfsConfiguration()).thenReturn(configuration);
    when(configuration.getFsConfiguredServiceType()).thenReturn(AbfsServiceType.BLOB);
    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionFallbackDurationSeconds()).thenReturn(FALLBACK_DURATION_SECONDS);

    doAnswer(invocation -> {
      createStarted.countDown();

      // Keep Create Session in flight while other readers arrive.
      Assertions.assertThat(releaseCreate.await(5, TimeUnit.SECONDS)).isTrue();

      throw new AbfsRestOperationException(
          HttpURLConnection.HTTP_FORBIDDEN,
          "FeatureNotEnabled",
          "Session authentication is not enabled.",
          null);
    }).when(client).createSession(any());

    final ExecutorService executor = Executors.newFixedThreadPool(readerCount);
    final List<AbfsRestOperation> operations = new ArrayList<>();
    final List<AbfsHttpOperation> httpOperations = new ArrayList<>();
    final List<TracingContext> contexts = new ArrayList<>();
    final List<Future<Void>> futures = new ArrayList<>();

    try (AbfsSessionManager realManager = new AbfsSessionManager(client, configuration)) {
      final AbfsSessionManager spiedManager = spy(realManager);

      doAnswer(invocation -> {
        readersRequestingCredentials.countDown();
        return invocation.callRealMethod();
      }).when(spiedManager).getSessionCredentials(any());

      // Each reader must own an independent REST operation and tracing context.
      for (int i = 0; i < readerCount; i++) {
        final AbfsRestOperation restOp = createExecutableRestOperation();
        final AbfsHttpOperation successfulRead = mockHttpOperation(HttpURLConnection.HTTP_OK);
        final TracingContext readerContext = mock(TracingContext.class);

        doReturn(readerContext).when(restOp).createNewTracingContext(any());
        doReturn(successfulRead).when(restOp).createHttpOperation();

        operations.add(restOp);
        httpOperations.add(successfulRead);
        contexts.add(readerContext);
      }

      // Install the same real session manager for all readers.
      when(client.getSessionManager()).thenReturn(spiedManager);

      for (int i = 0; i < readerCount; i++) {
        final AbfsRestOperation restOp = operations.get(i);
        final TracingContext readerContext = contexts.get(i);

        futures.add(executor.submit(() -> {
          readersReady.countDown();

          if (!startReaders.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to start readers");
          }

          restOp.execute(readerContext);
          return null;
        }));
      }

      Assertions.assertThat(readersReady.await(5, TimeUnit.SECONDS)).isTrue();
      startReaders.countDown();
      Assertions.assertThat(createStarted.await(5, TimeUnit.SECONDS)).isTrue();
      Assertions.assertThat(readersRequestingCredentials.await(5, TimeUnit.SECONDS)).isTrue();

      // Fail the shared Create Session attempt.
      releaseCreate.countDown();

      // Future.get propagates any exception thrown by a reader.
      for (Future<Void> future : futures) {
        future.get(5, TimeUnit.SECONDS);
      }

      // All readers must share one Create Session attempt.
      verify(client, times(1)).createSession(any());

      // Every read must authenticate using OAuth.
      verify(client, times(readerCount)).getAccessToken();

      for (int i = 0; i < readerCount; i++) {
        final AbfsRestOperation restOp = operations.get(i);
        final AbfsHttpOperation successfulRead = httpOperations.get(i);

        verify(successfulRead, times(1))
            .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
        verify(successfulRead, times(1)).processResponse(any(), anyInt(), anyInt());
        verify(restOp, times(1)).createHttpOperation();
        Assertions.assertThat(restOp.getResult()).isSameAs(successfulRead);
        Assertions.assertThat(restOp.getResult().getStatusCode())
            .isEqualTo(HttpURLConnection.HTTP_OK);
        Assertions.assertThat(restOp.getRetryCount()).isZero();
      }

      Assertions.assertThat(spiedManager.getCachedCredentialsForTesting()).isNull();
      Assertions.assertThat(spiedManager.getFallbackUntilForTesting())
          .isAfter(Instant.EPOCH);
    } finally {
      startReaders.countDown();
      releaseCreate.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  /**
   * Verify that SharedKey authentication is unaffected by session
   * code. The request is signed with the shared key credentials and
   * the session manager is not consulted.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestUsesSharedKeyForSharedKeyAuthType()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.SharedKey);
    when(client.getSharedKeyCredentials()).thenReturn(sharedKeyCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(sharedKeyCreds, times(1)).signRequest(httpOperation, BYTES_TO_SIGN);
    verify(client, never()).getSessionManager();
    verify(client, never()).getAccessToken();
    verify(sessionCreds, never()).signRequest(any(), anyLong());
  }

  /**
   * Verify that SAS authentication is unaffected by session code. The
   * SAS token travels in the URL query string; the auth switch only
   * masks the URL for logging and does not consult the session
   * manager or set an {@code Authorization} header.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestForSasAuthTypeMasksUrl() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.SAS);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setMaskForSAS();
    verify(httpOperation, never()).setRequestProperty(
        eq(HttpHeaderConfigurations.AUTHORIZATION), anyString());
    verify(client, never()).getSessionManager();
    verify(sessionCreds, never()).signRequest(any(), anyLong());
    verify(sharedKeyCreds, never()).signRequest(any(), anyLong());
  }

  /**
   * Verify that the {@code bytesToSign} parameter is forwarded
   * verbatim to the session signer.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionSignReceivesExactBytesToSign() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.signRequest(httpOperation, TEST_CONTENT_LENGTH, tracingContext);

    verify(sessionCreds, times(1)).signRequest(httpOperation, TEST_CONTENT_LENGTH);
  }

  /**
   * Verify that the {@code bytesToSign} parameter is forwarded
   * verbatim to the SharedKey signer.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSharedKeySignReceivesExactBytesToSign() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.SharedKey);
    when(client.getSharedKeyCredentials()).thenReturn(sharedKeyCreds);

    op.signRequest(httpOperation, TEST_CONTENT_LENGTH, tracingContext);

    verify(sharedKeyCreds, times(1)).signRequest(httpOperation, TEST_CONTENT_LENGTH);
  }

  /**
   * Verify that {@code shouldUseSessionAuth} handles a null session
   * manager returned from the client without throwing. Falls back to
   * OAuth cleanly.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSignRequestFallsBackToOAuthWhenSessionManagerIsNull()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(null);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
  }

  /**
   * Verify that {@code setSessionAuthDisabledForOperation(true)}
   * followed by {@code setSessionAuthDisabledForOperation(false)}
   * restores the default eligibility path ; the manager is again
   * consulted for credentials.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionAuthDisabledFlagCanBeToggledOff() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.setSessionAuthDisabledForOperation(true);
    op.setSessionAuthDisabledForOperation(false);
    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    // Manager consulted � session credentials used.
    verify(sessionCreds, times(1)).signRequest(httpOperation, BYTES_TO_SIGN);
  }

  /**
   * Verify that {@code setSessionAuthDisabledForOperation(true)} called
   * twice in a row remains equivalent to a single call ; the flag is
   * idempotent.
   *
   * @throws Exception on failure of the mocked call chain.
   */
  @Test
  public void testSessionAuthDisabledFlagIsIdempotent() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);

    op.setSessionAuthDisabledForOperation(true);
    op.setSessionAuthDisabledForOperation(true);
    op.setSessionAuthDisabledForOperation(true);
    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    // Manager still not consulted; OAuth path taken.
    verify(sessionManager, never()).getSessionCredentials(any());
    verify(httpOperation, times(1)).setRequestProperty(
        HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
  }

  // =========================================================================
// 401 retry hook ; invalidation on session-signed request failure
// =========================================================================

  /**
   * Verify that a 401 on a session-signed request triggers session
   * invalidation and signals retry.
   */
  @Test
  public void test401OnSessionSignedRequestTriggersInvalidateAndRetry()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    boolean shouldRetry = op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_UNAUTHORIZED);

    Assertions.assertThat(shouldRetry).isTrue();
    verify(sessionManager, times(1)).invalidateCurrentSession(sessionCreds);
  }

  /** Verify that a second 401 on the same operation does not retry. */
  @Test
  public void testSecond401DoesNotTriggerSecondInvalidation()
      throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds, freshSessionCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    Assertions.assertThat(op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_UNAUTHORIZED)).isTrue();

    // Sign the retry with fresh credentials before delivering another 401.
    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);
    verify(freshSessionCreds).signRequest(httpOperation, BYTES_TO_SIGN);
    boolean shouldRetry = op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_UNAUTHORIZED);

    Assertions.assertThat(shouldRetry).isFalse();
    verify(sessionManager, times(1)).invalidateCurrentSession(sessionCreds);
    verify(sessionManager, never()).invalidateCurrentSession(freshSessionCreds);
    verify(sessionManager, times(1)).invalidateCurrentSession(any());
  }

  /** Verify that 401 on a non-session-signed request does not invalidate. */
  @Test
  public void test401OnNonSessionSignedRequestDoesNotInvalidate()
      throws Exception {
    boolean shouldRetry = op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_UNAUTHORIZED);

    Assertions.assertThat(shouldRetry).isFalse();
    verify(sessionManager, never()).invalidateCurrentSession(sessionCreds);
  }

  /** Verify that non-401 statuses do not trigger the hook. */
  @Test
  public void testNon401StatusDoesNotTriggerHook() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(sessionManager.isEligible(op)).thenReturn(true);
    when(sessionManager.getSessionCredentials(tracingContext))
        .thenReturn(sessionCreds);

    op.signRequest(httpOperation, BYTES_TO_SIGN, tracingContext);

    Assertions.assertThat(op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_OK)).isFalse();
    Assertions.assertThat(op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_FORBIDDEN)).isFalse();
    Assertions.assertThat(op.handleSessionInvalidation401(
        HttpURLConnection.HTTP_INTERNAL_ERROR)).isFalse();

    verify(sessionManager, never()).invalidateCurrentSession(sessionCreds);
  }

  /**
   * Verify that a session-signed 401 triggers exactly one
   * invalidation and an immediate retry with fresh credentials.
   */
  @Test
  public void testSession401RetriesImmediatelyWithFreshCredentials() throws Exception {
    final AbfsRestOperation restOp = createExecutableRestOperation();
    final AbfsHttpOperation firstAttempt = mockHttpOperation(HttpURLConnection.HTTP_UNAUTHORIZED);
    final AbfsHttpOperation secondAttempt = mockHttpOperation(HttpURLConnection.HTTP_OK);

    doReturn(firstAttempt, secondAttempt).when(restOp).createHttpOperation();
    when(sessionManager.getSessionCredentials(any()))
        .thenReturn(sessionCreds, freshSessionCreds);

    restOp.execute(tracingContext);

    verify(restOp, times(2)).createHttpOperation();
    verify(firstAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(secondAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(sessionCreds, times(1)).signRequest(firstAttempt, 0L);
    verify(freshSessionCreds, times(1)).signRequest(secondAttempt, 0L);
    verify(sessionManager, times(1)).invalidateCurrentSession(sessionCreds);
    verify(sessionManager, times(1)).invalidateCurrentSession(any());
    verify(sessionManager, never()).invalidateCurrentSession(freshSessionCreds);

    // Session invalidation must bypass normal retry backoff.
    verify(retryPolicy, never()).getRetryInterval(anyInt());

    // Verify retry metadata supplied to tracing.
    verify(tracingContext, times(1)).setRetryCount(1);
    verify(tracingContext, times(1)).constructHeader(
        eq(secondAttempt), eq(SESSION_INVALIDATION_ABBREVIATION), anyString());

    Assertions.assertThat(restOp.getRetryCount()).isEqualTo(1);
    Assertions.assertThat(restOp.getResult()).isSameAs(secondAttempt);
    Assertions.assertThat(restOp.getResult().getStatusCode()).isEqualTo(HttpURLConnection.HTTP_OK);
    verify(client, never()).getAccessToken();
  }

  /**
   * Verify that an OAuth-signed 401 following a session-signed
   * 503 does not invalidate a session or trigger another retry.
   */
  @Test
  public void testOAuth401AfterSession503DoesNotInvalidate() throws Exception {
    final AbfsRestOperation restOp = createExecutableRestOperation();
    final AbfsHttpOperation firstAttempt = mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    final AbfsHttpOperation secondAttempt = mockHttpOperation(HttpURLConnection.HTTP_UNAUTHORIZED);

    doReturn(firstAttempt, secondAttempt).when(restOp).createHttpOperation();

    // First attempt uses session auth; second uses OAuth fallback.
    when(sessionManager.getSessionCredentials(any()))
        .thenReturn(sessionCreds)
        .thenReturn(null);
    when(retryPolicy.shouldRetry(0, HttpURLConnection.HTTP_UNAVAILABLE)).thenReturn(true);
    when(retryPolicy.shouldRetry(1, HttpURLConnection.HTTP_UNAUTHORIZED)).thenReturn(false);

    final AbfsRestOperationException exception =
        assertThrows(AbfsRestOperationException.class, () -> restOp.execute(tracingContext));

    Assertions.assertThat(exception.getStatusCode())
        .isEqualTo(HttpURLConnection.HTTP_UNAUTHORIZED);
    verify(restOp, times(2)).createHttpOperation();
    verify(firstAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(secondAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(sessionCreds, times(1)).signRequest(firstAttempt, 0L);
    verify(sessionCreds, never()).signRequest(secondAttempt, 0L);
    verify(secondAttempt, times(1))
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(client, times(1)).getAccessToken();

    // An OAuth 401 must not invalidate session credentials.
    verify(sessionManager, never()).invalidateCurrentSession(any());

    // Only the initial 503 uses normal retry backoff.
    verify(retryPolicy, times(1)).getRetryInterval(1);
    verify(retryPolicy, times(1)).getRetryInterval(anyInt());

    Assertions.assertThat(restOp.getRetryCount()).isEqualTo(1);
    Assertions.assertThat(restOp.getResult()).isSameAs(secondAttempt);
  }

  /**
   * Verify that session invalidation contributes to the normal
   * REST retry budget while skipping retry backoff.
   */
  @Test
  public void testSession401ContributesToNormalRetryCount() throws Exception {
    final AbfsRestOperation restOp = createExecutableRestOperation();
    final AbfsHttpOperation firstAttempt = mockHttpOperation(HttpURLConnection.HTTP_UNAUTHORIZED);
    final AbfsHttpOperation secondAttempt = mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);

    doReturn(firstAttempt, secondAttempt).when(restOp).createHttpOperation();
    when(sessionManager.getSessionCredentials(any()))
        .thenReturn(sessionCreds, freshSessionCreds);

    // Model a retry policy allowing only one normal retry.
    when(retryPolicy.shouldRetry(0, HttpURLConnection.HTTP_UNAVAILABLE)).thenReturn(true);
    when(retryPolicy.shouldRetry(1, HttpURLConnection.HTTP_UNAVAILABLE)).thenReturn(false);

    final AbfsRestOperationException exception =
        assertThrows(AbfsRestOperationException.class, () -> restOp.execute(tracingContext));

    Assertions.assertThat(exception.getStatusCode())
        .isEqualTo(HttpURLConnection.HTTP_UNAVAILABLE);

    // The session retry has already consumed one normal retry.
    verify(retryPolicy, times(1)).shouldRetry(1, HttpURLConnection.HTTP_UNAVAILABLE);
    verify(restOp, times(2)).createHttpOperation();
    verify(firstAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(secondAttempt, times(1)).processResponse(any(), anyInt(), anyInt());
    verify(sessionManager, times(1)).invalidateCurrentSession(sessionCreds);
    verify(sessionManager, times(1)).invalidateCurrentSession(any());
    verify(sessionCreds, times(1)).signRequest(firstAttempt, 0L);
    verify(freshSessionCreds, times(1)).signRequest(secondAttempt, 0L);
    verify(retryPolicy, never()).getRetryInterval(anyInt());

    Assertions.assertThat(restOp.getRetryCount()).isEqualTo(1);
    Assertions.assertThat(restOp.getResult()).isSameAs(secondAttempt);
  }

  /** A one-shot session retry is allowed after the ordinary budget is used. */
  @Test
  public void testSession401RetriesEvenWhenNormalRetryBudgetExhausted()
      throws Exception {
    final AbfsRestOperation restOp = createExecutableRestOperation();
    final AbfsHttpOperation firstAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    final AbfsHttpOperation secondAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAUTHORIZED);
    final AbfsHttpOperation thirdAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_OK);
    doReturn(firstAttempt, secondAttempt, thirdAttempt)
        .when(restOp).createHttpOperation();

    // The helper configures maxIoRetries=1. The first 503 consumes it.
    when(retryPolicy.getMaxRetryCount()).thenReturn(1);
    when(retryPolicy.shouldRetry(0, HttpURLConnection.HTTP_UNAVAILABLE))
        .thenReturn(true);
    when(retryPolicy.shouldRetry(1, HttpURLConnection.HTTP_UNAUTHORIZED))
        .thenReturn(false);
    when(sessionManager.getSessionCredentials(any()))
        .thenReturn(sessionCreds, sessionCreds, freshSessionCreds);

    restOp.execute(tracingContext);

    verify(restOp, times(3)).createHttpOperation();
    verify(firstAttempt).processResponse(any(), anyInt(), anyInt());
    verify(secondAttempt).processResponse(any(), anyInt(), anyInt());
    verify(thirdAttempt).processResponse(any(), anyInt(), anyInt());
    verify(sessionCreds).signRequest(firstAttempt, 0L);
    verify(sessionCreds).signRequest(secondAttempt, 0L);
    verify(freshSessionCreds).signRequest(thirdAttempt, 0L);
    verify(sessionManager).invalidateCurrentSession(sessionCreds);
    verify(sessionManager, times(1)).invalidateCurrentSession(any());
    verify(retryPolicy).shouldRetry(0, HttpURLConnection.HTTP_UNAVAILABLE);
    verify(retryPolicy, never()).shouldRetry(1, HttpURLConnection.HTTP_UNAUTHORIZED);
    // Only the ordinary 503 retry consults the backoff policy.
    verify(retryPolicy).getRetryInterval(1);
    verify(retryPolicy, times(1)).getRetryInterval(anyInt());
    verify(tracingContext).setRetryCount(2);
    verify(tracingContext).constructHeader(eq(thirdAttempt),
        eq(SESSION_INVALIDATION_ABBREVIATION), anyString());
    Assertions.assertThat(restOp.getRetryCount()).isEqualTo(2);
    Assertions.assertThat(restOp.getResult()).isSameAs(thirdAttempt);
    verify(client, never()).getAccessToken();
  }

  /**
   * Creates a REST operation with mocked HTTP dependencies.
   *
   * @return REST operation spy.
   * @throws Exception if operation construction fails.
   */
  private AbfsRestOperation createExecutableRestOperation() throws Exception {
    when(client.getAuthType()).thenReturn(AuthType.OAuth);
    when(client.isSessionAuthEnabled()).thenReturn(true);
    when(client.getSessionManager()).thenReturn(sessionManager);
    when(client.getAccessToken()).thenReturn(OAUTH_HEADER);
    when(client.getIntercept()).thenReturn(intercept);
    when(configuration.getMaxIoRetries()).thenReturn(1);
    when(client.getExponentialRetryPolicy()).thenReturn(retryPolicy);
    when(client.getRetryPolicy(nullable(String.class))).thenReturn(retryPolicy);
    when(retryPolicy.getAbbreviation()).thenReturn("EXP");
    when(retryPolicy.getRetryInterval(anyInt())).thenReturn(0L);

    final AbfsRestOperation restOp = spy(new AbfsRestOperation(
        AbfsRestOperationType.ReadFile,
        client,
        "GET",
        BLOB_URL,
        new ArrayList<>(),
        configuration));

    doReturn(null).when(restOp).getClientLatency();
    doReturn(tracingContext).when(restOp).createNewTracingContext(any());
    when(sessionManager.isEligible(restOp)).thenReturn(true);
    return restOp;
  }

  /**
   * Creates a mocked HTTP operation with the specified response status.
   *
   * @param statusCode HTTP response status.
   * @return mocked HTTP operation.
   */
  private AbfsHttpOperation mockHttpOperation(final int statusCode) {
    final AbfsHttpOperation operation = mock(AbfsHttpOperation.class);
    when(operation.getMethod()).thenReturn("GET");
    when(operation.getStatusCode()).thenReturn(statusCode);
    when(operation.getRequestProperties()).thenReturn(Collections.emptyMap());
    when(operation.getStorageErrorCode()).thenReturn("");
    when(operation.getStorageErrorMessage()).thenReturn("");
    return operation;
  }
}