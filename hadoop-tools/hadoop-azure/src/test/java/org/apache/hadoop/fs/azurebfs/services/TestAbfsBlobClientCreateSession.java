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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.apache.hadoop.fs.azurebfs.constants.AbfsHttpConstants.ApiVersion;
import org.apache.hadoop.fs.azurebfs.constants.FSOperationType;
import org.apache.hadoop.fs.azurebfs.constants.SessionAuthenticationType;
import org.apache.hadoop.fs.azurebfs.constants.HttpHeaderConfigurations;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsDriverException;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsRestOperationException;
import org.apache.hadoop.fs.azurebfs.utils.TracingContext;
import org.apache.hadoop.fs.azurebfs.utils.TracingHeaderFormat;
import org.apache.hadoop.fs.azurebfs.utils.TracingHeaderValidator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for Create Session request construction, authentication,
 * retry handling and response parsing on {@link AbfsBlobClient}.
 *
 * <p>Uses JUnit 5 with manual Mockito initialization
 * ({@link MockitoAnnotations#openMocks(Object)}) to avoid a dependency
 * on {@code mockito-junit-jupiter}.
 *
 * <p>Request-level tests exercise the real Create Session implementation
 * and REST execution loop using mocked HTTP operations.
 */
@Timeout(value = TestAbfsBlobClientCreateSession.TEST_TIMEOUT_SECONDS)
public class TestAbfsBlobClientCreateSession {
  static final int TEST_TIMEOUT_SECONDS = 15;

  private static final String OAUTH_HEADER = "Bearer test-oauth-token";
  private static final String TEST_ONLY_SESSION_HEADER =
      "x-ms-test-enable-key-based-auth-for-session";
  private static final String CONTAINER_URL =
      "https://acct.blob.core.windows.net/mycontainer";
  private static final int SESSION_MAX_RETRY_COUNT = 3;
  private static final int SESSION_REFRESH_THRESHOLD_SECONDS = 60;
  private static final int SESSION_FALLBACK_DURATION_SECONDS = 300;
  private static final int NORMAL_MAX_IO_RETRIES = 30;

  private static final String RESPONSE_DATE_HEADER = "Date";
  private static final String SERVER_DATE_HEADER = "Thu, 02 Jul 2026 10:10:30 GMT";
  private static final Instant SERVER_DATE = Instant.parse("2026-07-02T10:10:30Z");
  private static final Instant SERVER_EXPIRATION = Instant.parse("2026-07-02T10:15:30Z");
  private static final int SESSION_LIFETIME_SECONDS = 300;
  private static final int LARGE_CLOCK_AHEAD_SECONDS = 270;
  private static final int CLOCK_AHEAD_BEYOND_EXPIRY_SECONDS = 360;
  private static final int CLOCK_BEHIND_SECONDS = 120;

  @Mock private AbfsRestOperation restOp;
  @Mock private AbfsHttpOperation httpResult;
  @Mock private AbfsConfiguration configuration;
  @Mock private TracingContext tracingContext;
  @Mock private AbfsThrottlingIntercept intercept;
  @Mock private ExponentialRetryPolicy exponentialRetryPolicy;

  private AbfsBlobClient client;
  private AbfsSessionManager sessionManager;
  private CreateSessionRetryPolicy sessionRetryPolicy;
  private AutoCloseable mocks;

  private final AtomicReference<AbfsRestOperation> capturedOperation =
      new AtomicReference<>();
  private final AtomicReference<byte[]> capturedRequestBody = new AtomicReference<>();

  @BeforeEach
  public void setUp() {
    mocks = MockitoAnnotations.openMocks(this);
    client = mock(AbfsBlobClient.class, CALLS_REAL_METHODS);
    when(restOp.getResult()).thenReturn(httpResult);
    capturedOperation.set(null);
    capturedRequestBody.set(null);
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (sessionManager != null) {
      sessionManager.close();
    }
    if (mocks != null) {
      mocks.close();
    }
  }

  // =========================================================================
  // Create Session request construction
  // =========================================================================

  /**
   * Verify that Create Session constructs the expected POST request
   * with the container query parameters, API version and XML payload.
   *
   * <p>The test-only authentication header must not be present.
   */
  @Test
  public void testCreateSessionRequestConstruction() throws Exception {
    final AbfsHttpOperation successfulResponse =
        mockHttpOperation(HttpURLConnection.HTTP_CREATED);
    when(successfulResponse.getSessionResultStream())
        .thenReturn(streamOf(validCreateSessionResponse()));
    configureCreateSessionClient(successfulResponse);

    final SessionCredentials credentials = client.createSession(tracingContext);
    final AbfsRestOperation operation = capturedOperation.get();
    assertThat(operation).isNotNull();

    // Verify HTTP method.
    assertThat(operation.getMethod()).isEqualTo("POST");

    // Verify the container resource and endpoint.
    assertThat(operation.getUrl().getHost()).isEqualTo("acct.blob.core.windows.net");
    assertThat(operation.getUrl().getPath()).isEqualTo("/mycontainer");

    // Verify query parameters independently of their ordering.
    assertThat(operation.getUrl().getQuery().split("&"))
        .contains("restype=container", "comp=session");

    // Verify API version used by the current client.
    assertThat(operation.getRequestHeaders())
        .filteredOn(header ->
            HttpHeaderConfigurations.X_MS_VERSION.equalsIgnoreCase(header.getName()))
        .extracting(AbfsHttpHeader::getValue)
        .containsExactly(ApiVersion.getCurrentVersion().toString());

    // The request must advertise an XML request body.
    assertThat(operation.getRequestHeaders())
        .anyMatch(header ->
            HttpHeaderConfigurations.CONTENT_TYPE.equalsIgnoreCase(header.getName())
                && "application/xml".equals(header.getValue()));

    // Test-only credentials must not be enabled by default.
    assertThat(operation.getRequestHeaders())
        .noneMatch(header -> TEST_ONLY_SESSION_HEADER.equalsIgnoreCase(header.getName()));

    // Verify the generated request body.
    final byte[] requestBody = capturedRequestBody.get();
    assertThat(requestBody).isNotNull().isNotEmpty();

    final String requestXml = new String(requestBody, StandardCharsets.UTF_8);
    assertThat(requestXml)
        .contains("<CreateSessionRequest>")
        .contains("<AuthenticationType>HMAC</AuthenticationType>")
        .contains("</CreateSessionRequest>");

    // Content-Length must match the actual encoded payload.
    assertThat(operation.getRequestHeaders())
        .filteredOn(header ->
            HttpHeaderConfigurations.CONTENT_LENGTH.equalsIgnoreCase(header.getName()))
        .extracting(AbfsHttpHeader::getValue)
        .containsExactly(String.valueOf(requestBody.length));

    // Verify that the real REST operation sends the generated body.
    verify(successfulResponse, times(1)).sendPayload(requestBody, 0, requestBody.length);

    assertThat(credentials).isNotNull();
    assertThat(credentials.getSessionId()).isEqualTo("session-1234");
    assertThat(credentials.getSessionToken()).isEqualTo("opaque-token");
    assertThat(operation.getRetryCount()).isZero();
  }

  /**
   * Verify that Create Session uses OAuth even when session
   * authentication is enabled, without recursively acquiring
   * session credentials.
   */
  @Test
  public void testCreateSessionRequestUsesOAuthWithoutSessionRecursion()
      throws Exception {
    final AbfsHttpOperation successfulResponse =
        mockHttpOperation(HttpURLConnection.HTTP_CREATED);
    when(successfulResponse.getSessionResultStream())
        .thenReturn(streamOf(validCreateSessionResponse()));
    configureCreateSessionClient(successfulResponse);

    final SessionCredentials credentials = client.createSession(tracingContext);
    final AbfsRestOperation operation = capturedOperation.get();
    assertThat(operation).isNotNull();
    assertThat(credentials).isNotNull();

    // The real eligibility implementation must reject Create Session.
    assertThat(sessionManager.isEligible(operation)).isFalse();

    // The session creation request must use OAuth.
    verify(successfulResponse, times(1))
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(client, times(1)).getAccessToken();

    // Create Session must never recursively acquire a session.
    verify(sessionManager, never()).getSessionCredentials(
        nullable(TracingContext.class));

    verify(operation, times(1)).createHttpOperation();
    assertThat(operation.getRetryCount()).isZero();
  }

  /** Validate the header actually written by the Create Session REST request. */
  @Test
  public void testCreateSessionTracingHeader() throws Exception {
    final String correlationId = "session-wire-tracing";
    final String fileSystemId = UUID.randomUUID().toString();
    final TracingHeaderValidator validator = new TracingHeaderValidator(
        correlationId, fileSystemId, FSOperationType.CREATE_SESSION, false, 0);
    final TracingContext context = new TracingContext(correlationId,
        fileSystemId, FSOperationType.CREATE_SESSION,
        TracingHeaderFormat.ALL_ID_FORMAT, validator);
    final AbfsHttpOperation response =
        mockHttpOperation(HttpURLConnection.HTTP_CREATED);
    when(response.getTracingContextSuffix()).thenReturn("");
    when(response.getSessionResultStream())
        .thenReturn(streamOf(validCreateSessionResponse()));
    configureCreateSessionClient(response);

    assertThat(client.createSession(context)).isNotNull();
    final ArgumentCaptor<String> header = ArgumentCaptor.forClass(String.class);
    verify(response).setRequestProperty(
        eq(HttpHeaderConfigurations.X_MS_CLIENT_REQUEST_ID), header.capture());
    validator.callTracingHeaderValidator(header.getValue(),
        TracingHeaderFormat.ALL_ID_FORMAT);
    assertThat(capturedOperation.get().getRetryCount()).isZero();
    assertThat(context.getHeader()).isEmpty();
  }

  // =========================================================================
  // Create Session retry policy
  // =========================================================================

  /**
   * Verify that Create Session uses the dedicated retry policy
   * and performs at most the configured number of retries.
   */
  @Test
  public void testCreateSessionUsesBoundedRetryPolicy() throws Exception {
    final AbfsHttpOperation firstAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    final AbfsHttpOperation secondAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    final AbfsHttpOperation thirdAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    final AbfsHttpOperation fourthAttempt =
        mockHttpOperation(HttpURLConnection.HTTP_UNAVAILABLE);
    configureCreateSessionClient(
        firstAttempt, secondAttempt, thirdAttempt, fourthAttempt);

    assertThatThrownBy(() -> client.createSession(tracingContext))
        .isInstanceOf(AbfsRestOperationException.class)
        .satisfies(exception ->
            assertThat(((AbfsRestOperationException) exception).getStatusCode())
                .isEqualTo(HttpURLConnection.HTTP_UNAVAILABLE));

    final AbfsRestOperation operation = capturedOperation.get();
    assertThat(operation).isNotNull();

    // One initial HTTP attempt and three retries.
    verify(operation, times(SESSION_MAX_RETRY_COUNT + 1)).createHttpOperation();
    assertThat(operation.getRetryCount()).isEqualTo(SESSION_MAX_RETRY_COUNT);
    assertThat(sessionRetryPolicy.getMaxRetryCount()).isEqualTo(SESSION_MAX_RETRY_COUNT);

    // Dedicated policy must control retry decisions.
    verify(sessionRetryPolicy).shouldRetry(0, HttpURLConnection.HTTP_UNAVAILABLE);
    verify(sessionRetryPolicy).shouldRetry(1, HttpURLConnection.HTTP_UNAVAILABLE);
    verify(sessionRetryPolicy).shouldRetry(2, HttpURLConnection.HTTP_UNAVAILABLE);
    verify(sessionRetryPolicy).shouldRetry(3, HttpURLConnection.HTTP_UNAVAILABLE);

    // Backoff is calculated only for the three permitted retries.
    verify(sessionRetryPolicy).getRetryInterval(1);
    verify(sessionRetryPolicy).getRetryInterval(2);
    verify(sessionRetryPolicy).getRetryInterval(3);
    verify(sessionRetryPolicy, times(SESSION_MAX_RETRY_COUNT)).getRetryInterval(anyInt());

    // The normal exponential policy must not be used.
    verify(exponentialRetryPolicy, never()).shouldRetry(anyInt(), anyInt());
    verify(exponentialRetryPolicy, never()).getRetryInterval(anyInt());
    verify(client, never()).getRetryPolicy(nullable(String.class));

    // Every attempt must remain OAuth-signed.
    verify(firstAttempt)
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(secondAttempt)
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(thirdAttempt)
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(fourthAttempt)
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(client, times(SESSION_MAX_RETRY_COUNT + 1)).getAccessToken();
    verify(sessionManager, never()).getSessionCredentials(any());
  }

  /**
   * Verify that FeatureNotEnabled is not retried by the
   * Create Session retry policy.
   */
  @Test
  public void testCreateSessionDoesNotRetryFeatureNotEnabled() throws Exception {
    final AbfsHttpOperation failedResponse =
        mockHttpOperation(HttpURLConnection.HTTP_FORBIDDEN);
    when(failedResponse.getStorageErrorCode()).thenReturn("FeatureNotEnabled");
    when(failedResponse.getStorageErrorMessage())
        .thenReturn("Session authentication is not enabled.");
    configureCreateSessionClient(failedResponse);

    assertThatThrownBy(() -> client.createSession(tracingContext))
        .isInstanceOf(AbfsRestOperationException.class)
        .satisfies(exception ->
            assertThat(((AbfsRestOperationException) exception).getStatusCode())
                .isEqualTo(HttpURLConnection.HTTP_FORBIDDEN));

    final AbfsRestOperation operation = capturedOperation.get();
    assertThat(operation).isNotNull();

    verify(operation, times(1)).createHttpOperation();
    verify(sessionRetryPolicy, times(1))
        .shouldRetry(0, HttpURLConnection.HTTP_FORBIDDEN);
    verify(sessionRetryPolicy, never()).getRetryInterval(anyInt());
    verify(exponentialRetryPolicy, never()).shouldRetry(anyInt(), anyInt());
    verify(failedResponse)
        .setRequestProperty(HttpHeaderConfigurations.AUTHORIZATION, OAUTH_HEADER);
    verify(client, times(1)).getAccessToken();
    verify(sessionManager, never()).getSessionCredentials(any());
    assertThat(operation.getRetryCount()).isZero();
  }

  // =========================================================================
  // parseExpiration
  // =========================================================================

  /** RFC 1123 timestamp is parsed as the primary format. */
  @Test
  public void testParseExpirationRfc1123() throws Exception {
    Instant parsed = AbfsBlobClient.parseExpiration("Thu, 02 Jul 2026 10:15:30 GMT");
    assertThat(parsed).isEqualTo(Instant.parse("2026-07-02T10:15:30Z"));
  }

  /** ISO-8601 timestamp is parsed via fallback. */
  @Test
  public void testParseExpirationIso8601Fallback() throws Exception {
    Instant parsed = AbfsBlobClient.parseExpiration("2026-07-02T10:15:30Z");
    assertThat(parsed).isEqualTo(Instant.parse("2026-07-02T10:15:30Z"));
  }

  /** Unrecognized format surfaces an IOException carrying both failures. */
  @Test
  public void testParseExpirationGarbageThrows() {
    assertThatThrownBy(() -> AbfsBlobClient.parseExpiration("not-a-timestamp"))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Unrecognized Expiration format")
        .satisfies(t -> {
          assertThat(t.getCause())
              .as("primary parse failure must be the cause")
              .isNotNull();
          assertThat(t.getSuppressed())
              .as("fallback parse failure must be suppressed")
              .hasSize(1);
        });
  }

  /** Empty string is treated as garbage. */
  @Test
  public void testParseExpirationEmptyThrows() {
    assertThatThrownBy(() -> AbfsBlobClient.parseExpiration(""))
        .isInstanceOf(IOException.class);
  }

  // =========================================================================
  // parseCreateSessionResponse: happy path
  // =========================================================================

  /** Valid response yields SessionCredentials with all fields populated. */
  @Test
  public void testParseResponseValidXmlReturnsCredentials() throws Exception {
    stubResponseBody(validCreateSessionResponse());

    SessionCredentials creds = client.parseCreateSessionResponse(restOp);

    assertThat(creds.getSessionId()).isEqualTo("session-1234");
    assertThat(creds.getSessionToken()).isEqualTo("opaque-token");
    assertThat(creds.getAuthenticationType()).isEqualTo("HMAC");
    assertThat(creds.getExpirationTime())
        .isEqualTo(Instant.parse("2026-07-02T10:15:30Z"));
    assertThat(creds.getSessionKey())
        .isEqualTo(java.util.Base64.getDecoder().decode("a2V5LWJ5dGVz"));
  }

  /** Verify that the server TTL is preserved despite client clock skew. */
  @Test
  public void testCalculateLocalExpiryWithoutClockSkew() {
    final Instant localNow = SERVER_DATE;
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, SERVER_DATE_HEADER, localNow))
        .isEqualTo(localNow.plusSeconds(SESSION_LIFETIME_SECONDS));
  }

  /** Verify that the server TTL is preserved despite client clock skew. */
  @Test
  public void testCalculateLocalExpiryWhenClientClockAhead() {
    final Instant localNow = SERVER_DATE.plusSeconds(LARGE_CLOCK_AHEAD_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, SERVER_DATE_HEADER, localNow))
        .isEqualTo(localNow.plusSeconds(SESSION_LIFETIME_SECONDS));
  }

  /** Verify that the server TTL is preserved despite client clock skew. */
  @Test
  public void testCalculateLocalExpiryWhenClientClockAheadBeyondExpiry() {
    final Instant localNow = SERVER_DATE.plusSeconds(CLOCK_AHEAD_BEYOND_EXPIRY_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, SERVER_DATE_HEADER, localNow))
        .isEqualTo(localNow.plusSeconds(SESSION_LIFETIME_SECONDS));
  }

  /** Verify that the server TTL is preserved despite client clock skew. */
  @Test
  public void testCalculateLocalExpiryWhenClientClockBehind() {
    final Instant localNow = SERVER_DATE.minusSeconds(CLOCK_BEHIND_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, SERVER_DATE_HEADER, localNow))
        .isEqualTo(localNow.plusSeconds(SESSION_LIFETIME_SECONDS));
  }

  /** Verify fallback to absolute expiry for a missing Date header. */
  @Test
  public void testCalculateLocalExpiryWithMissingDateHeader() {
    final Instant localNow = SERVER_DATE.plusSeconds(LARGE_CLOCK_AHEAD_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, null, localNow)).isEqualTo(SERVER_EXPIRATION);
  }

  /** Verify fallback to absolute expiry for a empty Date header. */
  @Test
  public void testCalculateLocalExpiryWithEmptyDateHeader() {
    final Instant localNow = SERVER_DATE.plusSeconds(LARGE_CLOCK_AHEAD_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, "", localNow)).isEqualTo(SERVER_EXPIRATION);
  }

  /** Verify fallback to absolute expiry for a blank Date header. */
  @Test
  public void testCalculateLocalExpiryWithBlankDateHeader() {
    final Instant localNow = SERVER_DATE.plusSeconds(LARGE_CLOCK_AHEAD_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, "   ", localNow)).isEqualTo(SERVER_EXPIRATION);
  }

  /** Verify fallback to absolute expiry for a malformed Date header. */
  @Test
  public void testCalculateLocalExpiryWithMalformedDateHeader() {
    final Instant localNow = SERVER_DATE.plusSeconds(LARGE_CLOCK_AHEAD_SECONDS);
    assertThat(AbfsBlobClient.calculateLocalExpiry(
        SERVER_EXPIRATION, "invalid-date", localNow)).isEqualTo(SERVER_EXPIRATION);
  }

  /** Verify that the parser uses the HTTP Date response header. */
  @Test
  public void testParseResponseAdjustsExpiryUsingDateHeader() throws Exception {
    stubResponseBody(validCreateSessionResponse());
    when(httpResult.getResponseHeader(RESPONSE_DATE_HEADER)).thenReturn(SERVER_DATE_HEADER);
    final Instant beforeParse = Instant.now();
    final SessionCredentials creds = client.parseCreateSessionResponse(restOp);
    final Instant afterParse = Instant.now();
    assertThat(creds.getExpirationTime()).isBetween(
        beforeParse.plusSeconds(SESSION_LIFETIME_SECONDS),
        afterParse.plusSeconds(SESSION_LIFETIME_SECONDS));
    verify(httpResult, times(1)).getResponseHeader(RESPONSE_DATE_HEADER);
    assertThat(creds.getSessionId()).isEqualTo("session-1234");
    assertThat(creds.getSessionToken()).isEqualTo("opaque-token");
    assertThat(creds.getAuthenticationType()).isEqualTo("HMAC");
    assertThat(creds.getSessionKey()).isEqualTo(java.util.Base64.getDecoder().decode("a2V5LWJ5dGVz"));
  }

  /** Verify fallback to absolute expiry during response parsing. */
  @Test
  public void testParseResponseWithoutDateHeader() throws Exception {
    stubResponseBody(validCreateSessionResponse());
    when(httpResult.getResponseHeader(RESPONSE_DATE_HEADER)).thenReturn(null);
    final SessionCredentials creds = client.parseCreateSessionResponse(restOp);
    assertThat(creds.getExpirationTime()).isEqualTo(SERVER_EXPIRATION);
    verify(httpResult, times(1)).getResponseHeader(RESPONSE_DATE_HEADER);
  }

  /** Verify fallback to absolute expiry during response parsing. */
  @Test
  public void testParseResponseWithMalformedDateHeader() throws Exception {
    stubResponseBody(validCreateSessionResponse());
    when(httpResult.getResponseHeader(RESPONSE_DATE_HEADER)).thenReturn("invalid-date");
    final SessionCredentials creds = client.parseCreateSessionResponse(restOp);
    assertThat(creds.getExpirationTime()).isEqualTo(SERVER_EXPIRATION);
    verify(httpResult, times(1)).getResponseHeader(RESPONSE_DATE_HEADER);
  }

  /** Whitespace inside element text nodes is trimmed. */
  @Test
  public void testParseResponseTrimsElementWhitespace() throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id> session-1234\n</Id>"
        + " <AuthenticationType> HMAC\n</AuthenticationType>"
        + " <Expiration> Thu, 02 Jul 2026 10:15:30 GMT\n</Expiration>"
        + " <SessionToken> opaque-token\n</SessionToken>"
        + " <SessionKey> a2V5LWJ5dGVz\n</SessionKey>"
        + "</CreateSessionResult>";
    stubResponseBody(xml);

    SessionCredentials creds = client.parseCreateSessionResponse(restOp);

    assertThat(creds.getSessionId()).isEqualTo("session-1234");
    assertThat(creds.getSessionToken()).isEqualTo("opaque-token");
  }

  /** Null session result stream produces a clean AbfsDriverException. */
  @Test
  public void testParseResponseNullStreamThrows() throws Exception {
    when(httpResult.getSessionResultStream()).thenReturn(null);

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  // =========================================================================
  // parseCreateSessionResponse: error surfaces
  // =========================================================================

  /** Missing SessionToken element throws AbfsDriverException. */
  @Test
  public void testParseResponseMissingSessionTokenThrows() throws Exception {
    stubResponseBody(responseWithoutTag("SessionToken"));

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Missing SessionKey element throws. */
  @Test
  public void testParseResponseMissingSessionKeyThrows() throws Exception {
    stubResponseBody(responseWithoutTag("SessionKey"));

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Missing Expiration element throws. */
  @Test
  public void testParseResponseMissingExpirationThrows() throws Exception {
    stubResponseBody(responseWithoutTag("Expiration"));

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Empty required element throws. */
  @Test
  public void testParseResponseEmptySessionTokenThrows() throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id>i</Id>"
        + " <AuthenticationType>HMAC</AuthenticationType>"
        + " <Expiration>Thu, 02 Jul 2026 10:15:30 GMT</Expiration>"
        + " <SessionToken></SessionToken>"
        + " <SessionKey>a2V5</SessionKey>"
        + "</CreateSessionResult>";
    stubResponseBody(xml);

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Whitespace-only required element throws. */
  @Test
  public void testParseResponseWhitespaceOnlyExpirationThrows() throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id>i</Id>"
        + " <AuthenticationType>HMAC</AuthenticationType>"
        + " <Expiration> </Expiration>"
        + " <SessionToken>t</SessionToken>"
        + " <SessionKey>a2V5</SessionKey>"
        + "</CreateSessionResult>";
    stubResponseBody(xml);

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Malformed XML throws. */
  @Test
  public void testParseResponseMalformedXmlThrows() throws Exception {
    stubResponseBody("<CreateSessionResult><Id>oops");

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Invalid Base64 in SessionKey throws. */
  @Test
  public void testParseResponseInvalidBase64SessionKeyThrows() throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id>i</Id>"
        + " <AuthenticationType>HMAC</AuthenticationType>"
        + " <Expiration>Thu, 02 Jul 2026 10:15:30 GMT</Expiration>"
        + " <SessionToken>t</SessionToken>"
        + " <SessionKey>NOT-BASE-64!!!</SessionKey>"
        + "</CreateSessionResult>";
    stubResponseBody(xml);

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  /** Invalid Expiration format throws. */
  @Test
  public void testParseResponseInvalidExpirationThrows() throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id>i</Id>"
        + " <AuthenticationType>HMAC</AuthenticationType>"
        + " <Expiration>not-a-date</Expiration>"
        + " <SessionToken>t</SessionToken>"
        + " <SessionKey>a2V5</SessionKey>"
        + "</CreateSessionResult>";
    stubResponseBody(xml);

    assertThatThrownBy(() -> client.parseCreateSessionResponse(restOp))
        .isInstanceOf(AbfsDriverException.class);
  }

  // =========================================================================
  // Request execution helpers
  // =========================================================================

  /**
   * Configures the partial client mock for request-level testing.
   *
   * <p>Request construction, eligibility, signing and retry decisions
   * remain real. Only network operations and unrelated dependencies
   * are mocked.
   *
   * @param responses HTTP responses returned by successive attempts.
   * @throws Exception if test initialization fails.
   */
  private void configureCreateSessionClient(final AbfsHttpOperation... responses)
      throws Exception {
    final URL baseUrl = new URL(CONTAINER_URL);

    when(configuration.isSessionAuthEnabled()).thenReturn(true);
    when(configuration.getSessionMaxRetryCount()).thenReturn(SESSION_MAX_RETRY_COUNT);
    // Keep the actual retry count but eliminate test sleeps.
    when(configuration.getSessionRetryIntervalSeconds()).thenReturn(0);
    when(configuration.getSessionRefreshThresholdSeconds())
        .thenReturn(SESSION_REFRESH_THRESHOLD_SECONDS);
    when(configuration.getSessionFallbackDurationSeconds())
        .thenReturn(SESSION_FALLBACK_DURATION_SECONDS);
    when(configuration.getMaxIoRetries()).thenReturn(NORMAL_MAX_IO_RETRIES);

    when(configuration.getSessionAuthenticationType())
        .thenReturn(SessionAuthenticationType.HMAC);

    // Stub client dependencies without calling uninitialized
    // methods on the partial mock.
    doReturn(configuration).when(client).getAbfsConfiguration();
    doReturn(AuthType.OAuth).when(client).getAuthType();
    doReturn(true).when(client).isSessionAuthEnabled();
    doReturn(OAUTH_HEADER).when(client).getAccessToken();
    doReturn(intercept).when(client).getIntercept();
    doReturn("acct").when(client).getAccountName();
    doReturn("mycontainer").when(client).getFileSystem();
    doReturn("test-user-agent").when(client).getUserAgent();
    doReturn(baseUrl).when(client).getBaseUrl();
    doReturn(ApiVersion.getCurrentVersion()).when(client).getxMsVersion();
    doReturn(exponentialRetryPolicy).when(client).getExponentialRetryPolicy();

    // Normal retry policy must never be selected for Create Session.
    doReturn(exponentialRetryPolicy)
        .when(client).getRetryPolicy(nullable(String.class));

    // Use a real dedicated policy so the retry count is genuinely
    // enforced rather than hardcoded by Mockito.
    sessionRetryPolicy = spy(new CreateSessionRetryPolicy(configuration));
    doReturn(sessionRetryPolicy).when(client).getCreateSessionRetryPolicy();

    // Use real eligibility logic.
    sessionManager = spy(new AbfsSessionManager(client, configuration));
    doReturn(sessionManager).when(client).getSessionManager();

    // If recursive session acquisition is attempted, fail immediately.
    doThrow(new AssertionError("Create Session must not acquire session credentials"))
        .when(sessionManager).getSessionCredentials(nullable(TracingContext.class));

    // The partial mock has no initialized private baseUrl field.
    // Delegate to the real URL builder using the supplied base URL.
    doAnswer(invocation -> client.createRequestUrl(
        baseUrl,
        invocation.getArgument(0),
        invocation.getArgument(1)))
        .when(client).createRequestUrl(anyString(), anyString());

    // Capture the actual parameters supplied by createSession().
    // Construct the real REST operation with the test configuration.
    doAnswer(invocation -> {
      final AbfsRestOperationType operationType = invocation.getArgument(0);
      final String method = invocation.getArgument(1);
      final URL url = invocation.getArgument(2);
      final List<AbfsHttpHeader> headers = invocation.getArgument(3);
      final byte[] requestBody = invocation.getArgument(4);
      final int bufferOffset = invocation.getArgument(5);
      final int bufferLength = invocation.getArgument(6);
      final String sasToken = invocation.getArgument(7);

      assertThat(operationType).isEqualTo(AbfsRestOperationType.CreateSession);
      assertThat(sasToken).isNull();
      capturedRequestBody.set(requestBody);

      final AbfsRestOperation operation = spy(new AbfsRestOperation(
          operationType,
          client,
          method,
          url,
          headers,
          requestBody,
          bufferOffset,
          bufferLength,
          sasToken,
          configuration));

      doReturn(null).when(operation).getClientLatency();
      // Preserve the actual tracing copy for real contexts; existing tests
      // using a mock retain their original isolated tracing behavior.
      doReturn(tracingContext).when(operation)
          .createNewTracingContext(eq(tracingContext));

      // Each retry receives the next mocked HTTP operation.
      // Fail if the retry loop exceeds the supplied responses.
      final java.util.concurrent.atomic.AtomicInteger attempt =
          new java.util.concurrent.atomic.AtomicInteger();

      doAnswer(httpInvocation -> {
        final int index = attempt.getAndIncrement();
        if (index >= responses.length) {
          throw new AssertionError(
              "Unexpected additional Create Session HTTP attempt " + (index + 1));
        }
        return responses[index];
      }).when(operation).createHttpOperation();

      capturedOperation.set(operation);
      return operation;
    }).when(client).getAbfsRestOperation(
        any(AbfsRestOperationType.class),
        anyString(),
        any(URL.class),
        any(),
        any(byte[].class),
        anyInt(),
        anyInt(),
        nullable(String.class));
  }

  /**
   * Creates a mocked HTTP operation returning the supplied status.
   *
   * @param statusCode response status code.
   * @return mocked HTTP operation.
   */
  private AbfsHttpOperation mockHttpOperation(final int statusCode) {
    final AbfsHttpOperation operation = mock(AbfsHttpOperation.class);
    when(operation.getMethod()).thenReturn("POST");
    when(operation.getStatusCode()).thenReturn(statusCode);
    when(operation.getRequestProperties()).thenReturn(Collections.emptyMap());
    when(operation.getStorageErrorCode()).thenReturn("");
    when(operation.getStorageErrorMessage()).thenReturn("");
    return operation;
  }

  // =========================================================================
  // Response parsing helpers
  // =========================================================================

  private void stubResponseBody(String xml) throws IOException {
    when(httpResult.getSessionResultStream()).thenReturn(streamOf(xml));
  }

  private static InputStream streamOf(String s) {
    return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
  }

  private static String validCreateSessionResponse() {
    return "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
        + "<CreateSessionResult>"
        + " <Id>session-1234</Id>"
        + " <AuthenticationType>HMAC</AuthenticationType>"
        + " <Expiration>Thu, 02 Jul 2026 10:15:30 GMT</Expiration>"
        + " <SessionToken>opaque-token</SessionToken>"
        + " <SessionKey>a2V5LWJ5dGVz</SessionKey>"
        + "</CreateSessionResult>";
  }

  /** Builds a valid response body with the named element removed. */
  private static String responseWithoutTag(String tagName) {
    String open = "<" + tagName + ">";
    String close = "</" + tagName + ">";
    String full = validCreateSessionResponse();

    int openIdx = full.indexOf(open);
    int closeIdx = full.indexOf(close);
    if (openIdx < 0 || closeIdx < 0) {
      throw new IllegalArgumentException("tag not found: " + tagName);
    }

    return full.substring(0, openIdx)
        + full.substring(closeIdx + close.length());
  }
}
