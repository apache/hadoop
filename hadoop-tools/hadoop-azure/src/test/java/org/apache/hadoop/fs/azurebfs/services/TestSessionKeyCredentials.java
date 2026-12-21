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

package org.apache.hadoop.fs.azurebfs.services;

import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import org.apache.hadoop.fs.azurebfs.constants.HttpHeaderConfigurations;
import org.apache.hadoop.fs.azurebfs.utils.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link SessionKeyCredentials}.
 */
public class TestSessionKeyCredentials {

  private static final String ACCOUNT_NAME = "testaccount";

  private static final String SESSION_TOKEN = "test-session-token";

  private static final byte[] SESSION_KEY =
      "test-session-signing-key".getBytes(StandardCharsets.UTF_8);

  private static final String BASE64_SESSION_KEY =
      Base64.encode(SESSION_KEY);

  private static final String FIXED_GMT_TIME =
      "Thu, 02 Jul 2026 10:00:00 GMT";

  private static final String REQUEST_URL =
      "https://testaccount.blob.core.windows.net/container/blob";

  /**
   * Verifies that the session signer generates the expected
   * Authorization header using a fixed request and signing key.
   */
  @Test
  public void testSignRequestProducesExpectedAuthorizationHeader()
      throws Exception {

    final SessionKeyCredentials credentials =
        new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            SESSION_KEY);

    final Map<String, List<String>> headers =
        new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    headers.put("x-ms-version",
        Collections.singletonList("2025-01-05"));

    headers.put("Range",
        Collections.singletonList("bytes=0-1023"));

    final AbfsHttpOperation operation =
        createHttpOperation(headers);

    // Independently specified canonicalized request.
    final String expectedStringToSign = String.join("\n",
        "GET",
        "", // Content-Encoding
        "", // Content-Language
        "", // Content-Length
        "", // Content-MD5
        "", // Content-Type
        "", // Date
        "", // If-Modified-Since
        "", // If-Match
        "", // If-None-Match
        "", // If-Unmodified-Since
        "bytes=0-1023",
        "x-ms-date:" + FIXED_GMT_TIME,
        "x-ms-version:2025-01-05",
        "/testaccount/container/blob");

    final String expectedSignature =
        calculateExpectedSignature(expectedStringToSign);

    final String expectedAuthorization =
        "Session " + SESSION_TOKEN + ":" + expectedSignature;

    try (MockedStatic<StorageRequestSigner> signer =
             mockStatic(StorageRequestSigner.class,
                 CALLS_REAL_METHODS)) {

      signer.when(StorageRequestSigner::getGMTTime)
          .thenReturn(FIXED_GMT_TIME);

      credentials.signRequest(operation, 0L);

      verify(operation, times(1)).setRequestProperty(
          HttpHeaderConfigurations.X_MS_DATE,
          FIXED_GMT_TIME);

      verify(operation, times(1)).setRequestProperty(
          HttpHeaderConfigurations.AUTHORIZATION,
          expectedAuthorization);

      assertEquals(expectedAuthorization,
          operation.getRequestProperty(
              HttpHeaderConfigurations.AUTHORIZATION));
    }
  }

  /**
   * Verifies that the raw and Base64 key constructors produce
   * identical signatures for the same request.
   */
  @Test
  public void testRawAndBase64SessionKeysProduceSameSignature()
      throws Exception {

    final SessionKeyCredentials rawCredentials =
        new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            SESSION_KEY);

    final SessionKeyCredentials base64Credentials =
        new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            BASE64_SESSION_KEY);

    final AbfsHttpOperation rawOperation =
        createHttpOperation(
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER));

    final AbfsHttpOperation base64Operation =
        createHttpOperation(
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER));

    try (MockedStatic<StorageRequestSigner> signer =
             mockStatic(StorageRequestSigner.class,
                 CALLS_REAL_METHODS)) {

      signer.when(StorageRequestSigner::getGMTTime)
          .thenReturn(FIXED_GMT_TIME);

      rawCredentials.signRequest(rawOperation, 0L);
      base64Credentials.signRequest(base64Operation, 0L);

      final String rawAuthorization =
          rawOperation.getRequestProperty(
              HttpHeaderConfigurations.AUTHORIZATION);

      verify(rawOperation).setRequestProperty(
          HttpHeaderConfigurations.AUTHORIZATION,
          rawAuthorization);

      verify(base64Operation).setRequestProperty(
          HttpHeaderConfigurations.AUTHORIZATION,
          rawAuthorization);

      assertEquals(rawAuthorization,
          base64Operation.getRequestProperty(
              HttpHeaderConfigurations.AUTHORIZATION));
    }
  }

  /**
   * Verifies that the original session token is retained.
   */
  @Test
  public void testGetSessionToken() {
    final SessionKeyCredentials credentials =
        new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            SESSION_KEY);

    assertEquals(SESSION_TOKEN,
        credentials.getSessionToken());
  }

  /**
   * Verifies that a null session token is rejected.
   */
  @Test
  public void testNullSessionTokenRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            null,
            SESSION_KEY));
  }

  /**
   * Verifies that an empty session token is rejected.
   */
  @Test
  public void testEmptySessionTokenRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            "",
            SESSION_KEY));
  }

  /**
   * Verifies that a null raw session key is rejected.
   */
  @Test
  public void testNullRawSessionKeyRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            (byte[]) null));
  }

  /**
   * Verifies that an empty raw session key is rejected.
   */
  @Test
  public void testEmptyRawSessionKeyRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            new byte[0]));
  }

  /**
   * Verifies that a null Base64 session key is rejected.
   */
  @Test
  public void testNullBase64SessionKeyRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            (String) null));
  }

  /**
   * Verifies that an empty Base64 session key is rejected.
   */
  @Test
  public void testEmptyBase64SessionKeyRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            ""));
  }

  /**
   * Verifies that a null account name is rejected.
   */
  @Test
  public void testNullAccountNameRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            null,
            SESSION_TOKEN,
            SESSION_KEY));
  }

  /**
   * Verifies that an empty account name is rejected.
   */
  @Test
  public void testEmptyAccountNameRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new SessionKeyCredentials(
            "",
            SESSION_TOKEN,
            SESSION_KEY));
  }

  /**
   * Verifies that an invalid negative content length is rejected.
   */
  @Test
  public void testInvalidContentLengthRejected()
      throws Exception {

    final SessionKeyCredentials credentials =
        new SessionKeyCredentials(
            ACCOUNT_NAME,
            SESSION_TOKEN,
            SESSION_KEY);

    final AbfsHttpOperation operation =
        createHttpOperation(
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER));

    assertThrows(IllegalArgumentException.class,
        () -> credentials.signRequest(operation, -2L));
  }

  /**
   * Creates a mocked HTTP operation backed by a mutable header map.
   *
   * Request properties written during signing must be visible
   * to the canonicalization logic.
   *
   * @param headers mutable request headers.
   * @return mocked HTTP operation.
   * @throws Exception if the request URL is invalid.
   */
  private AbfsHttpOperation createHttpOperation(
      final Map<String, List<String>> headers)
      throws Exception {

    final AbfsHttpOperation operation =
        mock(AbfsHttpOperation.class);

    when(operation.getMethod()).thenReturn("GET");

    when(operation.getConnUrl())
        .thenReturn(new URL(REQUEST_URL));

    when(operation.getRequestProperties())
        .thenReturn(headers);

    when(operation.getRequestProperty(anyString()))
        .thenAnswer(invocation -> {
          final String name = invocation.getArgument(0);

          final List<String> values = headers.get(name);

          return values == null || values.isEmpty()
              ? null
              : values.get(0);
        });

    doAnswer(invocation -> {
      final String name = invocation.getArgument(0);
      final String value = invocation.getArgument(1);

      headers.put(name,
          Collections.singletonList(value));

      return null;
    }).when(operation).setRequestProperty(
        anyString(), anyString());

    return operation;
  }

  /**
   * Independently calculates the expected HMAC-SHA256 signature
   * from the explicitly specified canonicalized request.
   *
   * Does not invoke any production signing or canonicalization
   * method.
   *
   * @param stringToSign expected canonicalized request.
   * @return Base64-encoded signature.
   * @throws Exception if HMAC calculation fails.
   */
  private String calculateExpectedSignature(
      final String stringToSign) throws Exception {

    final Mac mac = Mac.getInstance("HmacSHA256");

    mac.init(new SecretKeySpec(
        SESSION_KEY, "HmacSHA256"));

    return java.util.Base64.getEncoder().encodeToString(
        mac.doFinal(
            stringToSign.getBytes(StandardCharsets.UTF_8)));
  }
}