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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for {@link SharedKeyCredentials}.
 */
public class TestSharedKeyCredentials {

  private static final String ACCOUNT_NAME = "testaccount";

  private static final byte[] ACCOUNT_KEY =
      "test-shared-key".getBytes(StandardCharsets.UTF_8);

  private static final String BASE64_ACCOUNT_KEY =
      Base64.encode(ACCOUNT_KEY);

  private static final String FIXED_GMT_TIME =
      "Thu, 02 Jul 2026 10:00:00 GMT";

  private static final String REQUEST_URL =
      "https://testaccount.blob.core.windows.net/container/blob"
          + "?timeout=30&snapshot=2026-07-02T10%3A00%3A00Z";

  /**
   * Verifies that SharedKey request signing produces the expected
   * Authorization header after extracting common signing functionality
   * into StorageRequestSigner.
   *
   * The expected canonicalized request and signature are calculated
   * independently of the production signing implementation.
   */
  @Test
  public void testSharedKeySigningProducesExpectedAuthorizationHeader()
      throws Exception {

    final SharedKeyCredentials credentials =
        new SharedKeyCredentials(
            ACCOUNT_NAME,
            BASE64_ACCOUNT_KEY);

    final Map<String, List<String>> headers =
        new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    // Deliberately insert storage headers out of canonical order.
    headers.put("x-ms-version", Collections.singletonList("2025-01-05"));
    headers.put("x-ms-client-request-id", Collections.singletonList("test-request-id"));
    headers.put("Range", Collections.singletonList("bytes=0-1023"));
    final AbfsHttpOperation operation = createHttpOperation(headers);

    // Explicitly construct the expected canonicalized request.
    // Storage headers and query parameters must be sorted.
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
        "x-ms-client-request-id:test-request-id",
        "x-ms-date:" + FIXED_GMT_TIME,
        "x-ms-version:2025-01-05",
        "/testaccount/container/blob",
        "snapshot:2026-07-02T10:00:00Z",
        "timeout:30");

    final String expectedSignature = calculateExpectedSignature(expectedStringToSign);

    final String expectedAuthorization = "SharedKey " + ACCOUNT_NAME + ":" + expectedSignature;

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

      assertEquals(FIXED_GMT_TIME,
          operation.getRequestProperty(
              HttpHeaderConfigurations.X_MS_DATE));
    }
  }

  /**
   * Creates a mocked HTTP operation backed by a mutable header map.
   *
   * Headers added during request signing must be visible to the
   * canonicalization logic.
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
   * Independently calculates the expected HMAC-SHA256 signature.
   *
   * This method does not invoke any production signing or
   * canonicalization functionality.
   *
   * @param stringToSign expected canonicalized request.
   * @return Base64-encoded signature.
   * @throws Exception if HMAC calculation fails.
   */
  private String calculateExpectedSignature(
      final String stringToSign) throws Exception {

    final Mac mac = Mac.getInstance("HmacSHA256");

    mac.init(new SecretKeySpec(
        ACCOUNT_KEY, "HmacSHA256"));

    return java.util.Base64.getEncoder().encodeToString(
        mac.doFinal(
            stringToSign.getBytes(StandardCharsets.UTF_8)));
  }
}