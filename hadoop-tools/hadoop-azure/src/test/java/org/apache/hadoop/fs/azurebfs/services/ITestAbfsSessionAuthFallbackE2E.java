/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.fs.azurebfs.services;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.azurebfs.AbstractAbfsIntegrationTest;
import org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem;
import org.apache.hadoop.fs.azurebfs.constants.AbfsServiceType;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsRestOperationException;
import org.apache.hadoop.test.GenericTestUtils;

import static org.apache.hadoop.fs.azurebfs.AbfsStatistic.CREATE_SESSION_REQUESTS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies OAuth fallback when session authentication is enabled
 * in the driver but unsupported by the storage account.
 */
public class ITestAbfsSessionAuthFallbackE2E
    extends AbstractAbfsIntegrationTest {

  private static final byte[] TEST_DATA =
      "session-auth-fallback-payload".getBytes(StandardCharsets.UTF_8);

  private static final int READ_COUNT = 10;

  private static final String FALLBACK_LOG_MESSAGE =
      "Entering session authentication fallback window until";

  private AzureBlobFileSystem fs;
  private AbfsBlobClient blobClient;
  private AbfsSessionManager sessionManager;

  public ITestAbfsSessionAuthFallbackE2E() throws Exception {
  }

  @BeforeEach
  public void setUp() throws Exception {
    Assumptions.assumeTrue(
        getAbfsServiceType() == AbfsServiceType.BLOB,
        "Session authentication requires the Blob endpoint.");

    Assumptions.assumeTrue(
        getConfiguration().isSessionAuthEnabled(),
        "Session authentication must be enabled.");

    fs = getFileSystem();

    blobClient = (AbfsBlobClient) fs.getAbfsStore()
        .getClient(AbfsServiceType.BLOB);

    sessionManager = blobClient.getSessionManager();

    Assumptions.assumeTrue(
        blobClient.getAuthType() == AuthType.OAuth,
        "OAuth authentication is required.");

    Assumptions.assumeTrue(
        getConfiguration().getSessionFallbackDurationSeconds() > 0,
        "A positive fallback duration is required.");
  }

  /**
   * Verify that an unsupported Create Session operation does
   * not fail reads and that subsequent requests remain in
   * OAuth fallback.
   *
   * Also verifies that subsequent reads do not issue additional
   * Create Session requests or repeatedly log fallback warnings
   * while the fallback window remains active.
   *
   * @throws Exception on failure of any filesystem operation.
   */
  @Test
  public void testUnsupportedSessionAuthFallsBackToOAuth()
      throws Exception {

    // Confirm that the service does not support Create Session.
    try {
      blobClient.createSession(getTestTracingContext(fs, true));

      Assumptions.assumeTrue(false,
          "This test requires an account without Create Session support.");

    } catch (AbfsRestOperationException ex) {
      assertThat(ex.getStatusCode()).isIn(
          HttpURLConnection.HTTP_FORBIDDEN,
          HttpURLConnection.HTTP_BAD_REQUEST);

      assertThat(ex.getMessage())
          .containsIgnoringCase("FeatureNotEnabled");
    }

    final Path path = new Path(
        "/session-auth-e2e/fallback-" + UUID.randomUUID());

    try {
      try (OutputStream out = fs.create(path, true)) {
        out.write(TEST_DATA);
      }

      assertThat(sessionManager.getCachedCredentialsForTesting())
          .as("Session cache must initially be empty")
          .isNull();

      assertThat(sessionManager.getFallbackUntilForTesting())
          .as("OAuth fallback must initially be inactive")
          .isEqualTo(Instant.EPOCH);

      // Capture the request count after the explicit Create Session
      // capability probe and file creation.
      final long sessionRequestsBeforeFirstRead =
          getCreateSessionRequestCount();

      final GenericTestUtils.LogCapturer logCapturer =
          GenericTestUtils.LogCapturer.captureLogs(
              LoggerFactory.getLogger(AbfsSessionManager.class));

      try {
        // The first read attempts Create Session and falls back
        // to OAuth when the service rejects the operation.
        assertReadBack(path);

        assertThat(sessionManager.getCachedCredentialsForTesting())
            .as("Failed Create Session must not populate the cache")
            .isNull();

        final Instant fallbackUntil =
            sessionManager.getFallbackUntilForTesting();

        assertThat(fallbackUntil)
            .as("Create Session failure must arm OAuth fallback")
            .isAfter(Instant.now());

        final long sessionRequestsAfterFirstRead =
            getCreateSessionRequestCount();

        assertThat(sessionRequestsAfterFirstRead)
            .as("The first eligible read must attempt Create Session")
            .isGreaterThan(sessionRequestsBeforeFirstRead);

        // Entering fallback must generate exactly one warning.
        assertThat(countFallbackWarnings(logCapturer.getOutput()))
            .as("Initial fallback must generate exactly one warning")
            .isEqualTo(1);

        // Isolate logs generated by subsequent reads.
        logCapturer.clearOutput();

        // Repeated reads must succeed without rearming fallback,
        // retrying Create Session or producing repeated warnings.
        for (int i = 0; i < READ_COUNT; i++) {
          assertThat(fallbackUntil)
              .as("Fallback must remain active before read %s", i)
              .isAfter(Instant.now());

          assertReadBack(path);

          assertThat(sessionManager.getCachedCredentialsForTesting())
              .as("Read %s must not populate the session cache", i)
              .isNull();

          assertThat(sessionManager.getFallbackUntilForTesting())
              .as("Read %s must not extend the fallback window", i)
              .isEqualTo(fallbackUntil);

          assertThat(getCreateSessionRequestCount())
              .as("Read %s must not attempt Create Session again", i)
              .isEqualTo(sessionRequestsAfterFirstRead);
        }

        // Verify that no Create Session requests were issued
        // during the entire sequence of subsequent reads.
        final long sessionRequestsAfterRepeatedReads =
            getCreateSessionRequestCount();

        assertThat(sessionRequestsAfterRepeatedReads
            - sessionRequestsAfterFirstRead)
            .as("No additional Create Session requests are expected "
                + "during OAuth fallback")
            .isZero();

        // Verify that fallback entry is not repeatedly logged.
        assertThat(countFallbackWarnings(logCapturer.getOutput()))
            .as("Subsequent reads must not generate additional "
                + "fallback warnings")
            .isZero();

      } finally {
        logCapturer.stopCapturing();
      }

    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Returns the total number of Create Session HTTP attempts,
   * including retries.
   *
   * @return Create Session request count.
   */
  private long getCreateSessionRequestCount() {
    return getInstrumentationMap(fs)
        .getOrDefault(CREATE_SESSION_REQUESTS.getStatName(), 0L);
  }

  /**
   * Counts occurrences of the fallback-entry log message.
   *
   * @param logOutput captured session manager log output.
   * @return number of fallback-entry messages.
   */
  private static int countFallbackWarnings(final String logOutput) {
    int count = 0;
    int index = 0;

    while ((index = logOutput.indexOf(
        FALLBACK_LOG_MESSAGE, index)) >= 0) {
      count++;
      index += FALLBACK_LOG_MESSAGE.length();
    }

    return count;
  }

  /**
   * Reads the file and verifies its contents.
   *
   * @param path file to read.
   * @throws Exception on failure of the read.
   */
  private void assertReadBack(final Path path) throws Exception {
    final byte[] actual = new byte[TEST_DATA.length];

    try (FSDataInputStream in = fs.open(path)) {
      in.readFully(actual);
    }

    assertThat(actual).isEqualTo(TEST_DATA);
  }
}