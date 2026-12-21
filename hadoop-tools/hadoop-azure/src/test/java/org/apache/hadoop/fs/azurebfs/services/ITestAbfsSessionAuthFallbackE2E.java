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

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.azurebfs.AbstractAbfsIntegrationTest;
import org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem;
import org.apache.hadoop.fs.azurebfs.constants.AbfsServiceType;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.AbfsRestOperationException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies OAuth fallback when session authentication is enabled
 * in the driver but unsupported by the storage account.
 */
public class ITestAbfsSessionAuthFallbackE2E extends AbstractAbfsIntegrationTest {

  private static final byte[] TEST_DATA =
      "session-auth-fallback-payload".getBytes(StandardCharsets.UTF_8);
  private static final int READ_COUNT = 10;

  private AzureBlobFileSystem fs;
  private AbfsBlobClient blobClient;
  private AbfsSessionManager sessionManager;

  public ITestAbfsSessionAuthFallbackE2E() throws Exception {
  }

  @BeforeEach
  public void setUp() throws Exception {
    Assumptions.assumeTrue(getAbfsServiceType() == AbfsServiceType.BLOB,
        "Session authentication requires the Blob endpoint.");
    Assumptions.assumeTrue(getConfiguration().isSessionAuthEnabled(),
        "Session authentication must be enabled.");

    fs = getFileSystem();
    blobClient = (AbfsBlobClient) fs.getAbfsStore().getClient(AbfsServiceType.BLOB);
    sessionManager = blobClient.getSessionManager();

    Assumptions.assumeTrue(blobClient.getAuthType() == AuthType.OAuth,
        "OAuth authentication is required.");
  }

  /**
   * Verify that an unsupported Create Session operation does
   * not fail reads and that subsequent requests remain in
   * OAuth fallback.
   *
   * @throws Exception on failure of any filesystem operation.
   */
  @Test
  public void testUnsupportedSessionAuthFallsBackToOAuth() throws Exception {
    // Confirm that the service does not support Create Session.
    try {
      blobClient.createSession(getTestTracingContext(fs, true));
      Assumptions.assumeTrue(false,
          "This test requires an account without Create Session support.");
    } catch (AbfsRestOperationException ex) {
      assertThat(ex.getStatusCode()).isIn(
          HttpURLConnection.HTTP_FORBIDDEN,
          HttpURLConnection.HTTP_BAD_REQUEST);
      assertThat(ex.getMessage()).containsIgnoringCase("FeatureNotEnabled");
    }

    final Path path = new Path("/session-auth-e2e/fallback-" + UUID.randomUUID());

    try {
      try (OutputStream out = fs.create(path, true)) {
        out.write(TEST_DATA);
      }

      assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();
      assertThat(sessionManager.getFallbackUntilForTesting()).isEqualTo(Instant.EPOCH);

      // The first read attempts Create Session and falls back to OAuth.
      assertReadBack(path);
      assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

      final Instant fallbackUntil = sessionManager.getFallbackUntilForTesting();
      assertThat(fallbackUntil)
          .as("Create Session failure must arm OAuth fallback")
          .isAfter(Instant.now());

      // Repeated reads must succeed without rearming fallback.
      for (int i = 0; i < READ_COUNT; i++) {
        assertReadBack(path);
        assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();
        assertThat(sessionManager.getFallbackUntilForTesting())
            .as("Read %s must not extend the fallback window", i)
            .isEqualTo(fallbackUntil);
      }
    } finally {
      fs.delete(path, false);
    }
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