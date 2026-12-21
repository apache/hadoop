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

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.azurebfs.AbstractAbfsIntegrationTest;
import org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem;
import org.apache.hadoop.fs.azurebfs.constants.AbfsServiceType;

import static org.apache.hadoop.fs.azurebfs.constants.FileSystemConfigurations.MAX_SESSION_REFRESH_THRESHOLD_SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test end-to-end Blob Storage session authentication against a live
 * account. Verifies Create Session, session caching, invalidation,
 * refresh, and request-signing integration.
 *
 * <p>Requires a Blob-endpoint-capable storage account with
 * Create Session API enabled.
 */
public class ITestAbfsSessionAuthE2E
    extends AbstractAbfsIntegrationTest {

  private static final String TEST_DATA = "session-auth-e2e-payload";
  private static final int CONCURRENT_READERS = 8;

  private AzureBlobFileSystem fs;
  private AbfsBlobClient blobClient;
  private AbfsSessionManager sessionManager;
  private static final int MAX_SESSION_LIFETIME_SECONDS = 600;
  private static final int SINGLE_FLIGHT_TIMEOUT_SECONDS = 30;
  private static final int CONCURRENT_READ_TIMEOUT_SECONDS = 60;
  private static final int REFRESH_TIMEOUT_SECONDS = 30;
  private static final int REFRESH_POLL_INTERVAL_MILLIS = 100;
  private static final int SUSTAINED_READ_BLOB_COUNT = 20;
  private static final int LARGE_FILE_SIZE = 4 * 1024 * 1024;

  public ITestAbfsSessionAuthE2E() throws Exception {
  }

  @BeforeEach
  public void setUp() throws Exception {
    Assumptions.assumeTrue(
        getAbfsServiceType() == AbfsServiceType.BLOB,
        "Session authentication is only supported on the Blob endpoint.");
    Assumptions.assumeTrue(
        getConfiguration().isSessionAuthEnabled(),
        "Session authentication is disabled; set "
            + "fs.azure.enable.session.auth=true to enable this suite.");
    fs = getFileSystem();
    blobClient = (AbfsBlobClient) fs.getAbfsStore()
        .getClient(AbfsServiceType.BLOB);
    sessionManager = blobClient.getSessionManager();
  }

  /**
   * Verify Create Session returns all required fields
   * and a valid expiration time.
   *
   * @throws Exception on failure of the round-trip call.
   */
  @Test
  public void testCreateSessionRoundTrip() throws Exception {
    final Instant callTime = Instant.now();
    SessionCredentials creds = blobClient.createSession(
        getTestTracingContext(fs, true));

    assertThat(creds).isNotNull();
    assertThat(creds.getSessionId()).isNotBlank();
    assertThat(creds.getSessionToken()).isNotBlank();
    assertThat(creds.getSessionKey()).isNotEmpty();
    assertThat(creds.getAuthenticationType())
        .isEqualToIgnoringCase("HMAC");
    assertThat(creds.getExpirationTime()).isAfter(callTime);
    assertThat(creds.getExpirationTime())
        .isBefore(callTime.plusSeconds(MAX_SESSION_LIFETIME_SECONDS));
  }

  /**
   * Verify that independent Create Session calls return
   * distinct sessions.
   *
   * @throws Exception on failure of either call.
   */
  @Test
  public void testTwoCreateSessionCallsReturnDistinctSessions()
      throws Exception {
    SessionCredentials first = blobClient.createSession(
        getTestTracingContext(fs, true));
    SessionCredentials second = blobClient.createSession(
        getTestTracingContext(fs, true));

    assertThat(second.getSessionId())
        .isNotEqualTo(first.getSessionId());
    assertThat(second.getSessionToken())
        .isNotEqualTo(first.getSessionToken());
  }

  /**
   * Verify that the session manager caches a live session
   * across requests.
   *
   * @throws Exception on failure of session creation.
   */
  @Test
  public void testSessionManagerCachesLiveSession() throws Exception {
    invalidateCachedSession(sessionManager);

    SessionKeyCredentials first = sessionManager.getSessionCredentials(
        getTestTracingContext(fs, true));
    SessionKeyCredentials second = sessionManager.getSessionCredentials(
        getTestTracingContext(fs, true));

    assertThat(first).isNotNull();
    assertThat(second).isSameAs(first);
  }

  /**
   * Verify that invalidating the cached credentials forces
   * creation of a new session.
   *
   * @throws Exception on failure of session creation.
   */
  @Test
  public void testInvalidationForcesFreshLiveSession()
      throws Exception {
    invalidateCachedSession(sessionManager);

    SessionKeyCredentials before = sessionManager.getSessionCredentials(
        getTestTracingContext(fs, true));
    assertThat(before).isNotNull();
    final String tokenBefore = before.getSessionToken();

    sessionManager.invalidateCurrentSession(before);
    assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

    SessionKeyCredentials after = sessionManager.getSessionCredentials(
        getTestTracingContext(fs, true));
    assertThat(after).isNotNull();
    assertThat(after).isNotSameAs(before);
    assertThat(after.getSessionToken()).isNotEqualTo(tokenBefore);
  }

  /**
   * Verify that invalidating old session credentials does
   * not invalidate a newer cached session.
   *
   * @throws Exception on failure of session creation.
   */
  @Test
  public void testInvalidationOfOldSessionPreservesNewSession()
      throws Exception {
    invalidateCachedSession(sessionManager);

    final SessionKeyCredentials oldSession =
        sessionManager.getSessionCredentials(
            getTestTracingContext(fs, true));
    assertThat(oldSession).isNotNull();

    // Simulate the first rejection of the old session.
    sessionManager.invalidateCurrentSession(oldSession);
    assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

    // Create a replacement session.
    final SessionKeyCredentials newSession =
        sessionManager.getSessionCredentials(
            getTestTracingContext(fs, true));
    assertThat(newSession).isNotNull();
    assertThat(newSession).isNotSameAs(oldSession);
    assertThat(newSession.getSessionToken())
        .isNotEqualTo(oldSession.getSessionToken());

    // Simulate a delayed rejection of the old session.
    sessionManager.invalidateCurrentSession(oldSession);

    // The newer session must remain cached.
    assertThat(sessionManager.getCachedCredentialsForTesting())
        .isSameAs(newSession);
    assertThat(sessionManager.getSessionCredentials(
        getTestTracingContext(fs, true))).isSameAs(newSession);
  }

  /**
   * Verify a complete create-read-delete lifecycle using
   * session authentication without OAuth fallback.
   *
   * @throws Exception on failure of any filesystem operation.
   */
  @Test
  public void testCreateReadDeleteWithSessionAuth() throws Exception {
    final Path path = uniqueTestPath("basic");
    writeFile(path, TEST_DATA);

    try {
      invalidateCachedSession(sessionManager);
      assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

      // The first read must acquire a session.
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();
      final SessionKeyCredentials cached = sessionManager.getCachedCredentialsForTesting();

      // The subsequent read must reuse the session.
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();
      assertThat(sessionManager.getCachedCredentialsForTesting())
          .as("Subsequent read must reuse the cached session")
          .isSameAs(cached);
    } finally {
      assertThat(fs.delete(path, false)).isTrue();
    }
  }

  /**
   * Verify that a large file can be read correctly
   * with session authentication enabled.
   *
   * @throws Exception on failure of the write, read, or cleanup.
   */
  @Test
  public void testLargeReadWithSessionAuth() throws Exception {
    final Path path = uniqueTestPath("large");
    final int size = LARGE_FILE_SIZE;
    final byte[] payload = generatePayload(size);

    try (OutputStream out = fs.create(path, true)) {
      out.write(payload);
    }

    try (FSDataInputStream in = fs.open(path)) {
      byte[] readBuffer = new byte[size];
      int totalRead = 0;
      while (totalRead < size) {
        int n = in.read(readBuffer, totalRead, size - totalRead);
        if (n < 0) {
          break;
        }
        totalRead += n;
      }
      assertThat(totalRead).isEqualTo(size);
      assertThat(readBuffer).isEqualTo(payload);
      assertSessionAuthActive();
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify that concurrent cold-cache callers observe
   * the same session credentials.
   *
   * @throws Exception on failure of a worker or the join.
   */
  @Test
  public void testSingleFlightUnderConcurrentReaders()
      throws Exception {
    invalidateCachedSession(sessionManager);

    final int threads = CONCURRENT_READERS;
    final CountDownLatch startGate = new CountDownLatch(1);
    final CountDownLatch done = new CountDownLatch(threads);
    final SessionKeyCredentials[] observed =
        new SessionKeyCredentials[threads];
    final AtomicInteger errors = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(threads);

    try {
      for (int i = 0; i < threads; i++) {
        final int idx = i;
        pool.submit(() -> {
          try {
            startGate.await();
            observed[idx] = sessionManager.getSessionCredentials(
                getTestTracingContext(fs, true));
          } catch (Exception e) {
            errors.incrementAndGet();
          } finally {
            done.countDown();
          }
        });
      }
      startGate.countDown();

      assertThat(done.await(SINGLE_FLIGHT_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(errors.get()).isZero();

      SessionKeyCredentials winner = observed[0];
      assertThat(winner).isNotNull();
      for (int i = 1; i < threads; i++) {
        assertThat(observed[i]).isSameAs(winner);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  /**
   * Verify that concurrent readers reuse a cached session.
   *
   * @throws Exception on failure of a reader or cleanup.
   */
  @Test
  public void testConcurrentReadersReuseSingleSession()
      throws Exception {
    final Path path = uniqueTestPath("concurrent");
    writeFile(path, TEST_DATA);

    try {
      invalidateCachedSession(sessionManager);
      SessionKeyCredentials initial = sessionManager.getSessionCredentials(
          getTestTracingContext(fs, true));
      assertThat(initial).isNotNull();

      final int readers = CONCURRENT_READERS;
      final CountDownLatch startGate = new CountDownLatch(1);
      final CountDownLatch done = new CountDownLatch(readers);
      final AtomicInteger successes = new AtomicInteger();
      final AtomicInteger errors = new AtomicInteger();
      ExecutorService pool = Executors.newFixedThreadPool(readers);

      try {
        for (int i = 0; i < readers; i++) {
          pool.submit(() -> {
            try {
              startGate.await();
              assertReadBack(path, TEST_DATA);
              successes.incrementAndGet();
            } catch (Throwable t) {
              errors.incrementAndGet();
            } finally {
              done.countDown();
            }
          });
        }
        startGate.countDown();

        assertThat(done.await(CONCURRENT_READ_TIMEOUT_SECONDS,
            TimeUnit.SECONDS)).isTrue();
        assertThat(errors.get()).isZero();
        assertThat(successes.get()).isEqualTo(readers);

        assertSessionAuthActive();
        assertThat(sessionManager.getCachedCredentialsForTesting())
            .as("Concurrent readers must reuse the original session")
            .isSameAs(initial);
      } finally {
        pool.shutdownNow();
      }
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify that invalidating a session between reads is
   * transparent to the caller and a fresh session is acquired.
   *
   * @throws Exception on failure of a filesystem operation.
   */
  @Test
  public void testInvalidateBetweenReadsIsTransparent() throws Exception {
    final Path path = uniqueTestPath("invalidate");
    writeFile(path, TEST_DATA);

    try {
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();
      final SessionKeyCredentials cached = sessionManager.getCachedCredentialsForTesting();

      sessionManager.invalidateCurrentSession(cached);
      assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

      // The next read must acquire a fresh session.
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();
      assertThat(sessionManager.getCachedCredentialsForTesting())
          .as("Invalidated session must be replaced")
          .isNotSameAs(cached);
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify writes remain successful with session
   * authentication enabled.
   *
   * @throws Exception on failure of the write, read, or cleanup.
   */
  @Test
  public void testWriteFallsBackAndSucceeds() throws Exception {
    final Path path = uniqueTestPath("write-fallback");
    writeFile(path, TEST_DATA);
    try {
      assertThat(fs.exists(path)).isTrue();
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify directory listing uses the underlying
   * authentication and succeeds.
   *
   * @throws Exception on failure of the listing or cleanup.
   */
  @Test
  public void testDirectoryListingFallsBackAndSucceeds()
      throws Exception {
    final Path dir = new Path(
        "/session-auth-e2e/listing-" + UUID.randomUUID());
    fs.mkdirs(dir);

    try {
      final Path child = new Path(
          dir, "child-" + UUID.randomUUID() + ".txt");
      writeFile(child, TEST_DATA);

      FileStatus[] entries = fs.listStatus(dir);
      assertThat(entries).isNotNull();
      assertThat(entries).anySatisfy(status ->
          assertThat(status.getPath().getName())
              .isEqualTo(child.getName()));
    } finally {
      fs.delete(dir, true);
    }
  }

  /**
   * Verify that session-eligible reads and ineligible
   * writes interoperate correctly.
   *
   * @throws Exception on failure of a filesystem operation.
   */
  @Test
  public void testMixedEligibilityWorkloadSucceeds()
      throws Exception {
    final Path a = uniqueTestPath("mixed-a");
    final Path b = uniqueTestPath("mixed-b");
    final Path c = uniqueTestPath("mixed-c");

    try {
      writeFile(a, "payload-a");
      assertReadBack(a, "payload-a");
      assertSessionAuthActive();

      writeFile(b, "payload-b");
      assertReadBack(a, "payload-a");
      assertReadBack(b, "payload-b");
      assertSessionAuthActive();

      writeFile(c, "payload-c");
      assertReadBack(c, "payload-c");
      assertReadBack(a, "payload-a");
      assertSessionAuthActive();
    } finally {
      fs.delete(a, false);
      fs.delete(b, false);
      fs.delete(c, false);
    }
  }

  /**
   * Verify that an extended attribute read uses
   * the underlying authentication.
   *
   * @throws Exception on failure of a filesystem operation.
   */
  @Test
  public void testExtendedAttributeReadFallsBackAndSucceeds()
      throws Exception {
    final Path path = uniqueTestPath("xattr-fallback");
    final String attributeName = "user.someKey";
    final byte[] attributeValue =
        "session-auth-metadata".getBytes(StandardCharsets.UTF_8);
    writeFile(path, TEST_DATA);

    try {
      fs.setXAttr(path, attributeName, attributeValue);
      // HEAD requests are not eligible for session authentication.
      assertThat(fs.getXAttr(path, attributeName))
          .isEqualTo(attributeValue);
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify that repeated session invalidation does not affect
   * the read path and each invalidation leads to a fresh session.
   *
   * @throws Exception on failure of a filesystem operation.
   */
  @Test
  public void testRepeatedInvalidationLeavesReadPathHealthy() throws Exception {
    final Path path = uniqueTestPath("repeated-invalidate");
    writeFile(path, TEST_DATA);

    try {
      assertReadBack(path, TEST_DATA);
      assertSessionAuthActive();

      for (int i = 0; i < 5; i++) {
        final SessionKeyCredentials cached = sessionManager.getCachedCredentialsForTesting();
        assertThat(cached).isNotNull();

        sessionManager.invalidateCurrentSession(cached);
        assertThat(sessionManager.getCachedCredentialsForTesting()).isNull();

        assertReadBack(path, TEST_DATA);
        assertSessionAuthActive();
        assertThat(sessionManager.getCachedCredentialsForTesting())
            .as("Iteration %s must acquire a fresh session", i)
            .isNotSameAs(cached);
      }
    } finally {
      fs.delete(path, false);
    }
  }

  /**
   * Verify that sequential reads across multiple blobs
   * reuse the same cached session.
   *
   * @throws Exception on failure of a filesystem operation.
   */
  @Test
  public void testSustainedSequentialReadsUseSingleSession()
      throws Exception {
    final int blobCount = SUSTAINED_READ_BLOB_COUNT;
    final Path[] paths = new Path[blobCount];

    try {
      for (int i = 0; i < blobCount; i++) {
        paths[i] = uniqueTestPath("sustained-" + i);
        writeFile(paths[i], TEST_DATA + "-" + i);
      }

      invalidateCachedSession(sessionManager);
      SessionKeyCredentials initial = sessionManager.getSessionCredentials(
          getTestTracingContext(fs, true));
      assertThat(initial).isNotNull();

      for (int i = 0; i < blobCount; i++) {
        assertReadBack(paths[i], TEST_DATA + "-" + i);
      }

      assertSessionAuthActive();
      assertThat(sessionManager.getSessionCredentials(
          getTestTracingContext(fs, true))).isSameAs(initial);
    } finally {
      for (Path p : paths) {
        if (p != null) {
          try {
            fs.delete(p, false);
          } catch (Exception ignored) {
            // Best-effort cleanup.
          }
        }
      }
    }
  }

  /**
   * Verify that proactive refresh replaces the cached
   * session with newly created credentials.
   *
   * @throws Exception on failure of session creation or refresh.
   */
  @Test
  public void testForcedRefreshMintsNewSession() throws Exception {
    final Configuration conf = new Configuration(fs.getConf());
    // Use the maximum supported refresh threshold.
    conf.setInt("fs.azure.session.refresh.threshold.seconds", MAX_SESSION_REFRESH_THRESHOLD_SECONDS);

    try (AzureBlobFileSystem forcedRefreshFs =
             (AzureBlobFileSystem) FileSystem.newInstance(
                 fs.getUri(), conf)) {
      final AbfsBlobClient forcedBlobClient =
          (AbfsBlobClient) forcedRefreshFs.getAbfsStore()
              .getClient(AbfsServiceType.BLOB);
      final AbfsSessionManager mgr = forcedBlobClient.getSessionManager();

      SessionKeyCredentials original = mgr.getSessionCredentials(
          getTestTracingContext(forcedRefreshFs, true));
      assertThat(original).isNotNull();
      final String originalToken = original.getSessionToken();

      final Instant expiry = mgr.getCachedExpiryForTesting();
      assertThat(expiry).isNotNull();

      // This test requires the session to be inside the
      // configured 300-second refresh window.
      Assumptions.assumeTrue(
          !Instant.now().isBefore(
              expiry.minusSeconds(MAX_SESSION_REFRESH_THRESHOLD_SECONDS)),
          "Session lifetime exceeds the configured refresh threshold.");

      SessionKeyCredentials duringRefresh = mgr.getSessionCredentials(
          getTestTracingContext(forcedRefreshFs, true));
      assertThat(duringRefresh).isSameAs(original);

      // Observe the cache directly without triggering
      // additional refresh requests.
      final long deadline = System.nanoTime()
          + TimeUnit.SECONDS.toNanos(REFRESH_TIMEOUT_SECONDS);
      SessionKeyCredentials afterRefresh =
          mgr.getCachedCredentialsForTesting();
      while ((afterRefresh == null
          || originalToken.equals(afterRefresh.getSessionToken()))
          && System.nanoTime() < deadline) {
        Thread.sleep(REFRESH_POLL_INTERVAL_MILLIS);
        afterRefresh = mgr.getCachedCredentialsForTesting();
      }

      assertThat(afterRefresh).isNotNull();
      assertThat(afterRefresh).isNotSameAs(original);
      assertThat(afterRefresh.getSessionToken())
          .isNotEqualTo(originalToken);
    }
  }

  /**
   * Verify that independent filesystem instances
   * maintain independent sessions.
   *
   * @throws Exception on failure of session creation.
   */
  @Test
  public void testTwoFilesystemInstancesHaveIndependentSessions()
      throws Exception {
    final Configuration conf = new Configuration(fs.getConf());

    try (AzureBlobFileSystem fs2 =
             (AzureBlobFileSystem) FileSystem.newInstance(
                 fs.getUri(), conf)) {
      final AbfsBlobClient blobClient2 =
          (AbfsBlobClient) fs2.getAbfsStore()
              .getClient(AbfsServiceType.BLOB);
      final AbfsSessionManager mgr2 = blobClient2.getSessionManager();

      invalidateCachedSession(sessionManager);
      invalidateCachedSession(mgr2);

      SessionKeyCredentials c1 = sessionManager.getSessionCredentials(
          getTestTracingContext(fs, true));
      SessionKeyCredentials c2 = mgr2.getSessionCredentials(
          getTestTracingContext(fs2, true));

      assertThat(c1).isNotNull();
      assertThat(c2).isNotNull();
      assertThat(c1).isNotSameAs(c2);
      assertThat(c1.getSessionToken()).isNotEqualTo(c2.getSessionToken());
    }
  }

  /**
   * Invalidates the currently cached session, if present.
   *
   * @param manager session manager to invalidate.
   */
  private void invalidateCachedSession(
      final AbfsSessionManager manager) {
    final SessionKeyCredentials cached =
        manager.getCachedCredentialsForTesting();
    if (cached != null) {
      manager.invalidateCurrentSession(cached);
    }
  }

  /**
   * Writes the given UTF-8 payload to the specified path.
   *
   * @param path path to write.
   * @param content payload to write.
   * @throws IOException on failure of the write.
   */
  private void writeFile(
      final Path path,
      final String content) throws IOException {
    try (OutputStream out = fs.create(path, true)) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    }
  }

  /**
   * Reads the specified path and verifies its contents.
   *
   * @param path path to read.
   * @param expected expected UTF-8 payload.
   * @throws IOException on failure of the read.
   */
  private void assertReadBack(
      final Path path,
      final String expected) throws IOException {
    final byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);

    try (FSDataInputStream in = fs.open(path)) {
      byte[] buf = new byte[expectedBytes.length];
      int totalRead = 0;
      while (totalRead < expectedBytes.length) {
        int n = in.read(buf, totalRead, expectedBytes.length - totalRead);
        if (n < 0) {
          break;
        }
        totalRead += n;
      }
      assertThat(totalRead).isEqualTo(expectedBytes.length);
      assertThat(buf).isEqualTo(expectedBytes);
    }
  }

  /**
   * Builds a unique test path.
   *
   * @param label test path descriptor.
   * @return unique test path.
   */
  private Path uniqueTestPath(final String label) {
    return new Path(
        "/session-auth-e2e/" + label + "-" + UUID.randomUUID() + ".txt");
  }

  /**
   * Generates a deterministic payload.
   *
   * @param size number of bytes to generate.
   * @return payload buffer.
   */
  private static byte[] generatePayload(final int size) {
    byte[] payload = new byte[size];
    for (int i = 0; i < size; i++) {
      payload[i] = (byte) (i & 0xff);
    }
    return payload;
  }

  /**
   * Verifies that a valid session is cached and OAuth fallback is not active.
   */
  private void assertSessionAuthActive() {
    assertThat(sessionManager.getCachedCredentialsForTesting())
        .as("Session credentials must be cached")
        .isNotNull();
    assertThat(sessionManager.getCachedExpiryForTesting())
        .as("Cached session must not be expired")
        .isAfter(Instant.now());
    assertThat(sessionManager.getFallbackUntilForTesting())
        .as("OAuth fallback must not be active")
        .isBeforeOrEqualTo(Instant.now());
  }
}