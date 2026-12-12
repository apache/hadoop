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
package org.apache.hadoop.crypto;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.GeneralSecurityException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.test.GenericTestUtils.LogCapturer;
import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests for the native AES-CTR self-test of {@link OpensslAesCtrCryptoCodec}.
 */
public class TestOpensslAesCtrCryptoCodecSelfTest {

  private static final String SELF_TEST_WARN = "failed its self-test and is";
  private static final String FAIL_ERROR = "falling back to another codec is "
      + "disabled";
  private static final String SIMULATED = "simulated failure";

  @AfterEach
  public void restoreSelfTest() {
    OpensslAesCtrCryptoCodec.setSelfTest(OpensslAesCtrCryptoCodec::runSelfTest);
    OpensslAesCtrCryptoCodec.resetFipsModeDetector();
  }

  private static Configuration confWithAction(String action) {
    Configuration conf = new Configuration(false);
    if (action != null) {
      conf.set(HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY, action);
    }
    return conf;
  }

  private static LogCapturer captureCodecLogs() {
    return LogCapturer.captureLogs(
        LoggerFactory.getLogger(OpensslAesCtrCryptoCodec.class.getName()));
  }

  /** Simulate a failed self-test and the given host FIPS state. */
  private static void simulateFailure(boolean fipsMode) {
    OpensslAesCtrCryptoCodec.setSelfTest(() -> SIMULATED);
    OpensslAesCtrCryptoCodec.setFipsModeDetector(() -> Optional.of(fipsMode));
  }

  private static void assertFallsBack(String action) throws Exception {
    LambdaTestUtils.intercept(RuntimeException.class, SIMULATED,
        () -> OpensslAesCtrCryptoCodec.checkSelfTest(confWithAction(action)));
  }

  private static String assertFails(String action) {
    String reason =
        OpensslAesCtrCryptoCodec.checkSelfTest(confWithAction(action));
    assertTrue(
        reason != null && reason.contains(FAIL_ERROR)
            && reason.contains(SIMULATED),
        "Expected a fail reason, got " + reason);
    return reason;
  }

  private static void assumeNativeOpenssl() {
    Assumptions.assumeTrue(OpensslCipher.getLoadingFailureReason() == null,
        "Native OpenSSL is not loaded");
  }

  private static byte[] jceEncrypt(byte[] key) throws Exception {
    Cipher cipher = Cipher.getInstance("AES/CTR/NoPadding");
    cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"),
        new IvParameterSpec(OpensslAesCtrCryptoCodec.KAT_IV));
    return cipher.doFinal(OpensslAesCtrCryptoCodec.KAT_PLAINTEXT);
  }

  @Test
  public void testKnownAnswerVectorsMatchJce() throws Exception {
    assertArrayEquals(
        OpensslAesCtrCryptoCodec.KAT_AES128_CIPHERTEXT,
        jceEncrypt(OpensslAesCtrCryptoCodec.KAT_AES128_KEY),
        "AES-128-CTR vector does not match JCE");
    assertArrayEquals(
        OpensslAesCtrCryptoCodec.KAT_AES256_CIPHERTEXT,
        jceEncrypt(OpensslAesCtrCryptoCodec.KAT_AES256_KEY),
        "AES-256-CTR vector does not match JCE");
  }

  @Test
  public void testFailedSelfTestRunsOnceAndWarnsOnce() throws Exception {
    AtomicInteger runs = new AtomicInteger();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> {
      runs.incrementAndGet();
      return SIMULATED;
    });
    LogCapturer logs = captureCodecLogs();
    try {
      // Default action is fallback: each codec instance is rejected.
      assertFallsBack(null);
      assertFallsBack(null);
      assertEquals(SIMULATED, OpensslAesCtrCryptoCodec.getSelfTestFailureReason(),
          "Unexpected cached failure reason");
      assertEquals(1, runs.get(), "Self-test must run once per JVM");
      assertEquals(1, StringUtils.countMatches(logs.getOutput(), SELF_TEST_WARN),
          "Expected exactly one WARN, got: " + logs.getOutput());
      assertTrue(
          logs.getOutput().contains(
              HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY),
          "WARN must name the codec configuration key");
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  public void testPassedSelfTestRunsOnceAndDoesNotWarn() {
    AtomicInteger runs = new AtomicInteger();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> {
      runs.incrementAndGet();
      return null;
    });
    LogCapturer logs = captureCodecLogs();
    try {
      assertNull(OpensslAesCtrCryptoCodec.checkSelfTest(confWithAction("fail")),
          "Self-test should pass");
      assertNull(OpensslAesCtrCryptoCodec.checkSelfTest(confWithAction(null)),
          "Self-test should still pass");
      assertEquals(1, runs.get(), "Self-test must run once per JVM");
      assertEquals(0, StringUtils.countMatches(logs.getOutput(), SELF_TEST_WARN),
          "No WARN expected, got: " + logs.getOutput());
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  public void testFailModeNeverFallsBackAndLogsErrorOnce() {
    simulateFailure(false);
    LogCapturer logs = captureCodecLogs();
    try {
      String reason = assertFails("fail");
      assertFails("FAIL ");
      assertTrue(
          reason.contains(HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY
              + "=fail") && reason.contains("FIPS mode disabled"),
          "Reason must name the key and value: " + reason);
      assertEquals(1, StringUtils.countMatches(logs.getOutput(), FAIL_ERROR),
          "Expected exactly one ERROR, got: " + logs.getOutput());
      assertEquals(0, StringUtils.countMatches(logs.getOutput(), SELF_TEST_WARN),
          "No fallback WARN expected, got: " + logs.getOutput());
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  public void testFailInFipsFallsBackWhenFipsIsOff() throws Exception {
    simulateFailure(false);
    assertFallsBack("fail-in-fips");
  }

  @Test
  public void testFailInFipsFailsWhenFipsIsOn() throws Exception {
    simulateFailure(true);
    String reason = assertFails("fail-in-fips");
    assertTrue(reason.contains("FIPS mode enabled"), "Reason must state FIPS mode: " + reason);
    // The default still falls back, even in FIPS mode.
    assertFallsBack(null);
    assertFallsBack("fallback");
  }

  @Test
  public void testFipsModeIsReadOnce() throws Exception {
    AtomicInteger reads = new AtomicInteger();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> SIMULATED);
    OpensslAesCtrCryptoCodec.setFipsModeDetector(() -> {
      reads.incrementAndGet();
      return Optional.of(false);
    });
    assertFallsBack("fail-in-fips");
    assertFallsBack("fail-in-fips");
    assertFails("fail");
    assertEquals(1, reads.get(), "FIPS mode must be read once per JVM");
  }

  @Test
  public void testUnreadableFipsStateFailsClosedAndIsNotCached() {
    AtomicInteger reads = new AtomicInteger();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> SIMULATED);
    OpensslAesCtrCryptoCodec.setFipsModeDetector(() -> {
      reads.incrementAndGet();
      return Optional.empty();
    });
    String reason = assertFails("fail-in-fips");
    assertTrue(reason.contains("FIPS mode enabled"),
        "Unreadable FIPS state must count as FIPS mode: " + reason);
    assertFails("fail-in-fips");
    assertEquals(2, reads.get(), "Unreadable FIPS state must not be cached");
  }

  @Test
  public void testUnknownValueFailsClosed() {
    simulateFailure(false);
    LogCapturer logs = captureCodecLogs();
    try {
      assertFails("fallbak");
      assertFails("fallbak");
      assertEquals(1, StringUtils.countMatches(logs.getOutput(), "Unknown value"),
          "Expected one unknown-value ERROR, got: " + logs.getOutput());
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  public void testFailModeKeepsOpensslCodecButRefusesToEncrypt()
      throws Exception {
    assumeNativeOpenssl();
    simulateFailure(false);
    Configuration conf = new Configuration();
    conf.set(HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY, "fail");
    CryptoCodec codec = CryptoCodec.getInstance(conf);
    assertTrue(codec instanceof OpensslAesCtrCryptoCodec,
        "Fail mode must keep the OpenSSL codec, got " + codec);
    LambdaTestUtils.intercept(GeneralSecurityException.class, FAIL_ERROR,
        codec::createEncryptor);
    LambdaTestUtils.intercept(GeneralSecurityException.class, FAIL_ERROR,
        codec::createDecryptor);
  }

  @Test
  public void testUnconfiguredInstanceFailsClosed() throws Exception {
    assumeNativeOpenssl();
    simulateFailure(false);
    OpensslAesCtrCryptoCodec codec = new OpensslAesCtrCryptoCodec();
    LambdaTestUtils.intercept(GeneralSecurityException.class, SIMULATED,
        codec::createEncryptor);
  }

  @Test
  public void testFallbackToJceWhenSelfTestFails() {
    assumeNativeOpenssl();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> "simulated failure");
    CryptoCodec codec = CryptoCodec.getInstance(new Configuration());
    assertTrue(codec instanceof JceAesCtrCryptoCodec,
        "Expected the JCE codec after a failed self-test, got " + codec);
  }

  @Test
  public void testNoCodecWhenOnlyOpensslIsConfiguredAndSelfTestFails() {
    assumeNativeOpenssl();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> "simulated failure");
    Configuration conf = new Configuration();
    conf.set(HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY,
        OpensslAesCtrCryptoCodec.class.getName());
    assertNull(CryptoCodec.getInstance(conf),
        "No codec expected when the only codec fails its self-test");
  }

  @Test
  public void testNativeSelfTestPasses() {
    assumeNativeOpenssl();
    assertNull(OpensslAesCtrCryptoCodec.getSelfTestFailureReason(),
        "Native AES-CTR self-test failed");
    CryptoCodec codec = CryptoCodec.getInstance(new Configuration());
    assertTrue(codec instanceof OpensslAesCtrCryptoCodec,
        "Expected the OpenSSL codec when its self-test passes, got "
        + codec);
  }
}
