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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests for the native AES-CTR self-test of {@link OpensslAesCtrCryptoCodec}.
 */
public class TestOpensslAesCtrCryptoCodecSelfTest {

  private static final String SELF_TEST_WARN = "failed its self-test and is";
  private static final String SIMULATED = "simulated failure";

  @AfterEach
  public void restoreSelfTest() {
    OpensslAesCtrCryptoCodec.setSelfTest(OpensslAesCtrCryptoCodec::runSelfTest);
  }

  private static LogCapturer captureCodecLogs() {
    return LogCapturer.captureLogs(
        LoggerFactory.getLogger(OpensslAesCtrCryptoCodec.class.getName()));
  }

  private static void assertFallsBack() {
    RuntimeException e = assertThrows(RuntimeException.class,
        OpensslAesCtrCryptoCodec::checkSelfTest,
        "checkSelfTest must throw when the self-test failed");
    assertEquals(SIMULATED, e.getMessage(), "Unexpected failure reason");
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
      assertFallsBack();
      assertFallsBack();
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
      OpensslAesCtrCryptoCodec.checkSelfTest();
      OpensslAesCtrCryptoCodec.checkSelfTest();
      assertEquals(1, runs.get(), "Self-test must run once per JVM");
      assertEquals(0, StringUtils.countMatches(logs.getOutput(), SELF_TEST_WARN),
          "No WARN expected, got: " + logs.getOutput());
    } finally {
      logs.stopCapturing();
    }
  }

  @Test
  public void testConstructorThrowsWhenSelfTestFails() {
    assumeNativeOpenssl();
    OpensslAesCtrCryptoCodec.setSelfTest(() -> SIMULATED);
    RuntimeException e = assertThrows(RuntimeException.class,
        OpensslAesCtrCryptoCodec::new,
        "The constructor must reject the codec after a failed self-test");
    assertEquals(SIMULATED, e.getMessage(), "Unexpected failure reason");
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
    assertThrows(IOException.class, () -> CryptoCodec.getInstanceOrThrow(conf),
        "getInstanceOrThrow must fail when no codec is available");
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
