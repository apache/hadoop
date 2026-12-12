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

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.VisibleForTesting;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_KEY_PREFIX;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_DEFAULT;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY;

/**
 * Implement the AES-CTR crypto codec using JNI into OpenSSL.
 */
@InterfaceAudience.Private
public class OpensslAesCtrCryptoCodec extends OpensslCtrCryptoCodec {

  private static final Logger LOG =
          LoggerFactory.getLogger(OpensslAesCtrCryptoCodec.class.getName());

  // Known-answer test vectors from NIST SP 800-38A, F.5.1 and F.5.5 (block #1).
  @VisibleForTesting
  static final byte[] KAT_IV =
      StringUtils.hexStringToByte("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");
  @VisibleForTesting
  static final byte[] KAT_PLAINTEXT =
      StringUtils.hexStringToByte("6bc1bee22e409f96e93d7e117393172a");
  @VisibleForTesting
  static final byte[] KAT_AES128_KEY =
      StringUtils.hexStringToByte("2b7e151628aed2a6abf7158809cf4f3c");
  @VisibleForTesting
  static final byte[] KAT_AES128_CIPHERTEXT =
      StringUtils.hexStringToByte("874d6191b620e3261bef6864990db6ce");
  @VisibleForTesting
  static final byte[] KAT_AES256_KEY = StringUtils.hexStringToByte(
      "603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4");
  @VisibleForTesting
  static final byte[] KAT_AES256_CIPHERTEXT =
      StringUtils.hexStringToByte("601ec313775789a5b7a7f504bbf3d228");

  private static final String FIPS_ENABLED_FILE =
      "/proc/sys/crypto/fips_enabled";

  /**
   * Values of {@code hadoop.security.crypto.openssl.self-test.on-failure}.
   */
  @VisibleForTesting
  enum SelfTestFailureAction {
    FALLBACK, FAIL_IN_FIPS, FAIL;

    /** @return the action for a config value, or null if unknown. */
    static SelfTestFailureAction parse(String value) {
      String v = value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
      switch (v) {
      case "fallback":
        return FALLBACK;
      case "fail-in-fips":
        return FAIL_IN_FIPS;
      case "fail":
        return FAIL;
      default:
        return null;
      }
    }

    boolean allowsFallback(boolean fipsMode) {
      return this == FALLBACK || (this == FAIL_IN_FIPS && !fipsMode);
    }
  }

  private static Supplier<String> selfTest = OpensslAesCtrCryptoCodec::runSelfTest;
  /** Returns the host FIPS state, or empty if it cannot be determined. */
  private static Supplier<Optional<Boolean>> fipsModeDetector =
      OpensslAesCtrCryptoCodec::isHostFipsEnabled;
  // volatile: read without the class lock on the fast path.
  private static volatile boolean selfTestDone = false;
  private static volatile String selfTestFailureReason = null;
  private static boolean fallbackLogged = false;
  private static boolean failLogged = false;
  private static boolean unknownValueLogged = false;
  private static boolean fipsUnknownLogged = false;
  /** Host FIPS mode cannot change while the process runs: read it once. */
  private static Boolean fipsModeCache = null;

  /**
   * Non-null when the native cipher must not be used; encryptors and
   * decryptors are then refused with this reason.
   */
  private volatile String unusableReason;

  public OpensslAesCtrCryptoCodec() {
    String loadingFailureReason = OpensslCipher.getLoadingFailureReason();
    if (loadingFailureReason != null) {
      throw new RuntimeException(loadingFailureReason);
    }
    // Refuse to encrypt until setConf decides how a failed self-test is
    // handled, so an instance that is never configured fails closed.
    unusableReason = getSelfTestFailureReason();
  }

  /**
   * Check, once per JVM, that the native AES-CTR cipher can be initialized
   * and returns the expected output. What happens when it fails is decided
   * per instance in {@link #setConf(Configuration)}.
   *
   * @return null if the self-test passed, otherwise the reason it failed.
   */
  public static String getSelfTestFailureReason() {
    if (selfTestDone) {
      return selfTestFailureReason;
    }
    synchronized (OpensslAesCtrCryptoCodec.class) {
      if (!selfTestDone) {
        selfTestFailureReason = selfTest.get();
        selfTestDone = true;
      }
      return selfTestFailureReason;
    }
  }

  /**
   * Apply {@code hadoop.security.crypto.openssl.self-test.on-failure} to the
   * self-test result. Logs once per JVM for each outcome. Unknown values
   * fail closed, so that a typo cannot enable the fallback.
   *
   * @param conf configuration of the codec instance.
   * @return null if the native cipher can be used; otherwise the reason
   *     encryption with this codec fails, because falling back is disabled.
   * @throws RuntimeException if the self-test failed and the next codec in
   *     the configured list must be used instead.
   */
  @VisibleForTesting
  static String checkSelfTest(Configuration conf) {
    String failureReason = getSelfTestFailureReason();
    if (failureReason == null) {
      return null;
    }
    return applyFailureAction(conf, failureReason);
  }

  private static synchronized String applyFailureAction(Configuration conf,
      String failureReason) {
    String value = conf.get(
        HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY,
        HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_DEFAULT);
    SelfTestFailureAction action = SelfTestFailureAction.parse(value);
    if (action == null) {
      if (!unknownValueLogged) {
        unknownValueLogged = true;
        LOG.error("Unknown value '{}' for {}, using fail.", value,
            HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY);
      }
      action = SelfTestFailureAction.FAIL;
    }
    boolean fipsMode = isFipsMode();
    if (action.allowsFallback(fipsMode)) {
      if (!fallbackLogged) {
        fallbackLogged = true;
        LOG.warn("The native AES-CTR cipher ({}) failed its self-test and is "
            + "disabled for this JVM. The next codec in {} is used instead. "
            + "Cause: {}", getLibraryNameOrReason(),
            HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_KEY_PREFIX
                + CipherSuite.AES_CTR_NOPADDING.getConfigSuffix(),
            failureReason);
      }
      throw new RuntimeException(failureReason);
    }
    String reason = "The native AES-CTR cipher (" + getLibraryNameOrReason()
        + ") failed its self-test and falling back to another codec is "
        + "disabled by " + HADOOP_SECURITY_CRYPTO_OPENSSL_SELF_TEST_ON_FAILURE_KEY
        + "=" + value + " (FIPS mode " + (fipsMode ? "enabled" : "disabled")
        + "). Cause: " + failureReason;
    if (!failLogged) {
      failLogged = true;
      LOG.error(reason);
    }
    return reason;
  }

  /**
   * Host FIPS mode, read once. If it cannot be determined, assume FIPS mode
   * (fail closed for fail-in-fips) and do not cache, so a later read can
   * still succeed. Called with the class lock held.
   */
  private static boolean isFipsMode() {
    if (fipsModeCache != null) {
      return fipsModeCache;
    }
    Optional<Boolean> detected = fipsModeDetector.get();
    if (!detected.isPresent()) {
      if (!fipsUnknownLogged) {
        fipsUnknownLogged = true;
        LOG.warn("Cannot read {}; assuming FIPS mode is enabled.",
            FIPS_ENABLED_FILE);
      }
      return true;
    }
    fipsModeCache = detected.get();
    return fipsModeCache;
  }

  /**
   * @return whether the Linux kernel reports FIPS mode: false if the file
   *     does not exist, empty if it exists but cannot be read.
   */
  private static Optional<Boolean> isHostFipsEnabled() {
    try {
      byte[] value = Files.readAllBytes(Paths.get(FIPS_ENABLED_FILE));
      return Optional.of(
          "1".equals(new String(value, StandardCharsets.UTF_8).trim()));
    } catch (NoSuchFileException e) {
      return Optional.of(false);
    } catch (IOException | RuntimeException e) {
      return Optional.empty();
    }
  }

  @VisibleForTesting
  static synchronized void setSelfTest(Supplier<String> test) {
    selfTest = test;
    selfTestDone = false;
    selfTestFailureReason = null;
    fallbackLogged = false;
    failLogged = false;
    unknownValueLogged = false;
    fipsUnknownLogged = false;
    fipsModeCache = null;
  }

  @VisibleForTesting
  static synchronized void setFipsModeDetector(
      Supplier<Optional<Boolean>> detector) {
    fipsModeDetector = detector;
    fipsModeCache = null;
  }

  @VisibleForTesting
  static synchronized void resetFipsModeDetector() {
    fipsModeDetector = OpensslAesCtrCryptoCodec::isHostFipsEnabled;
    fipsModeCache = null;
  }

  @Override
  public void setConf(Configuration conf) {
    String reason = checkSelfTest(conf);
    super.setConf(conf);
    unusableReason = reason;
  }

  @VisibleForTesting
  static String runSelfTest() {
    String loadingFailureReason = OpensslCipher.getLoadingFailureReason();
    if (loadingFailureReason != null) {
      return loadingFailureReason;
    }
    String failure = checkKnownAnswer(KAT_AES128_KEY, KAT_AES128_CIPHERTEXT);
    if (failure == null) {
      failure = checkKnownAnswer(KAT_AES256_KEY, KAT_AES256_CIPHERTEXT);
    }
    return failure;
  }

  private static String checkKnownAnswer(byte[] key, byte[] expected) {
    String name = "AES-" + (key.length * 8) + "-CTR";
    OpensslCipher cipher = null;
    try {
      cipher = OpensslCipher.getInstance(
          CipherSuite.AES_CTR_NOPADDING.getName());
      cipher.init(OpensslCipher.ENCRYPT_MODE, key, KAT_IV);
      ByteBuffer input = ByteBuffer.allocateDirect(KAT_PLAINTEXT.length);
      input.put(KAT_PLAINTEXT);
      input.flip();
      ByteBuffer output = ByteBuffer.allocateDirect(expected.length);
      cipher.update(input, output);
      output.flip();
      byte[] actual = new byte[output.remaining()];
      output.get(actual);
      if (!Arrays.equals(expected, actual)) {
        return name + " known-answer test returned unexpected output.";
      }
      return null;
    } catch (InternalError | UnsatisfiedLinkError | RuntimeException
        | GeneralSecurityException e) {
      return name + " known-answer test failed: " + e;
    } finally {
      if (cipher != null) {
        cipher.clean();
      }
    }
  }

  private static String getLibraryNameOrReason() {
    String loadingFailureReason = OpensslCipher.getLoadingFailureReason();
    return loadingFailureReason == null
        ? OpensslCipher.getLibraryName() : loadingFailureReason;
  }

  @Override
  public Logger getLogger() {
    return LOG;
  }

  @Override
  public CipherSuite getCipherSuite() {
    return CipherSuite.AES_CTR_NOPADDING;
  }

  @Override
  public void calculateIV(byte[] initIV, long counter, byte[] iv) {
    super.calculateIV(initIV, counter, iv,
            getCipherSuite().getAlgorithmBlockSize());
  }

  @Override
  public Encryptor createEncryptor() throws GeneralSecurityException {
    checkUsable();
    return new OpensslCtrCipher(OpensslCipher.ENCRYPT_MODE,
            getCipherSuite());
  }

  @Override
  public Decryptor createDecryptor() throws GeneralSecurityException {
    checkUsable();
    return new OpensslCtrCipher(OpensslCipher.DECRYPT_MODE,
            getCipherSuite());
  }

  private void checkUsable() throws GeneralSecurityException {
    String reason = unusableReason;
    if (reason != null) {
      throw new GeneralSecurityException(reason);
    }
  }
}
