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
import org.apache.hadoop.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.function.Supplier;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_KEY_PREFIX;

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

  private static Supplier<String> selfTest = OpensslAesCtrCryptoCodec::runSelfTest;
  // volatile: read without the class lock on the fast path.
  private static volatile boolean selfTestDone = false;
  private static volatile String selfTestFailureReason = null;
  private static boolean fallbackLogged = false;

  public OpensslAesCtrCryptoCodec() {
    String loadingFailureReason = OpensslCipher.getLoadingFailureReason();
    if (loadingFailureReason != null) {
      throw new RuntimeException(loadingFailureReason);
    }
    checkSelfTest();
  }

  /**
   * Check, once per JVM, that the native AES-CTR cipher can be initialized
   * and returns the expected output. When the self-test fails, the
   * constructor throws, so {@link CryptoCodec#getInstance} skips this codec
   * and uses the next configured one.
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
   * Reject this codec if the self-test failed: log one WARN per JVM and throw.
   *
   * @throws RuntimeException if the self-test failed.
   */
  @VisibleForTesting
  static void checkSelfTest() {
    String failureReason = getSelfTestFailureReason();
    if (failureReason == null) {
      return;
    }
    synchronized (OpensslAesCtrCryptoCodec.class) {
      if (!fallbackLogged) {
        fallbackLogged = true;
        LOG.warn("The native AES-CTR cipher ({}) failed its self-test and is "
            + "disabled for this JVM. The next codec in {}, if any, is used "
            + "instead. Cause: {}", getLibraryNameOrReason(),
            HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_KEY_PREFIX
                + CipherSuite.AES_CTR_NOPADDING.getConfigSuffix(),
            failureReason);
      }
    }
    throw new RuntimeException(failureReason);
  }

  @VisibleForTesting
  static synchronized void setSelfTest(Supplier<String> test) {
    selfTest = test;
    selfTestDone = false;
    selfTestFailureReason = null;
    fallbackLogged = false;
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
    return new OpensslCtrCipher(OpensslCipher.ENCRYPT_MODE,
            getCipherSuite());
  }

  @Override
  public Decryptor createDecryptor() throws GeneralSecurityException {
    return new OpensslCtrCipher(OpensslCipher.DECRYPT_MODE,
            getCipherSuite());
  }
}
