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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Native OpenSSL failures handled without native code: the AES-CTR
 * self-test rejects a broken cipher, and {@link OpensslCtrCryptoCodec}
 * turns a native {@link InternalError} into an {@link IOException}.
 */
public class TestOpensslNativeFailures {

  private static final String INIT_ERROR = "Error in EVP_CipherInit_ex.";
  private static final String UPDATE_ERROR = "Error in EVP_CipherUpdate.";

  private static MockedStatic<OpensslCipher> mockGetInstance(
      OpensslCipher cipher) {
    MockedStatic<OpensslCipher> mocked = Mockito.mockStatic(OpensslCipher.class);
    mocked.when(() -> OpensslCipher.getInstance(anyString()))
        .thenReturn(cipher);
    return mocked;
  }

  private static void assertSelfTestFails(String expected) {
    String reason = OpensslAesCtrCryptoCodec.runSelfTest();
    assertNotNull(reason, "Self-test must fail");
    assertTrue(reason.contains(expected), "Unexpected self-test failure reason: " + reason);
  }

  @Test
  public void testSelfTestFailsOnInternalErrorFromInit() {
    OpensslCipher cipher = mock(OpensslCipher.class);
    doThrow(new InternalError(INIT_ERROR)).when(cipher)
        .init(anyInt(), any(byte[].class), any(byte[].class));
    try (MockedStatic<OpensslCipher> ignored = mockGetInstance(cipher)) {
      assertSelfTestFails("AES-128-CTR known-answer test failed: "
          + "java.lang.InternalError: " + INIT_ERROR);
    }
  }

  @Test
  public void testSelfTestFailsOnUnsatisfiedLinkError() {
    try (MockedStatic<OpensslCipher> mocked =
        Mockito.mockStatic(OpensslCipher.class)) {
      mocked.when(() -> OpensslCipher.getInstance(anyString()))
          .thenThrow(new UnsatisfiedLinkError("initContext"));
      assertSelfTestFails("known-answer test failed: "
          + "java.lang.UnsatisfiedLinkError");
    }
  }

  @Test
  public void testSelfTestFailsOnWrongOutput() {
    // The mocked update() writes nothing, so the output never matches.
    try (MockedStatic<OpensslCipher> ignored =
        mockGetInstance(mock(OpensslCipher.class))) {
      assertSelfTestFails(
          "AES-128-CTR known-answer test returned unexpected output");
    }
  }

  @Test
  public void testInitInternalErrorBecomesIOException() throws Exception {
    OpensslCipher cipher = mock(OpensslCipher.class);
    doThrow(new InternalError(INIT_ERROR)).when(cipher)
        .init(anyInt(), any(byte[].class), any(byte[].class));
    try (MockedStatic<OpensslCipher> ignored = mockGetInstance(cipher)) {
      OpensslCtrCryptoCodec.OpensslCtrCipher ctrCipher =
          new OpensslCtrCryptoCodec.OpensslCtrCipher(
              OpensslCipher.ENCRYPT_MODE, CipherSuite.AES_CTR_NOPADDING);
      IOException e = LambdaTestUtils.intercept(IOException.class,
          INIT_ERROR, () -> ctrCipher.init(new byte[16], new byte[16]));
      assertTrue(e.getCause() instanceof InternalError,
          "Cause must be the native InternalError: " + e.getCause());
    }
  }

  @Test
  public void testInitUnsatisfiedLinkErrorBecomesIOException()
      throws Exception {
    OpensslCipher cipher = mock(OpensslCipher.class);
    doThrow(new UnsatisfiedLinkError("init")).when(cipher)
        .init(anyInt(), any(byte[].class), any(byte[].class));
    try (MockedStatic<OpensslCipher> ignored = mockGetInstance(cipher)) {
      OpensslCtrCryptoCodec.OpensslCtrCipher ctrCipher =
          new OpensslCtrCryptoCodec.OpensslCtrCipher(
              OpensslCipher.ENCRYPT_MODE, CipherSuite.AES_CTR_NOPADDING);
      IOException e = LambdaTestUtils.intercept(IOException.class,
          "UnsatisfiedLinkError",
          () -> ctrCipher.init(new byte[16], new byte[16]));
      assertTrue(e.getCause() instanceof UnsatisfiedLinkError,
          "Cause must be the UnsatisfiedLinkError: " + e.getCause());
    }
  }

  @Test
  public void testUpdateInternalErrorBecomesIOException() throws Exception {
    OpensslCipher cipher = mock(OpensslCipher.class);
    when(cipher.update(any(ByteBuffer.class), any(ByteBuffer.class)))
        .thenThrow(new InternalError(UPDATE_ERROR));
    try (MockedStatic<OpensslCipher> ignored = mockGetInstance(cipher)) {
      OpensslCtrCryptoCodec.OpensslCtrCipher ctrCipher =
          new OpensslCtrCryptoCodec.OpensslCtrCipher(
              OpensslCipher.ENCRYPT_MODE, CipherSuite.AES_CTR_NOPADDING);
      ctrCipher.init(new byte[16], new byte[16]);
      IOException e = LambdaTestUtils.intercept(IOException.class,
          UPDATE_ERROR, () -> ctrCipher.encrypt(
              ByteBuffer.allocateDirect(16), ByteBuffer.allocateDirect(16)));
      assertTrue(e.getCause() instanceof InternalError,
          "Cause must be the native InternalError: " + e.getCause());
    }
  }
}
