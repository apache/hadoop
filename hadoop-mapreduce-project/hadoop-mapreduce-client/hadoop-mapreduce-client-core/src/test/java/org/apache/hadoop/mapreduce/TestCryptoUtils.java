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
package org.apache.hadoop.mapreduce;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CryptoUtils}.
 */
public class TestCryptoUtils {

  private static Configuration confWithoutCodec(boolean encryptedSpill) {
    Configuration conf = new Configuration(false);
    conf.setBoolean(MRJobConfig.MR_ENCRYPTED_INTERMEDIATE_DATA, encryptedSpill);
    conf.set(HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY,
        "org.apache.hadoop.crypto.NoSuchCryptoCodec");
    return conf;
  }

  @Test
  public void testCreateIVFailsClearlyWithoutCodec() throws Exception {
    // The message names the exact codec list key for the configured suite.
    LambdaTestUtils.intercept(IOException.class,
        HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY,
        () -> CryptoUtils.createIV(confWithoutCodec(true)));
  }

  @Test
  public void testCryptoPaddingFailsClearlyWithoutCodec() throws Exception {
    LambdaTestUtils.intercept(IOException.class, "No crypto codec",
        () -> CryptoUtils.cryptoPadding(confWithoutCodec(true)));
  }

  @Test
  public void testCreateIVWithoutEncryptedSpillNeedsNoCodec()
      throws IOException {
    assertNull(CryptoUtils.createIV(confWithoutCodec(false)),
        "No IV expected when encrypted spill is disabled");
  }
}
