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
package org.apache.hadoop.hdfs.protocol.datatransfer.sasl;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY;
import static org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES_KEY;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Collections;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.CipherOption;
import org.apache.hadoop.crypto.CipherSuite;
import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link DataTransferSaslUtil}.
 */
public class TestDataTransferSaslUtil {

  private static Configuration confWithoutCodec() {
    Configuration conf = new Configuration(false);
    conf.set(DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES_KEY,
        CipherSuite.AES_CTR_NOPADDING.getName());
    conf.set(HADOOP_SECURITY_CRYPTO_CODEC_CLASSES_AES_CTR_NOPADDING_KEY,
        "org.apache.hadoop.crypto.NoSuchCryptoCodec");
    return conf;
  }

  @Test
  public void testNegotiateCipherOptionFailsClearlyWithoutCodec()
      throws Exception {
    LambdaTestUtils.intercept(IOException.class, "No crypto codec",
        () -> DataTransferSaslUtil.negotiateCipherOption(confWithoutCodec(),
            Collections.singletonList(
                new CipherOption(CipherSuite.AES_CTR_NOPADDING))));
  }

  @Test
  public void testCreateStreamPairFailsClearlyWithoutCodec() throws Exception {
    byte[] key = new byte[16];
    byte[] iv = new byte[16];
    CipherOption option = new CipherOption(CipherSuite.AES_CTR_NOPADDING,
        key, iv, key, iv);
    LambdaTestUtils.intercept(IOException.class, "No crypto codec",
        () -> DataTransferSaslUtil.createStreamPair(confWithoutCodec(), option,
            new ByteArrayOutputStream(), new ByteArrayInputStream(new byte[0]),
            false));
  }
}
