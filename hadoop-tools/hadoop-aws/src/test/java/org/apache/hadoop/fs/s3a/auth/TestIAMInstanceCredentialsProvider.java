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

package org.apache.hadoop.fs.s3a.auth;

import java.io.IOException;
import java.net.ServerSocket;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.core.SdkSystemSetting;

import org.apache.hadoop.test.AbstractHadoopTestBase;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for IAMInstanceCredentials provider.
 * This is a bit tricky as we don't want to require running in EC2,
 * but nor do we want a test which doesn't work in EC2.
 */
public class TestIAMInstanceCredentialsProvider extends AbstractHadoopTestBase {

  private static final Logger LOG =
      LoggerFactory.getLogger(TestIAMInstanceCredentialsProvider.class);

  /**
   * Error string from
   * software.amazon.awssdk.auth.credentials.InstanceProfileCredentialsProvider,
   * if IAM resolution has been disabled: {@value}.
   */
  public static final String DISABLED =
      "IMDS credentials have been disabled by environment variable or system property";

  /**
   * System property read by the AWS SDK to override the EC2 instance
   * metadata service endpoint.
   */
  private static final String IMDS_ENDPOINT_PROPERTY =
      SdkSystemSetting.AWS_EC2_METADATA_SERVICE_ENDPOINT.property();

  /**
   * Value of {@link #IMDS_ENDPOINT_PROPERTY} before the test.
   */
  private String originalImdsEndpoint;

  /**
   * Point the SDK at a local port nothing listens on, so that
   * instance metadata lookups fail with a connection error wherever
   * the test runs. Without this, on a cloud VM (EC2 without an IAM role,
   * or any other cloud whose metadata service also answers on
   * 169.254.169.254) the lookup gets an HTTP response which is
   * not an IOException.
   */
  @BeforeEach
  public void setup() throws IOException {
    originalImdsEndpoint = System.getProperty(IMDS_ENDPOINT_PROPERTY);
    final int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    System.setProperty(IMDS_ENDPOINT_PROPERTY, "http://127.0.0.1:" + port);
  }

  @AfterEach
  public void teardown() {
    if (originalImdsEndpoint == null) {
      System.clearProperty(IMDS_ENDPOINT_PROPERTY);
    } else {
      System.setProperty(IMDS_ENDPOINT_PROPERTY, originalImdsEndpoint);
    }
  }

  /**
   * Test an immediate create/close.
   */
  @Test
  public void testIAMInstanceCredentialsProviderClose() throws Throwable {
    new IAMInstanceCredentialsProvider().close();
  }

  /**
   * Test instantiation.
   * The instance metadata endpoint is unreachable (see {@link #setup()}),
   * so the outcome depends only on the container credentials and
   * IMDS-disable settings.
   * <ol>
   *   <li> In an AWS container: credentials resolved.
   *        Assert the credentials comes with a key.</li>
   *   <li> Otherwise: NoAwsCredentialsException wraps network error trying
   *        to talk to the instance metadata service.
   *        Assert wrapped exception is an IOE.</li>
   *   <li> IMDS resolution disabled by env var/sysprop.
   *        NoAwsCredentialsException raised doesn't contain an IOE.
   *        Require the message to contain the {@link #DISABLED} text.</li>
   * </ol>
   */
  @Test
  public void testIAMInstanceCredentialsInstantiate() throws Throwable {
    try (IAMInstanceCredentialsProvider provider = new IAMInstanceCredentialsProvider()) {
      try {
        final AwsCredentials credentials = provider.resolveCredentials();
        // if we get here this test suite is running in an AWS container
        LOG.info("Credentials: retrieved from container: key={}",
            credentials.accessKeyId());
        assertThat(credentials.accessKeyId())
            .describedAs("Access key from container credentials")
            .isNotBlank();

        // and if we get here, so does a second call
        provider.resolveCredentials();
      } catch (NoAwsCredentialsException expected) {
        // this is expected if the test is not running in an AWS container
        LOG.info("Not running in an AWS container");
        LOG.info("Exception raised", expected);
        // and we expect to have fallen back to InstanceProfileCredentialsProvider
        assertThat(provider.isContainerCredentialsProvider())
            .describedAs("%s: should be using InstanceProfileCredentialsProvider", provider)
            .isFalse();
        final Throwable cause = expected.getCause();
        if (cause == null) {
          throw expected;
        }
        if (!(cause instanceof IOException)
            && !cause.toString().contains(DISABLED)) {
          throw new AssertionError("Cause not a IOException", cause);
        }
      }
    }
  }


}
