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

package org.apache.hadoop.fs.azurebfs;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.constants.ConfigurationKeys;
import org.apache.hadoop.fs.azurebfs.constants.SessionAuthenticationType;
import org.apache.hadoop.fs.azurebfs.constants.TestConfigurationKeys;
import org.apache.hadoop.fs.azurebfs.contracts.annotations.ConfigurationValidationAnnotations.IntegerConfigurationValidatorAnnotation;
import org.apache.hadoop.fs.azurebfs.contracts.annotations.ConfigurationValidationAnnotations.BooleanConfigurationValidatorAnnotation;
import org.apache.hadoop.fs.azurebfs.contracts.annotations.ConfigurationValidationAnnotations.StringConfigurationValidatorAnnotation;
import org.apache.hadoop.fs.azurebfs.contracts.annotations.ConfigurationValidationAnnotations.LongConfigurationValidatorAnnotation;
import org.apache.hadoop.fs.azurebfs.contracts.annotations.ConfigurationValidationAnnotations.Base64StringConfigurationValidatorAnnotation;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.KeyProviderException;
import org.apache.hadoop.fs.azurebfs.utils.Base64;

import static org.apache.hadoop.fs.azurebfs.constants.ConfigurationKeys.FS_AZURE_SSL_CHANNEL_MODE_KEY;
import static org.apache.hadoop.fs.azurebfs.constants.FileSystemConfigurations.*;
import static org.assertj.core.api.Assertions.assertThat;

import org.apache.hadoop.fs.azurebfs.contracts.exceptions.InvalidConfigurationValueException;
import org.apache.hadoop.security.ssl.DelegatingSSLSocketFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Assertions;

/**
 * Test ConfigurationServiceFieldsValidation.
 */
public class TestAbfsConfigurationFieldsValidation {
  private AbfsConfiguration abfsConfiguration;

  private static final String INT_KEY = "intKey";
  private static final String LONG_KEY = "longKey";
  private static final String STRING_KEY = "stringKey";
  private static final String BASE64_KEY = "base64Key";
  private static final String BOOLEAN_KEY = "booleanKey";
  private static final int DEFAULT_INT = 4194304;
  private static final int DEFAULT_LONG = 4194304;

  private static final int TEST_INT = 1234565;
  private static final int TEST_LONG = 4194304;

  private final String accountName;
  private final String encodedString;
  private final String encodedAccountKey;

  @IntegerConfigurationValidatorAnnotation(ConfigurationKey = INT_KEY,
      MinValue = Integer.MIN_VALUE,
      MaxValue = Integer.MAX_VALUE,
      DefaultValue = DEFAULT_INT)
  private int intField;

  @LongConfigurationValidatorAnnotation(ConfigurationKey = LONG_KEY,
      MinValue = Long.MIN_VALUE,
      MaxValue = Long.MAX_VALUE,
      DefaultValue = DEFAULT_LONG)
  private int longField;

  @StringConfigurationValidatorAnnotation(ConfigurationKey = STRING_KEY,
      DefaultValue = "default")
  private String stringField;

  @Base64StringConfigurationValidatorAnnotation(ConfigurationKey = BASE64_KEY,
      DefaultValue = "base64")
  private String base64Field;

  @BooleanConfigurationValidatorAnnotation(ConfigurationKey = BOOLEAN_KEY,
      DefaultValue = false)
  private boolean boolField;

  public TestAbfsConfigurationFieldsValidation() throws Exception {
    super();
    this.accountName = "testaccount1.blob.core.windows.net";
    this.encodedString = Base64.encode("base64Value".getBytes(StandardCharsets.UTF_8));
    this.encodedAccountKey = Base64.encode("someAccountKey".getBytes(StandardCharsets.UTF_8));
    Configuration configuration = new Configuration();
    configuration.addResource(TestConfigurationKeys.TEST_CONFIGURATION_FILE_NAME);
    configuration.set(INT_KEY, "1234565");
    configuration.set(LONG_KEY, "4194304");
    configuration.set(STRING_KEY, "stringValue");
    configuration.set(BASE64_KEY, encodedString);
    configuration.set(BOOLEAN_KEY, "true");
    configuration.set(ConfigurationKeys.FS_AZURE_ACCOUNT_KEY_PROPERTY_NAME + "." + accountName, this.encodedAccountKey);
    abfsConfiguration = new AbfsConfiguration(configuration, accountName);
  }

  @Test
  public void testValidateFunctionsInConfigServiceImpl() throws Exception {
    Field[] fields = this.getClass().getDeclaredFields();
    for (Field field : fields) {
      field.setAccessible(true);
      if (field.isAnnotationPresent(IntegerConfigurationValidatorAnnotation.class)) {
        assertThat(abfsConfiguration.validateInt(field)).isEqualTo(TEST_INT);
      } else if (field.isAnnotationPresent(LongConfigurationValidatorAnnotation.class)) {
        assertThat(abfsConfiguration.validateLong(field)).isEqualTo(DEFAULT_LONG);
      } else if (field.isAnnotationPresent(StringConfigurationValidatorAnnotation.class)) {
        assertThat(abfsConfiguration.validateString(field)).isEqualTo("stringValue");
      } else if (field.isAnnotationPresent(Base64StringConfigurationValidatorAnnotation.class)) {
        assertThat(abfsConfiguration.validateBase64String(field)).isEqualTo(this.encodedString);
      } else if (field.isAnnotationPresent(BooleanConfigurationValidatorAnnotation.class)) {
        assertThat(abfsConfiguration.validateBoolean(field)).isEqualTo(true);
      }
    }
  }

  @Test
  public void testConfigServiceImplAnnotatedFieldsInitialized() throws Exception {
    // test that all the ConfigurationServiceImpl annotated fields have been initialized in the constructor
    assertThat(abfsConfiguration.getWriteBufferSize())
            .describedAs("Default value of write buffer size should be initialized")
            .isEqualTo(DEFAULT_WRITE_BUFFER_SIZE);
    assertThat(abfsConfiguration.getReadBufferSize())
            .describedAs("Default value of read buffer size should be initialized")
            .isEqualTo(DEFAULT_READ_BUFFER_SIZE);
    assertThat(abfsConfiguration.getMinBackoffIntervalMilliseconds())
            .describedAs("Default value of min backoff interval should be initialized")
            .isEqualTo(DEFAULT_MIN_BACKOFF_INTERVAL);
    assertThat(abfsConfiguration.getMaxBackoffIntervalMilliseconds())
            .describedAs("Default value of max backoff interval should be initialized")
            .isEqualTo(DEFAULT_MAX_BACKOFF_INTERVAL);
    assertThat(abfsConfiguration.getBackoffIntervalMilliseconds())
            .describedAs("Default value of backoff interval should be initialized")
            .isEqualTo(DEFAULT_BACKOFF_INTERVAL);
    assertThat(abfsConfiguration.getMaxIoRetries())
            .describedAs("Default value of max number of retries should be initialized")
            .isEqualTo(DEFAULT_MAX_RETRY_ATTEMPTS);
    assertThat(abfsConfiguration.getAzureBlockSize())
            .describedAs("Default value of azure block size should be initialized")
            .isEqualTo(MAX_AZURE_BLOCK_SIZE);
    assertThat(abfsConfiguration.getAzureBlockLocationHost())
            .describedAs("Default value of azure block location host should be initialized")
            .isEqualTo(AZURE_BLOCK_LOCATION_HOST_DEFAULT);
    assertThat(abfsConfiguration.getReadAheadRange())
            .describedAs("Default value of read ahead range should be initialized")
            .isEqualTo(DEFAULT_READ_AHEAD_RANGE);
    assertThat(abfsConfiguration.getHttpConnectionTimeout())
            .describedAs("Default value of http connection timeout should be initialized")
            .isEqualTo(DEFAULT_HTTP_CONNECTION_TIMEOUT);
    assertThat(abfsConfiguration.getHttpReadTimeout())
            .describedAs("Default value of http read timeout should be initialized")
            .isEqualTo(DEFAULT_HTTP_READ_TIMEOUT);
  }

  @Test
  public void testConfigBlockSizeInitialized() throws Exception {
    // test the block size annotated field has been initialized in the constructor
    assertThat(abfsConfiguration.getAzureBlockSize())
            .describedAs("Default value of max azure block size should be initialized")
            .isEqualTo(MAX_AZURE_BLOCK_SIZE);
  }

  @Test
  public void testGetAccountKey() throws Exception {
    String accountKey = abfsConfiguration.getStorageAccountKey();
    assertThat(accountKey).describedAs("Account Key should be initialized in configs")
            .isEqualTo(this.encodedAccountKey);
  }

  @Test
  public void testGetAccountKeyWithNonExistingAccountName() throws Exception {
      Assertions.assertThrows(KeyProviderException.class, () -> {
          Configuration configuration = new Configuration();
          configuration.addResource(TestConfigurationKeys.TEST_CONFIGURATION_FILE_NAME);
          configuration.unset(ConfigurationKeys.FS_AZURE_ACCOUNT_KEY_PROPERTY_NAME);
          AbfsConfiguration abfsConfig = new AbfsConfiguration(configuration, "bogusAccountName");
          abfsConfig.getStorageAccountKey();
      });
  }

  @Test
  public void testSSLSocketFactoryConfiguration()
      throws InvalidConfigurationValueException, IllegalAccessException, IOException {
    assertThat(abfsConfiguration.getPreferredSSLFactoryOption())
            .describedAs("By default SSL Channel Mode should be Default")
            .isEqualTo(DelegatingSSLSocketFactory.SSLChannelMode.Default);
    assertThat(abfsConfiguration.getPreferredSSLFactoryOption())
            .describedAs("By default SSL Channel Mode should be Default")
            .isNotEqualTo(DelegatingSSLSocketFactory.SSLChannelMode.Default_JSSE);
    assertThat(abfsConfiguration.getPreferredSSLFactoryOption())
            .describedAs("By default SSL Channel Mode should be Default")
            .isNotEqualTo(DelegatingSSLSocketFactory.SSLChannelMode.OpenSSL);
    Configuration configuration = new Configuration();
    configuration.setEnum(FS_AZURE_SSL_CHANNEL_MODE_KEY, DelegatingSSLSocketFactory.SSLChannelMode.Default_JSSE);
    AbfsConfiguration localAbfsConfiguration = new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getPreferredSSLFactoryOption())
            .describedAs("SSL Channel Mode should be Default_JSSE as set")
            .isEqualTo(DelegatingSSLSocketFactory.SSLChannelMode.Default_JSSE);

    configuration = new Configuration();
    configuration.setEnum(FS_AZURE_SSL_CHANNEL_MODE_KEY, DelegatingSSLSocketFactory.SSLChannelMode.OpenSSL);
    localAbfsConfiguration = new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getPreferredSSLFactoryOption())
            .describedAs("SSL Channel Mode should be OpenSSL as set")
            .isEqualTo(DelegatingSSLSocketFactory.SSLChannelMode.OpenSSL);
  }

  /**
   * Verify the default values of the session authentication
   * configuration properties.
   */
  @Test
  public void testSessionAuthenticationDefaults() throws Exception {
    Configuration configuration = new Configuration(false);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);

    assertThat(localAbfsConfiguration.isSessionAuthEnabled())
        .describedAs("Session authentication should be disabled by default")
        .isFalse();

    assertThat(localAbfsConfiguration.getSessionAuthenticationType())
        .describedAs("Default session authentication type should be HMAC")
        .isEqualTo(SessionAuthenticationType.HMAC);

    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .describedAs("Default session refresh threshold should be initialized")
        .isEqualTo(60);

    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Default session fallback duration should be initialized")
        .isEqualTo(300);

    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Default session retry count should be initialized")
        .isEqualTo(3);

    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Default session retry interval should be initialized")
        .isEqualTo(30);
  }

  /**
   * Verify that session authentication can be explicitly enabled
   * or disabled.
   */
  @Test
  public void testSessionAuthenticationEnabledConfiguration()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setBoolean(
        ConfigurationKeys.FS_AZURE_ENABLE_SESSION_AUTH, true);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.isSessionAuthEnabled())
        .describedAs("Session authentication should be enabled")
        .isTrue();
    configuration.setBoolean(
        ConfigurationKeys.FS_AZURE_ENABLE_SESSION_AUTH, false);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.isSessionAuthEnabled())
        .describedAs("Session authentication should be disabled")
        .isFalse();
  }

  /**
   * Verify that HMAC is accepted as a session authentication type.
   */
  @Test
  public void testSessionAuthenticationTypeConfiguration()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_AUTHENTICATION_TYPE,
        "HMAC");
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionAuthenticationType())
        .describedAs("Configured session authentication type")
        .isEqualTo(SessionAuthenticationType.HMAC);
  }

  /**
   * Verify that an unknown session authentication type is rejected.
   *
   * Include construction and getter invocation in the assertion
   * to support both eager and lazy configuration validation.
   */
  @Test
  public void testInvalidSessionAuthenticationType() {
    Configuration configuration = new Configuration(false);
    configuration.setBoolean(
        ConfigurationKeys.FS_AZURE_ENABLE_SESSION_AUTH, true);
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_AUTHENTICATION_TYPE,
        "INVALID");
    Assertions.assertThrows(IllegalArgumentException.class, () -> {
      AbfsConfiguration localAbfsConfiguration =
          new AbfsConfiguration(configuration, accountName);
      localAbfsConfiguration.getSessionAuthenticationType();
    });
  }

  /**
   * Verify valid session refresh threshold values, including
   * the minimum and maximum supported values.
   */
  @Test
  public void testSessionRefreshThresholdBoundaries()
      throws Exception {
    int[] validValues = {0, 1, 60, 299, 300};
    for (int value : validValues) {
      Configuration configuration = new Configuration(false);
      configuration.setInt(
          ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
          value);
      AbfsConfiguration localAbfsConfiguration =
          new AbfsConfiguration(configuration, accountName);
      assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
          .describedAs("Session refresh threshold for value %s", value)
          .isEqualTo(value);
    }
  }

  /**
   * Verify valid session fallback duration values, including
   * zero and the maximum supported value.
   */
  @Test
  public void testSessionFallbackDurationBoundaries()
      throws Exception {
    int[] validValues = {0, 1, 300, 3599, 3600};
    for (int value : validValues) {
      Configuration configuration = new Configuration(false);
      configuration.setInt(
          ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
          value);
      AbfsConfiguration localAbfsConfiguration =
          new AbfsConfiguration(configuration, accountName);
      assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
          .describedAs("Session fallback duration for value %s", value)
          .isEqualTo(value);
    }
  }

  /**
   * Verify valid session retry counts, including zero retries
   * and the maximum supported retry count.
   */
  @Test
  public void testSessionMaxRetryCountBoundaries()
      throws Exception {
    int[] validValues = {0, 1, 3, 9, 10};
    for (int value : validValues) {
      Configuration configuration = new Configuration(false);
      configuration.setInt(
          ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
          value);
      AbfsConfiguration localAbfsConfiguration =
          new AbfsConfiguration(configuration, accountName);
      assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
          .describedAs("Session max retry count for value %s", value)
          .isEqualTo(value);
    }
  }

  /**
   * Verify valid session retry intervals, including zero and
   * the maximum supported interval.
   */
  @Test
  public void testSessionRetryIntervalBoundaries()
      throws Exception {
    int[] validValues = {0, 1, 30, 599, 600};
    for (int value : validValues) {
      Configuration configuration = new Configuration(false);
      configuration.setInt(
          ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
          value);
      AbfsConfiguration localAbfsConfiguration =
          new AbfsConfiguration(configuration, accountName);
      assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
          .describedAs("Session retry interval for value %s", value)
          .isEqualTo(value);
    }
  }

  /**
   * Verify validation of negative and above-maximum session
   * refresh threshold values.
   */
  @Test
  public void testInvalidSessionRefreshThreshold()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        -1);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .describedAs("Negative refresh threshold should be clamped")
        .isEqualTo(0);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        301);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .describedAs("Refresh threshold above maximum should be clamped")
        .isEqualTo(300);
  }

  /**
   * Verify validation of negative and above-maximum session
   * fallback duration values.
   */
  @Test
  public void testInvalidSessionFallbackDuration()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        -1);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Negative fallback duration should be clamped")
        .isEqualTo(0);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        3601);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Fallback duration above maximum should be clamped")
        .isEqualTo(3600);
  }

  /**
   * Verify validation of negative and above-maximum session
   * retry counts.
   */
  @Test
  public void testInvalidSessionMaxRetryCount()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        -1);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Negative retry count should be clamped")
        .isEqualTo(0);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        11);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Retry count above maximum should be clamped")
        .isEqualTo(10);
  }

  /**
   * Verify validation of negative and above-maximum session
   * retry interval values.
   */
  @Test
  public void testInvalidSessionRetryInterval()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS, -1);

    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Negative retry interval should be clamped")
        .isEqualTo(0);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        601);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Retry interval above maximum should be clamped")
        .isEqualTo(600);
  }

  /**
   * Verify that malformed numeric session configuration
   * values fall back to their defaults.
   */
  @Test
  public void testMalformedSessionConfigurationValues()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        "invalid");
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        "invalid");
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        "invalid");
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        "invalid");
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .describedAs("Malformed refresh threshold should use default")
        .isEqualTo(60);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Malformed fallback duration should use default")
        .isEqualTo(300);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Malformed retry count should use default")
        .isEqualTo(3);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Malformed retry interval should use default")
        .isEqualTo(30);
  }

  /**
   * Verify that all session authentication configuration
   * properties can be overridden simultaneously.
   */
  @Test
  public void testCustomSessionConfiguration()
      throws Exception {
    Configuration configuration = new Configuration(false);
    configuration.setBoolean(
        ConfigurationKeys.FS_AZURE_ENABLE_SESSION_AUTH,
        true);
    configuration.set(
        ConfigurationKeys.FS_AZURE_SESSION_AUTHENTICATION_TYPE,
        "HMAC");
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        120);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        600);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        5);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        10);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.isSessionAuthEnabled())
        .isTrue();
    assertThat(localAbfsConfiguration.getSessionAuthenticationType())
        .isEqualTo(SessionAuthenticationType.HMAC);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .isEqualTo(120);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .isEqualTo(600);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .isEqualTo(5);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .isEqualTo(10);
  }

  public static AbfsConfiguration updateRetryConfigs(AbfsConfiguration abfsConfig,
      int retryCount,
      int backoffTime) {
    abfsConfig.setMaxIoRetries(retryCount);
    abfsConfig.setMaxBackoffIntervalMilliseconds(backoffTime);
    return abfsConfig;
  }
}
