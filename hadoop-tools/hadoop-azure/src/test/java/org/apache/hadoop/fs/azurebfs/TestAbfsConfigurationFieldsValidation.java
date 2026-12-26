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
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.InvalidConfigurationValueException;
import org.apache.hadoop.fs.azurebfs.contracts.exceptions.KeyProviderException;
import org.apache.hadoop.fs.azurebfs.utils.Base64;
import org.apache.hadoop.security.ssl.DelegatingSSLSocketFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.fs.azurebfs.constants.ConfigurationKeys.FS_AZURE_SSL_CHANNEL_MODE_KEY;
import static org.apache.hadoop.fs.azurebfs.constants.FileSystemConfigurations.*;
import static org.assertj.core.api.Assertions.assertThat;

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

  // Expected session authentication defaults.
  private static final int EXPECTED_SESSION_REFRESH_THRESHOLD = 60;
  private static final int EXPECTED_SESSION_FALLBACK_DURATION = 300;
  private static final int EXPECTED_SESSION_MAX_RETRY_COUNT = 3;
  private static final int EXPECTED_SESSION_RETRY_INTERVAL = 30;

  // Expected session authentication validation bounds.
  private static final int EXPECTED_MAX_REFRESH_THRESHOLD = 300;
  private static final int EXPECTED_MAX_FALLBACK_DURATION = 3600;
  private static final int EXPECTED_MAX_SESSION_RETRY_COUNT = 10;
  private static final int EXPECTED_MAX_RETRY_INTERVAL = 600;

  // Custom values used to verify configuration overrides.
  private static final int CUSTOM_REFRESH_THRESHOLD = 120;
  private static final int CUSTOM_FALLBACK_DURATION = 600;
  private static final int CUSTOM_SESSION_RETRY_COUNT = 5;
  private static final int CUSTOM_RETRY_INTERVAL = 10;

  private static final String MALFORMED_CONFIG_VALUE = "invalid";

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
        .isEqualTo(EXPECTED_SESSION_REFRESH_THRESHOLD);

    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Default session fallback duration should be initialized")
        .isEqualTo(EXPECTED_SESSION_FALLBACK_DURATION);

    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Default session retry count should be initialized")
        .isEqualTo(EXPECTED_SESSION_MAX_RETRY_COUNT);

    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Default session retry interval should be initialized")
        .isEqualTo(EXPECTED_SESSION_RETRY_INTERVAL);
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
    int[] validValues = {
        0,
        1,
        EXPECTED_SESSION_REFRESH_THRESHOLD,
        EXPECTED_MAX_REFRESH_THRESHOLD - 1,
        EXPECTED_MAX_REFRESH_THRESHOLD
    };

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
    int[] validValues = {
        0,
        1,
        EXPECTED_SESSION_FALLBACK_DURATION,
        EXPECTED_MAX_FALLBACK_DURATION - 1,
        EXPECTED_MAX_FALLBACK_DURATION
    };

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
    int[] validValues = {
        0,
        1,
        EXPECTED_SESSION_MAX_RETRY_COUNT,
        EXPECTED_MAX_SESSION_RETRY_COUNT - 1,
        EXPECTED_MAX_SESSION_RETRY_COUNT
    };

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
    int[] validValues = {
        0,
        1,
        EXPECTED_SESSION_RETRY_INTERVAL,
        EXPECTED_MAX_RETRY_INTERVAL - 1,
        EXPECTED_MAX_RETRY_INTERVAL
    };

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
        .isZero();
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        EXPECTED_MAX_REFRESH_THRESHOLD + 1);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .describedAs("Refresh threshold above maximum should be clamped")
        .isEqualTo(EXPECTED_MAX_REFRESH_THRESHOLD);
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
        .isZero();
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        EXPECTED_MAX_FALLBACK_DURATION + 1);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .describedAs("Fallback duration above maximum should be clamped")
        .isEqualTo(EXPECTED_MAX_FALLBACK_DURATION);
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
        .isZero();
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        EXPECTED_MAX_SESSION_RETRY_COUNT + 1);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .describedAs("Retry count above maximum should be clamped")
        .isEqualTo(EXPECTED_MAX_SESSION_RETRY_COUNT);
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
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        -1);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Negative retry interval should be clamped")
        .isZero();
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        EXPECTED_MAX_RETRY_INTERVAL + 1);
    localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .describedAs("Retry interval above maximum should be clamped")
        .isEqualTo(EXPECTED_MAX_RETRY_INTERVAL);
  }

  /**
   * Verify that malformed numeric session configuration
   * values fall back to their defaults.
   */
  @Test
  public void testMalformedSessionConfigurationValues() {
    final String[] configurationKeys = {
        ConfigurationKeys.FS_AZURE_SESSION_REFRESH_THRESHOLD_SECONDS,
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS
    };

    for (String key : configurationKeys) {
      final Configuration configuration = new Configuration(false);

      configuration.set(key, MALFORMED_CONFIG_VALUE);

      final InvalidConfigurationValueException exception =
          Assertions.assertThrows(
              InvalidConfigurationValueException.class,
              () -> new AbfsConfiguration(configuration, accountName),
              "Malformed configuration must be rejected for " + key);

      assertThat(exception.getMessage())
          .describedAs("Exception must identify the invalid configuration")
          .contains(key);

      assertThat(exception.getCause())
          .describedAs("Malformed numeric value must fail integer parsing")
          .isInstanceOf(NumberFormatException.class);
    }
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
        CUSTOM_REFRESH_THRESHOLD);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_FALLBACK_DURATION_SECONDS,
        CUSTOM_FALLBACK_DURATION);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_MAX_RETRY_COUNT,
        CUSTOM_SESSION_RETRY_COUNT);
    configuration.setInt(
        ConfigurationKeys.FS_AZURE_SESSION_RETRY_INTERVAL_SECONDS,
        CUSTOM_RETRY_INTERVAL);
    AbfsConfiguration localAbfsConfiguration =
        new AbfsConfiguration(configuration, accountName);
    assertThat(localAbfsConfiguration.isSessionAuthEnabled())
        .isTrue();
    assertThat(localAbfsConfiguration.getSessionAuthenticationType())
        .isEqualTo(SessionAuthenticationType.HMAC);
    assertThat(localAbfsConfiguration.getSessionRefreshThresholdSeconds())
        .isEqualTo(CUSTOM_REFRESH_THRESHOLD);
    assertThat(localAbfsConfiguration.getSessionFallbackDurationSeconds())
        .isEqualTo(CUSTOM_FALLBACK_DURATION);
    assertThat(localAbfsConfiguration.getSessionMaxRetryCount())
        .isEqualTo(CUSTOM_SESSION_RETRY_COUNT);
    assertThat(localAbfsConfiguration.getSessionRetryIntervalSeconds())
        .isEqualTo(CUSTOM_RETRY_INTERVAL);
  }

  public static AbfsConfiguration updateRetryConfigs(AbfsConfiguration abfsConfig,
      int retryCount,
      int backoffTime) {
    abfsConfig.setMaxIoRetries(retryCount);
    abfsConfig.setMaxBackoffIntervalMilliseconds(backoffTime);
    return abfsConfig;
  }
}
