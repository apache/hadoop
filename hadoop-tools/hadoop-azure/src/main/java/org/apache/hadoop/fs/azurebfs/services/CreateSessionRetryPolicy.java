package org.apache.hadoop.fs.azurebfs.services;

import java.net.HttpURLConnection;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;

import static org.apache.hadoop.fs.azurebfs.constants.AbfsHttpConstants.HTTP_CONTINUE;
import static org.apache.hadoop.fs.azurebfs.constants.AbfsHttpConstants.HTTP_TOO_MANY_REQUESTS;

/**
 * Fixed-interval retry policy for Create Session operations.
 */
public class CreateSessionRetryPolicy extends AbfsRetryPolicy {

  private static final String RETRY_POLICY_ABBREVIATION = "CSR";

  private final long retryInterval;

  /**
   * Creates a retry policy using the session retry configuration.
   *
   * @param configuration ABFS configuration.
   */
  public CreateSessionRetryPolicy(
      final AbfsConfiguration configuration) {
    super(Math.max(0, configuration.getSessionMaxRetryCount()),
        RETRY_POLICY_ABBREVIATION);

    this.retryInterval = TimeUnit.SECONDS.toMillis(
        configuration.getSessionRetryIntervalSeconds());
  }

  /**
   * Retries recoverable Create Session failures within the
   * configured retry budget.
   *
   * @param retryCount current retry count.
   * @param statusCode HTTP response status code.
   * @return true if the request should be retried.
   */
  @Override
  public boolean shouldRetry(
      final int retryCount,
      final int statusCode) {
    return retryCount < getMaxRetryCount()
        && (statusCode < HTTP_CONTINUE
        || statusCode == HttpURLConnection.HTTP_CLIENT_TIMEOUT
        || statusCode == HTTP_TOO_MANY_REQUESTS
        || (statusCode >= HttpURLConnection.HTTP_INTERNAL_ERROR
        && statusCode < 600));
  }

  /**
   * Returns the configured fixed retry interval.
   *
   * @param retryCount current retry count.
   * @return retry interval in milliseconds.
   */
  @Override
  public long getRetryInterval(final int retryCount) {
    return retryInterval;
  }
}