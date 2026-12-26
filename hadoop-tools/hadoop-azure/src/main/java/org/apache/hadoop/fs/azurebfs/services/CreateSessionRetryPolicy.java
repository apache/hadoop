/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
  private static final int HTTP_SERVER_ERROR_UPPER_BOUND = 600;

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
        && statusCode < HTTP_SERVER_ERROR_UPPER_BOUND));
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