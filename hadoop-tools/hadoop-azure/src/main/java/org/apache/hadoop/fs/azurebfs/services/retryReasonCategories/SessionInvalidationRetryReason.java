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

package org.apache.hadoop.fs.azurebfs.services.retryReasonCategories;

import static org.apache.hadoop.fs.azurebfs.services.AbfsErrors.ERR_SESSION_INVALIDATION;
import static org.apache.hadoop.fs.azurebfs.services.RetryReasonConstants.SESSION_INVALIDATION_ABBREVIATION;

/**
 * Retry reason category for session invalidation scenarios.
 */
public class SessionInvalidationRetryReason extends RetryReasonCategory {

  @Override
  String getAbbreviation(final Integer statusCode, final String serverErrorMessage) {
    return SESSION_INVALIDATION_ABBREVIATION;
  }

  @Override
  Boolean canCapture(final Exception ex, final Integer statusCode, final String serverErrorMessage) {
    return checkExceptionMessage(ex, ERR_SESSION_INVALIDATION);
  }
}