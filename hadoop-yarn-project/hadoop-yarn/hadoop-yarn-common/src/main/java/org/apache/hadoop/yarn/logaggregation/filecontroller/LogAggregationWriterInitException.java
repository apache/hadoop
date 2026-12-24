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

package org.apache.hadoop.yarn.logaggregation.filecontroller;

import java.io.IOException;

import org.apache.hadoop.classification.InterfaceAudience.Private;
import org.apache.hadoop.classification.InterfaceStability.Unstable;

/**
 * Thrown by a {@link LogAggregationFileController} when it cannot open its
 * remote writer lazily, i.e. after
 * {@link LogAggregationFileController#initializeWriter} has already returned.
 * Callers should treat it like an {@code initializeWriter} failure: fail only
 * the current log aggregation cycle.
 */
@Private
@Unstable
public class LogAggregationWriterInitException extends IOException {

  private static final long serialVersionUID = 4731284597823498251L;

  public LogAggregationWriterInitException(String message) {
    super(message);
  }

  public LogAggregationWriterInitException(Throwable cause) {
    super(cause);
  }

  public LogAggregationWriterInitException(String message, Throwable cause) {
    super(message, cause);
  }

}
