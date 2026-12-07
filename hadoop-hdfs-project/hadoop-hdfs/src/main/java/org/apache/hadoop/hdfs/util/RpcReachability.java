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
package org.apache.hadoop.hdfs.util;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.ipc.RemoteException;

/** Conservative probe result, not a partition certificate or writer authority. */
@InterfaceAudience.Private
public enum RpcReachability {
  AVAILABLE, UNAVAILABLE, UNKNOWN;

  /** Never use error-message matching or remote semantic errors to infer isolation. */
  public static RpcReachability fromFailure(Throwable failure) {
    boolean transport = false;
    Throwable cursor = failure;
    for (int depth = 0; cursor != null && depth < 32; depth++) {
      if (cursor instanceof RemoteException || cursor instanceof SecurityException
          || cursor instanceof javax.security.sasl.SaslException
          || cursor instanceof org.apache.hadoop.security.AccessControlException) {
        return UNKNOWN;
      }
      if (cursor instanceof ConnectException || cursor instanceof NoRouteToHostException
          || cursor instanceof SocketTimeoutException) {
        transport = true;
      }
      Throwable next = cursor.getCause();
      if (next == cursor) {
        return UNKNOWN;
      }
      cursor = next;
    }
    return cursor == null && transport ? UNAVAILABLE : UNKNOWN;
  }
}
