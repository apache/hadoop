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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.IOException;
import org.apache.hadoop.ipc.RpcCallDeadline;

/** Bounds only an authorization query. No data transfer may run in its worker. */
final class DatacenterMovementGuard {
  private DatacenterMovementGuard() {
  }

  static void requireAdmission(long timeoutMs, RpcCallDeadline.Invocation<Boolean> query)
      throws IOException {
    if (timeoutMs <= 0) {
      throw new IllegalArgumentException("Datacenter movement guard timeout must be positive");
    }
    if (RpcCallDeadline.current() != null) {
      throw new IOException("Datacenter movement guard requires its own deadline scope");
    }
    final boolean allowed;
    try {
      allowed = RpcCallDeadline.invoke(timeoutMs, query);
    } catch (IOException | RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IOException("Datacenter movement guard query failed", failure);
    }
    if (!allowed) {
      throw new IOException("DataNode movement guard denied REPLACE_BLOCK");
    }
  }
}
