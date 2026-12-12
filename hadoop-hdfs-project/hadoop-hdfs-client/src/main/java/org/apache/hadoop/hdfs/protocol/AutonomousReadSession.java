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
package org.apache.hadoop.hdfs.protocol;

import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;

/**
 * Ephemeral, full-principal-owned degraded session scope. This is not a block
 * token or a transferable authorization lease. Remaining time never renews the
 * underlying proof, groups, ticket or server deadline.
 */
@InterfaceAudience.Private
public final class AutonomousReadSession {
  private final String blockPoolId;
  private final String serverBootId;
  private final String handle;
  private final long confirmedTxId;
  private final long writerEpoch;
  private final long remainingMs;

  public AutonomousReadSession(String blockPoolId, String serverBootId, String handle,
      long confirmedTxId, long writerEpoch, long remainingMs) {
    if (blockPoolId == null || blockPoolId.isEmpty() || blockPoolId.length() > 256
        || !canonicalUuid(serverBootId) || !canonicalUuid(handle)
        || confirmedTxId < 0 || writerEpoch <= 0 || remainingMs <= 0) {
      throw new IllegalArgumentException("Invalid autonomous session scope");
    }
    this.blockPoolId = blockPoolId;
    this.serverBootId = serverBootId;
    this.handle = handle;
    this.confirmedTxId = confirmedTxId;
    this.writerEpoch = writerEpoch;
    this.remainingMs = remainingMs;
  }

  private static boolean canonicalUuid(String value) {
    try {
      return value != null && value.length() == 36
          && UUID.fromString(value).toString().equals(value);
    } catch (IllegalArgumentException invalid) {
      return false;
    }
  }

  public String getBlockPoolId() {
    return blockPoolId;
  }

  public String getServerBootId() {
    return serverBootId;
  }

  public String getHandle() {
    return handle;
  }

  public long getConfirmedTxId() {
    return confirmedTxId;
  }

  public long getWriterEpoch() {
    return writerEpoch;
  }

  public long getRemainingMs() {
    return remainingMs;
  }

  public boolean isDegraded() {
    return true;
  }
}
