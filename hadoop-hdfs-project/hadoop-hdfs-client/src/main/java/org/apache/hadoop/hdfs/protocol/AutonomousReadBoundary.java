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

import java.util.Objects;
import org.apache.hadoop.classification.InterfaceAudience;

/** Synced journal prefix and quorum-checked epoch,not a read or write lease. */
@InterfaceAudience.Private
public final class AutonomousReadBoundary {
  private final String blockPoolId;
  private final String receiverId;
  private final long writerEpoch;
  private final long syncedTxId;
  private final String staticSecurityDigest;
  private final boolean nativeIntegrityVerified;

  /**
   * @param blockPoolId namespace identity
   * @param receiverId echoed receiver/request incarnation correlation,not authorization
   * @param writerEpoch epoch accepted by a majority
   * @param syncedTxId already synced prefix captured before epoch confirmation
   */
  public AutonomousReadBoundary(String blockPoolId, String receiverId,
      long writerEpoch, long syncedTxId) {
    this(blockPoolId, receiverId, writerEpoch, syncedTxId, null);
  }

  /** Optional native static-security attestation; absence confers no security bound. */
  public AutonomousReadBoundary(String blockPoolId, String receiverId,
      long writerEpoch, long syncedTxId, String staticSecurityDigest) {
    this(blockPoolId, receiverId, writerEpoch, syncedTxId, staticSecurityDigest, false);
  }

  private AutonomousReadBoundary(String blockPoolId, String receiverId,
      long writerEpoch, long syncedTxId, String staticSecurityDigest, boolean verified) {
    this.blockPoolId = Objects.requireNonNull(blockPoolId);
    this.receiverId = Objects.requireNonNull(receiverId);
    if (blockPoolId.isEmpty() || receiverId.isEmpty() || receiverId.length() > 128
        || writerEpoch <= 0 || syncedTxId < 0) {
      throw new IllegalArgumentException("Invalid autonomous boundary");
    }
    this.writerEpoch = writerEpoch;
    this.syncedTxId = syncedTxId;
    if (staticSecurityDigest != null && !staticSecurityDigest.matches("[0-9a-f]{64}")) {
      throw new IllegalArgumentException("Invalid static security digest");
    }
    this.staticSecurityDigest = staticSecurityDigest;
    this.nativeIntegrityVerified = verified;
  }

  /** @return namespace identity */
  public String getBlockPoolId() {
    return blockPoolId;
  }

  /** @return caller correlation,which must still match the receiving incarnation */
  public String getReceiverId() {
    return receiverId;
  }

  /** @return observed quorum writer epoch */
  public long getWriterEpoch() {
    return writerEpoch;
  }

  /** @return confirmed synced prefix,not necessarily the latest written TXID */
  public long getSyncedTxId() {
    return syncedTxId;
  }

  /** @return active-attested native static config digest, or null when unavailable */
  public String getStaticSecurityDigest() {
    return staticSecurityDigest;
  }

  /**
   * Server-local receipt marker, NEVER serialized. Only the owner of a native RPC
   * channel requiring integrity/privacy and prohibiting SIMPLE fallback may call this.
   * A wire digest alone is not authenticated configuration evidence.
   * @return immutable protected-channel receipt
   */
  public AutonomousReadBoundary withNativeIntegrityVerified() {
    return new AutonomousReadBoundary(blockPoolId, receiverId, writerEpoch, syncedTxId,
        staticSecurityDigest, true);
  }

  /** @return configuration digest only if the native transport owner verified its channel */
  public String getTransportVerifiedStaticSecurityDigest() {
    return nativeIntegrityVerified ? staticSecurityDigest : null;
  }
}
