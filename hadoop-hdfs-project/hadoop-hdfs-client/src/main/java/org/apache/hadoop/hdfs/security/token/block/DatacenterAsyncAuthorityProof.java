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

package org.apache.hadoop.hdfs.security.token.block;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.io.WritableUtils;

/** Pool/DN incarnation authority witness, not a file grant or a continuing write lease. */
@InterfaceAudience.Private
public final class DatacenterAsyncAuthorityProof {
  public static final long MAX_LIFETIME_MS = 30000;
  public static final int MAX_BYTES = 2048;
  private static final int FENCE_KEY = -86;
  private static final int MAGIC = 0x44434146;
  private final String pool;
  private final String datanode;
  private final String challenge;
  private final long epoch;
  private final long txid;
  private final int keyId;
  private final long issuedAt;
  private final long expiresAt;
  private final byte[] signature;

  @SuppressWarnings("checkstyle:ParameterNumber")
  DatacenterAsyncAuthorityProof(String pool, String datanode, String challenge, long epoch,
      long txid, int keyId, long issuedAt, long expiresAt, byte[] signature) throws IOException {
    DatacenterAsyncProof.requireText(pool);
    DatacenterAsyncProof.requireText(datanode);
    if (challenge == null || epoch <= 0 || txid < 0 || issuedAt < 0 || expiresAt <= issuedAt
        || expiresAt - issuedAt > MAX_LIFETIME_MS
        || (signature != null && signature.length != 32)) {
      throw new IOException("Invalid async authority witness shape/deadline");
    }
    try {
      if (!UUID.fromString(challenge).toString().equals(challenge)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid async DN incarnation challenge", invalid);
    }
    this.pool = pool;
    this.datanode = datanode;
    this.challenge = challenge;
    this.epoch = epoch;
    this.txid = txid;
    this.keyId = keyId;
    this.issuedAt = issuedAt;
    this.expiresAt = expiresAt;
    this.signature = signature == null ? null : signature.clone();
  }

  public String getBlockPoolId() {
    return pool;
  }
  public String getDatanodeUuid() {
    return datanode;
  }
  public String getChallenge() {
    return challenge;
  }
  public long getEpoch() {
    return epoch;
  }
  public long getSyncedTxId() {
    return txid;
  }
  public int getKeyId() {
    return keyId;
  }
  public long getIssuedAt() {
    return issuedAt;
  }
  public long getExpiresAt() {
    return expiresAt;
  }
  byte[] signature() {
    return signature == null ? null : signature.clone();
  }

  byte[] signingBytes() throws IOException {
    ByteArrayOutputStream payload = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(payload)) {
      out.writeInt(MAGIC);
      out.writeByte(1);
      DatacenterAsyncProof.text(out, datanode);
      DatacenterAsyncProof.text(out, challenge);
      out.writeLong(epoch);
      out.writeLong(txid);
      out.writeInt(keyId);
      out.writeLong(issuedAt);
      out.writeLong(expiresAt);
    }
    ByteArrayOutputStream framed = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(framed)) {
      WritableUtils.writeVLong(out, 0);
      WritableUtils.writeVInt(out, FENCE_KEY);
      out.writeInt(-1);
      DatacenterAsyncProof.text(out, pool);
      WritableUtils.writeVLong(out, 0); // No data block identity: authority is a distinct purpose.
      for (int i = 0; i < 3; i++) {
        WritableUtils.writeVInt(out, 0); // No ordinary modes,types,ids.
      }
      WritableUtils.writeVInt(out, payload.size() + 32);
      payload.writeTo(out);
    }
    if (framed.size() + 32 > MAX_BYTES) {
      throw new IOException("Oversized async authority witness");
    }
    return framed.toByteArray();
  }

  public byte[] toBytes() throws IOException {
    if (signature == null) {
      throw new IOException("Unsigned authority witness cannot be transported");
    }
    byte[] body = signingBytes();
    byte[] encoded = Arrays.copyOf(body, body.length + 32);
    System.arraycopy(signature, 0, encoded, body.length, 32);
    return encoded;
  }

  public static DatacenterAsyncAuthorityProof fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length < 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Invalid bounded async authority witness");
    }
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (WritableUtils.readVLong(in) != 0 || WritableUtils.readVInt(in) != FENCE_KEY
          || in.readInt() != -1) {
        throw new IOException("Missing authority transport fence");
      }
      String pool = DatacenterAsyncProof.text(in);
      if (WritableUtils.readVLong(in) != 0) {
        throw new IOException("A file block token is not a pool authority witness");
      }
      for (int i = 0; i < 3; i++) {
        if (WritableUtils.readVInt(in) != 0) {
          throw new IOException("Ordinary token scopes in authority witness");
        }
      }
      if (WritableUtils.readVInt(in) != in.available() || in.readInt() != MAGIC
          || in.readUnsignedByte() != 1) {
        throw new IOException("Invalid authority frame/version");
      }
      String datanode = DatacenterAsyncProof.text(in);
      String challenge = DatacenterAsyncProof.text(in);
      long epoch = in.readLong();
      long txid = in.readLong();
      int key = in.readInt();
      long issued = in.readLong();
      long expires = in.readLong();
      byte[] signature = new byte[32];
      in.readFully(signature);
      if (in.read() != -1) {
        throw new IOException("Trailing authority witness bytes");
      }
      DatacenterAsyncAuthorityProof result = new DatacenterAsyncAuthorityProof(pool, datanode,
          challenge, epoch, txid, key, issued, expires, signature);
      if (!Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Noncanonical authority witness");
      }
      return result;
    }
  }
}
