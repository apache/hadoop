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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;

/** Bounded historical delivery fact. Parsing is not live MAC/epoch/observation verification. */
public final class DatacenterAsyncPrefixDelivery {
  private final DatacenterAsyncDeliveryAttempt attempt;
  private final byte[] receipt;
  private final DatacenterAsyncProof.Claims claims;

  public DatacenterAsyncPrefixDelivery(DatacenterAsyncDeliveryAttempt attempt, byte[] receipt)
      throws IOException {
    if (attempt == null || attempt.isSealedSource() || receipt == null) {
      throw new IOException("Prefix credit requires an exact growing attempt and receipt");
    }
    this.attempt = attempt;
    this.receipt = receipt.clone();
    claims = DatacenterAsyncProof.fromBytes(receipt).getClaims();
    var intent = attempt.getTargetIntent();
    var block = intent.getCapacity();
    var actual = claims.getBlock();
    var member = intent.getMembers().get(0);
    if (claims.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT
        || !claims.getSync() || claims.getFileId() != intent.getFileId()
        || claims.getEpoch() != intent.getAuthorityEpoch()
        || !claims.getOperation().equals(intent.getStreamId())
        || !Arrays.equals(claims.getAuthorityDigest(), intent.digest())
        || !Arrays.equals(claims.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(claims.getContentDigest(), attempt.getDigest())
        || !actual.getBlockPoolId().equals(block.getBlockPoolId())
        || actual.getBlockId() != block.getBlockId()
        || actual.getGenerationStamp() != block.getGenerationStamp()
        || actual.getNumBytes() != block.getNumBytes()
        || claims.getTargets().size() != 1
        || !claims.getTargets().get(0).getDatanodeUuid().equals(member.getDatanodeUuid())
        || !claims.getTargets().get(0).getStorageId().equals(member.getStorageId())
        || claims.getTargets().get(0).getObservationNonce() == null) {
      throw new IOException("Prefix credit changes its prepared cut/target/hash/role");
    }
  }

  public DatacenterAsyncDeliveryAttempt getAttempt() {
    return attempt;
  }
  public byte[] getReceipt() {
    return receipt.clone();
  }
  public String getObservation() {
    return claims.getTargets().get(0).getObservationNonce();
  }
  public void requireSuccessor(DatacenterAsyncPrefixDelivery old) throws IOException {
    attempt.requireReplacementOf(old.attempt);
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      byte[] prepared = attempt.toBytes();
      out.writeInt(0x44504331);
      out.writeInt(prepared.length);
      out.write(prepared);
      out.writeInt(receipt.length);
      out.write(receipt);
    }
    byte[] result = buffer.toByteArray();
    if (result.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Prefix delivery fact exceeds native bound");
    }
    return result;
  }

  public static DatacenterAsyncPrefixDelivery fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0
        || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized prefix delivery fact");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44504331) {
        throw new IOException("Unsupported prefix delivery fact");
      }
      byte[] prepared = readPart(in, DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH);
      byte[] receipt = readPart(in, DatacenterAsyncProof.MAX_BYTES);
      var value = new DatacenterAsyncPrefixDelivery(
          DatacenterAsyncDeliveryAttempt.fromBytes(prepared), receipt);
      if (in.available() != 0 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical prefix delivery fact");
      }
      return value;
    }
  }

  private static byte[] readPart(DataInputStream in, int maximum) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > maximum || length > in.available()) {
      throw new IOException("Invalid prefix delivery component length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }
}
