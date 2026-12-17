/*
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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;

/** Historical durable absence of a retired private pair, never a DATA durability credit. */
public final class DatacenterAsyncRetirementReclaimed {
  private static final int MAGIC = 0x44415243;
  private final DatacenterAsyncRetirementFinish finish;
  private final DatacenterAsyncRetirementCommand.Request request;
  private final byte[] receipt;

  public DatacenterAsyncRetirementReclaimed(DatacenterAsyncRetirementFinish finish,
      DatacenterAsyncRetirementCommand.Request request, byte[] receipt) throws IOException {
    if (finish == null || request == null || receipt == null || receipt.length == 0
        || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Missing or oversized reclaimed evidence");
    }
    var command = request.getCommand();
    var scope = command.getTarget();
    var intent = scope.getIntent();
    var origin = finish.getRecovery().getOrigin();
    var reservation = origin.getReservation();
    var source = reservation.getSource();
    var id = source.getIdentity();
    var known = reservation.getMembers().get(0);
    var member = intent.getMembers().get(0);
    if (!Arrays.equals(command.getAuthorizationDigest(), finishDigest(finish))
        || !Arrays.equals(command.getTargetFingerprint(), origin.getTargetFingerprint())
        || !intent.getStreamId().equals(reservation.getOperationId())
        || intent.getFileId() != id.getFileId() || !intent.getCapacity().equals(id.getBlock())
        || intent.getCapacity().getNumBytes() != id.getBlock().getNumBytes()
        || !Arrays.equals(scope.getContentDigest(), id.getChecksumDigest())
        || !Arrays.equals(intent.getContractDigest(), source.getReservation().getPipelineIntent()
            .getContractDigest()) || intent.getReplication() != source.getReplication()
        || !intent.getChecksum().equals(source.getReservation().getPipelineIntent().getChecksum())
        || intent.getAuthorityEpoch() < finish.getEpoch()
        || !member.getDatanodeUuid().equals(known.getDatanodeUuid())
        || !member.getStorageId().equals(known.getStorageId())) {
      throw new IOException("Reclaimed evidence changes its immutable FINISH origin");
    }
    DatacenterAsyncRetirementFinish.requireShape(request.getGrant(),
        DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT, command);
    DatacenterAsyncRetirementFinish.requireShape(receipt,
        DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIMED_RECEIPT, command);
    var parent = DatacenterAsyncProof.fromBytes(request.getGrant());
    var child = DatacenterAsyncProof.fromBytes(receipt);
    if (parent.getKeyId() != child.getKeyId() || child.getExpiresAt() > parent.getExpiresAt()) {
      throw new IOException("Reclaimed receipt changes issuer or exceeds parent window");
    }
    this.finish = finish;
    this.request = request;
    this.receipt = receipt.clone();
  }

  public static byte[] finishDigest(DatacenterAsyncRetirementFinish finish) throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(finish.toBytes());
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException("SHA-256 unavailable", impossible);
    }
  }

  public DatacenterAsyncRetirementFinish getFinish() {
    return finish;
  }
  public DatacenterAsyncRetirementCommand.Request getRequest() {
    return request;
  }
  public byte[] getReceipt() {
    return receipt.clone();
  }
  public String getOperationId() {
    return finish.getOperationId();
  }
  public long getEpoch() {
    return request.getCommand().getTarget().getIntent().getAuthorityEpoch();
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      writeBytes(out, finish.toBytes());
      writeBytes(out, request.toBytes());
      writeBytes(out, receipt);
    }
    if (buffer.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized reclaimed record");
    }
    return buffer.toByteArray();
  }
  private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static byte[] readBytes(DataInputStream in, int limit) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > limit || length > in.available()) {
      throw new IOException("Invalid reclaimed field length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }
  public static DatacenterAsyncRetirementReclaimed fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized reclaimed record");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported reclaimed record");
      }
      var finish = DatacenterAsyncRetirementFinish.fromBytes(
          readBytes(in, DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH));
      var request = DatacenterAsyncRetirementCommand.Request.fromBytes(
          readBytes(in, DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES));
      var receipt = readBytes(in, DatacenterAsyncProof.MAX_BYTES);
      var result = new DatacenterAsyncRetirementReclaimed(finish, request, receipt);
      if (in.read() != -1 || !Arrays.equals(result.toBytes(), bytes)) {
        throw new IOException("Trailing or noncanonical reclaimed record");
      }
      return result;
    }
  }
}
