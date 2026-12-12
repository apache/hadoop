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
import java.util.Arrays;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;

/** Committed quarantine completion and permanent target exclusion. Not unlink/reintroduction. */
public final class DatacenterAsyncRetirementFinish {
  private static final int MAGIC = 0x44415246;
  private final DatacenterAsyncRetirementRecovery recovery;
  private final DatacenterAsyncRetirementCommand.Request request;
  private final byte[] receipt;

  public DatacenterAsyncRetirementFinish(DatacenterAsyncRetirementRecovery recovery,
      DatacenterAsyncRetirementCommand.Request request, byte[] receipt) throws IOException {
    if (recovery == null || request == null || receipt == null
        || receipt.length == 0 || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Invalid retirement finish evidence");
    }
    var command = request.getCommand();
    if (!Arrays.equals(command.getAuthorizationDigest(), recovery.digest())
        || command.getRevision() != recovery.getRevision()
        || !Arrays.equals(command.getTargetFingerprint(),
            recovery.getOrigin().getTargetFingerprint())
        || !Arrays.equals(command.getTarget().toBytes(),
            recovery.getTarget().getStatus().getCommand().getTarget().toBytes())) {
      throw new IOException("Finish command changes its persisted recovery head");
    }
    requireShape(request.getGrant(), DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT,
        command);
    requireShape(receipt, DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT, command);
    var parent = DatacenterAsyncProof.fromBytes(request.getGrant());
    var child = DatacenterAsyncProof.fromBytes(receipt);
    if (parent.getKeyId() != child.getKeyId() || child.getExpiresAt() > parent.getExpiresAt()) {
      throw new IOException("Finish receipt exceeds or changes its grant issuer");
    }
    this.recovery = recovery;
    this.request = request;
    this.receipt = receipt.clone();
  }

  /** Shape only on replay; live admission validates MAC/window and current recovery/minima. */
  static void requireShape(byte[] encoded, DatacenterAsyncProof.Purpose purpose,
      DatacenterAsyncRetirementCommand command) throws IOException {
    var c = DatacenterAsyncProof.fromBytes(encoded).getClaims();
    var scope = command.getTarget();
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var block = intent.getCapacity();
    var actual = c.getBlock();
    if (c.getPurpose() != purpose || !c.getSync() || c.getFileId() != intent.getFileId()
        || c.getEpoch() != intent.getAuthorityEpoch()
        || !c.getOperation().equals(intent.getStreamId())
        || !actual.getBlockPoolId().equals(block.getBlockPoolId())
        || actual.getBlockId() != block.getBlockId()
        || actual.getGenerationStamp() != block.getGenerationStamp()
        || actual.getNumBytes() != block.getNumBytes()
        || !Arrays.equals(c.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(c.getAuthorityDigest(), command.digest())
        || !Arrays.equals(c.getContentDigest(), command.getTargetFingerprint())
        || c.getTargets().size() != 1
        || !c.getTargets().get(0).getDatanodeUuid().equals(member.getDatanodeUuid())
        || !c.getTargets().get(0).getStorageId().equals(member.getStorageId())
        || (purpose.isReceipt()
            && !scope.getObservation().equals(c.getTargets().get(0).getObservationNonce()))) {
      throw new IOException("Retirement proof has a different command scope");
    }
  }

  public DatacenterAsyncRetirementRecovery getRecovery() {
    return recovery;
  }
  public DatacenterAsyncRetirementCommand.Request getRequest() {
    return request;
  }
  public byte[] getReceipt() {
    return receipt.clone();
  }
  public String getOperationId() {
    return recovery.getOrigin().getReservation().getOperationId();
  }
  public long getEpoch() {
    return recovery.getEpoch();
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      writeBytes(out, recovery.toBytes());
      writeBytes(out, request.toBytes());
      writeBytes(out, receipt);
    }
    if (buffer.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized retirement finish");
    }
    return buffer.toByteArray();
  }
  private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] readBytes(DataInputStream in, int limit) throws IOException {
    int count = in.readInt();
    if (count <= 0 || count > limit || count > in.available()) {
      throw new IOException("Invalid finish field length");
    }
    byte[] value = new byte[count];
    in.readFully(value);
    return value;
  }

  public static DatacenterAsyncRetirementFinish fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing/oversized retirement finish");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement finish");
      }
      var recovery = DatacenterAsyncRetirementRecovery.fromBytes(
          readBytes(in, DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH));
      var request = DatacenterAsyncRetirementCommand.Request.fromBytes(
          readBytes(in, DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES));
      var receipt = readBytes(in, DatacenterAsyncProof.MAX_BYTES);
      var result = new DatacenterAsyncRetirementFinish(recovery, request, receipt);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement finish");
      }
      return result;
    }
  }
}
