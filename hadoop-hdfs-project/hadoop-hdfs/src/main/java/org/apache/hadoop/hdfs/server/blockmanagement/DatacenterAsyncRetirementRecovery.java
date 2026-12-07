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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus;

/** Persisted recovery decision: target observation23 and survivor durability19 stay distinct. */
public final class DatacenterAsyncRetirementRecovery {
  private static final int MAGIC = 0x44415252;
  private final DatacenterAsyncRetirementAuthorization origin;
  private final long revision;
  private final byte[] predecessor;
  private final DatacenterAsyncRetirementStatus.Response target;
  private final List<DatacenterAsyncRetirementInspection> survivors;
  private final List<byte[]> receipts;

  public DatacenterAsyncRetirementRecovery(DatacenterAsyncRetirementAuthorization origin,
      long revision, byte[] predecessor, DatacenterAsyncRetirementStatus.Response target,
      List<DatacenterAsyncRetirementInspection> survivors, List<byte[]> receipts)
      throws IOException {
    if (origin == null || revision <= 0 || predecessor == null || predecessor.length != 32
        || target == null || survivors == null || receipts == null
        || survivors.size() != receipts.size()
        || survivors.size() != origin.getReservation().getMembers().size() - 1
        || (revision == 1 && !MessageDigest.isEqual(predecessor, origin.digest()))
        || (revision > 1 && Arrays.equals(predecessor, new byte[32]))) {
      throw new IOException("Invalid recovery revision/source/evidence shape");
    }
    this.origin = origin;
    this.revision = revision;
    this.predecessor = predecessor.clone();
    this.target = target;
    var command = target.getStatus().getCommand();
    if (target.getStatus().getPhase() == DatacenterAsyncRetirementStatus.Phase.PUBLISHED
        || !MessageDigest.isEqual(command.getAuthorizationDigest(), origin.digest())
        || command.getRevision() != origin.getRevision()
        || !MessageDigest.isEqual(command.getTargetFingerprint(), origin.getTargetFingerprint())
        || getEpoch() < origin.getEpoch()) {
      throw new IOException("Recovery changes base decision or lacks a retirement marker");
    }
    requireScope(command.getTarget(), 0);
    requireStatusShape();
    var members = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncPipelineIntent.Member>();
    members.add(command.getTarget().getIntent().getMembers().get(0));
    var copied = new ArrayList<byte[]>();
    for (int i = 0; i < survivors.size(); i++) {
      var scope = survivors.get(i);
      byte[] receipt = receipts.get(i);
      if (scope == null || receipt == null) {
        throw new IOException("Missing recovery survivor evidence");
      }
      requireScope(scope, i + 1);
      DatacenterAsyncRetirementAuthorization.requireReceiptShape(scope, receipt);
      members.add(scope.getIntent().getMembers().get(0));
      copied.add(receipt.clone());
    }
    new DatacenterAsyncRetirementReservation(origin.getReservation().getSource(), getEpoch(),
        origin.getReservation().getOperationId(), members);
    this.survivors = Collections.unmodifiableList(new ArrayList<>(survivors));
    this.receipts = Collections.unmodifiableList(copied);
  }

  private void requireScope(DatacenterAsyncRetirementInspection scope, int index)
      throws IOException {
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var reservation = origin.getReservation();
    var expected = reservation.getMembers().get(index);
    var source = reservation.getSource();
    var old = source.getReservation().getPipelineIntent();
    var actual = intent.getCapacity();
    var block = source.getIdentity().getBlock();
    if (intent.getAuthorityEpoch() != getEpoch()
        || intent.getFileId() != source.getIdentity().getFileId()
        || !actual.getBlockPoolId().equals(block.getBlockPoolId())
        || actual.getBlockId() != block.getBlockId()
        || actual.getGenerationStamp() != block.getGenerationStamp()
        || actual.getNumBytes() != block.getNumBytes()
        || !intent.getStreamId().equals(reservation.getOperationId())
        || intent.getReplication() != source.getReplication()
        || !Arrays.equals(intent.getContractDigest(), old.getContractDigest())
        || !Arrays.equals(intent.getChecksum().getHeader(), old.getChecksum().getHeader())
        || !Arrays.equals(scope.getContentDigest(), source.getIdentity().getChecksumDigest())
        || !member.getDatanodeUuid().equals(expected.getDatanodeUuid())
        || !member.getStorageId().equals(expected.getStorageId())) {
      throw new IOException("Recovery changes exact frozen source/member or common epoch");
    }
  }

  /** Replay checks shape only: expired proofs remain historical evidence, never live grants. */
  private void requireStatusShape() throws IOException {
    var status = target.getStatus();
    var command = status.getCommand();
    var scope = command.getTarget();
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var claim = DatacenterAsyncProof.fromBytes(target.getReceipt()).getClaims();
    var block = intent.getCapacity();
    var actual = claim.getBlock();
    if (claim.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT
        || claim.getSync() || claim.getFileId() != intent.getFileId()
        || claim.getEpoch() != getEpoch() || !claim.getOperation().equals(intent.getStreamId())
        || !actual.getBlockPoolId().equals(block.getBlockPoolId())
        || actual.getBlockId() != block.getBlockId()
        || actual.getGenerationStamp() != block.getGenerationStamp()
        || actual.getNumBytes() != block.getNumBytes()
        || !Arrays.equals(claim.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(claim.getAuthorityDigest(), command.digest())
        || !Arrays.equals(claim.getContentDigest(), status.digest())
        || claim.getTargets().size() != 1
        || !claim.getTargets().get(0).getDatanodeUuid().equals(member.getDatanodeUuid())
        || !claim.getTargets().get(0).getStorageId().equals(member.getStorageId())
        || !scope.getObservation().equals(claim.getTargets().get(0).getObservationNonce())) {
      throw new IOException("Recovery status receipt has another scope/result/role");
    }
  }

  public DatacenterAsyncRetirementAuthorization getOrigin() {
    return origin;
  }
  public long getRevision() {
    return revision;
  }
  public byte[] getPredecessor() {
    return predecessor.clone();
  }
  public DatacenterAsyncRetirementStatus.Response getTarget() {
    return target;
  }
  public List<DatacenterAsyncRetirementInspection> getSurvivors() {
    return survivors;
  }
  public List<byte[]> getReceipts() {
    var copy = new ArrayList<byte[]>();
    for (byte[] receipt : receipts) {
      copy.add(receipt.clone());
    }
    return Collections.unmodifiableList(copy);
  }
  public long getEpoch() {
    return target.getStatus().getCommand().getTarget().getIntent().getAuthorityEpoch();
  }
  public byte[] digest() throws IOException {
    return DatacenterAsyncRetirementInspection.fingerprint(toBytes());
  }

  public void requireSuccessor(DatacenterAsyncRetirementRecovery previous) throws IOException {
    if (previous == null || previous.revision == Long.MAX_VALUE || revision != previous.revision + 1
        || getEpoch() < previous.getEpoch() || !Arrays.equals(predecessor, previous.digest())
        || !Arrays.equals(origin.toBytes(), previous.origin.toBytes())
        || !Arrays.equals(target.getStatus().getFirstAuthorizationDigest(),
            previous.target.getStatus().getFirstAuthorizationDigest())) {
      throw new IOException("Recovery revision/epoch/marker lineage changed");
    }
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      writeBytes(out, origin.toBytes());
      out.writeLong(revision);
      out.write(predecessor);
      writeBytes(out, target.toBytes());
      out.writeInt(survivors.size());
      for (int i = 0; i < survivors.size(); i++) {
        writeBytes(out, survivors.get(i).toBytes());
        writeBytes(out, receipts.get(i));
      }
    }
    if (buffer.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized retirement recovery");
    }
    return buffer.toByteArray();
  }

  private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] readBytes(DataInputStream in, int limit) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > limit || size > in.available()) {
      throw new IOException("Invalid recovery field size");
    }
    byte[] bytes = new byte[size];
    in.readFully(bytes);
    return bytes;
  }

  public static DatacenterAsyncRetirementRecovery fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing/oversized retirement recovery");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement recovery");
      }
      var origin = DatacenterAsyncRetirementAuthorization.fromBytes(
          readBytes(in, DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH));
      long revision = in.readLong();
      byte[] predecessor = new byte[32];
      in.readFully(predecessor);
      var target = DatacenterAsyncRetirementStatus.Response.fromBytes(
          readBytes(in, DatacenterAsyncRetirementStatus.MAX_RESPONSE_BYTES));
      int count = in.readInt();
      if (count != origin.getReservation().getMembers().size() - 1) {
        throw new IOException("Invalid recovery survivor count");
      }
      var survivors = new ArrayList<DatacenterAsyncRetirementInspection>();
      var receipts = new ArrayList<byte[]>();
      for (int i = 0; i < count; i++) {
        survivors.add(DatacenterAsyncRetirementInspection.fromBytes(
            readBytes(in, DatacenterAsyncRetirementInspection.MAX_BYTES)));
        receipts.add(readBytes(in, DatacenterAsyncProof.MAX_BYTES));
      }
      var result = new DatacenterAsyncRetirementRecovery(origin, revision, predecessor, target,
          survivors, receipts);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement recovery");
      }
      return result;
    }
  }
}
