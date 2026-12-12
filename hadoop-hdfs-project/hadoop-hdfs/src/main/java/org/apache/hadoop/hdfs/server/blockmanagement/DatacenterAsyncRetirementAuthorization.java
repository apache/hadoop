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

/**
 * Persisted, admitted physical evidence.
 * Historical proofs are NOT live DN deletion credentials.
 */
public final class DatacenterAsyncRetirementAuthorization {
  private static final int MAGIC = 0x44415241;
  private final DatacenterAsyncRetirementReservation reservation;
  private final long revision;
  private final byte[] predecessor;
  private final List<DatacenterAsyncRetirementInspection> inspections;
  private final List<byte[]> receipts;
  private final long epoch;

  public DatacenterAsyncRetirementAuthorization(DatacenterAsyncRetirementReservation reservation,
      long revision, byte[] predecessor, List<DatacenterAsyncRetirementInspection> inspections,
      List<byte[]> receipts) throws IOException {
    if (reservation == null || revision <= 0 || predecessor == null || predecessor.length != 32
        || inspections == null || receipts == null || inspections.size() != receipts.size()
        || inspections.size() != reservation.getMembers().size()
        || (revision == 1) != Arrays.equals(predecessor, new byte[32])) {
      throw new IOException("Invalid retirement authorization revision/evidence shape");
    }
    var members = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncPipelineIntent.Member>();
    var copy = new ArrayList<byte[]>();
    long authority = -1;
    for (int i = 0; i < inspections.size(); i++) {
      var scope = inspections.get(i);
      byte[] receipt = receipts.get(i);
      if (scope == null || receipt == null) {
        throw new IOException("Missing retirement authorization evidence");
      }
      var intent = scope.getIntent();
      var member = intent.getMembers().get(0);
      var expected = reservation.getMembers().get(i);
      var source = reservation.getSource();
      var block = source.getIdentity().getBlock();
      var actual = intent.getCapacity();
      if (authority < 0) {
        authority = intent.getAuthorityEpoch();
      }
      if (authority < reservation.getEpoch() || intent.getAuthorityEpoch() != authority
          || intent.getFileId() != source.getIdentity().getFileId()
          || !actual.getBlockPoolId().equals(block.getBlockPoolId())
          || actual.getBlockId() != block.getBlockId()
          || actual.getGenerationStamp() != block.getGenerationStamp()
          || actual.getNumBytes() != block.getNumBytes()
          || !intent.getStreamId().equals(reservation.getOperationId())
          || intent.getReplication() != source.getReplication()
          || !Arrays.equals(intent.getContractDigest(), source.getReservation().getPipelineIntent()
              .getContractDigest()) || !Arrays.equals(intent.getChecksum().getHeader(),
                  source.getReservation().getPipelineIntent().getChecksum().getHeader())
          || !Arrays.equals(scope.getContentDigest(), source.getIdentity().getChecksumDigest())
          || !member.getDatanodeUuid().equals(expected.getDatanodeUuid())
          || !member.getStorageId().equals(expected.getStorageId())) {
        throw new IOException("Retirement evidence changes its reserved source/member");
      }
      requireReceiptShape(scope, receipt);
      members.add(member);
      copy.add(receipt.clone());
    }
    // Validate the actual attested rack/site snapshot, not only the original PREPARE topology.
    new DatacenterAsyncRetirementReservation(reservation.getSource(), authority,
        reservation.getOperationId(), members);
    this.reservation = reservation;
    this.epoch = authority;
    this.revision = revision;
    this.predecessor = predecessor.clone();
    this.inspections = Collections.unmodifiableList(new ArrayList<>(inspections));
    this.receipts = Collections.unmodifiableList(copy);
  }

  static void requireReceiptShape(DatacenterAsyncRetirementInspection scope, byte[] bytes)
      throws IOException {
    var claim = DatacenterAsyncProof.fromBytes(bytes).getClaims();
    var intent = scope.getIntent();
    var block = intent.getCapacity();
    var actual = claim.getBlock();
    var member = intent.getMembers().get(0);
    if (claim.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT
        || !claim.getSync() || claim.getEpoch() != intent.getAuthorityEpoch()
        || claim.getFileId() != intent.getFileId()
        || !claim.getOperation().equals(intent.getStreamId())
        || !actual.getBlockPoolId().equals(block.getBlockPoolId())
        || actual.getBlockId() != block.getBlockId()
        || actual.getGenerationStamp() != block.getGenerationStamp()
        || actual.getNumBytes() != block.getNumBytes()
        || !MessageDigest.isEqual(claim.getAuthorityDigest(), scope.digest())
        || !MessageDigest.isEqual(claim.getContractDigest(), intent.getContractDigest())
        || claim.getTargets().size() != 1
        || !claim.getTargets().get(0).getDatanodeUuid().equals(member.getDatanodeUuid())
        || !claim.getTargets().get(0).getStorageId().equals(member.getStorageId())
        || !scope.getObservation().equals(claim.getTargets().get(0).getObservationNonce())) {
      throw new IOException("Retirement receipt has another scope/role/observation");
    }
    // No key/window validation during replay: live admission verified MAC+expiry before QJM sync.
  }

  public DatacenterAsyncRetirementReservation getReservation() {
    return reservation;
  }

  public long getEpoch() {
    return epoch;
  }

  public long getRevision() {
    return revision;
  }

  public byte[] getPredecessor() {
    return predecessor.clone();
  }

  public List<DatacenterAsyncRetirementInspection> getInspections() {
    return inspections;
  }

  public List<byte[]> getReceipts() {
    var copy = new ArrayList<byte[]>();
    for (byte[] receipt : receipts) {
      copy.add(receipt.clone());
    }
    return Collections.unmodifiableList(copy);
  }

  public byte[] getTargetFingerprint() throws IOException {
    return DatacenterAsyncProof.fromBytes(receipts.get(0)).getClaims().getContentDigest();
  }

  public byte[] digest() throws IOException {
    return DatacenterAsyncRetirementInspection.fingerprint(toBytes());
  }

  public void requireSuccessor(DatacenterAsyncRetirementAuthorization previous) throws IOException {
    if (previous == null || previous.revision == Long.MAX_VALUE
        || revision != previous.revision + 1 || epoch < previous.epoch
        || !Arrays.equals(reservation.toBytes(), previous.reservation.toBytes())
        || !MessageDigest.isEqual(predecessor, previous.digest())
        || !MessageDigest.isEqual(getTargetFingerprint(), previous.getTargetFingerprint())) {
      throw new IOException("Retirement reauthorization changes target state or revision lineage");
    }
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      writeBytes(out, reservation.toBytes());
      out.writeLong(revision);
      out.write(predecessor);
      out.writeInt(inspections.size());
      for (int i = 0; i < inspections.size(); i++) {
        writeBytes(out, inspections.get(i).toBytes());
        writeBytes(out, receipts.get(i));
      }
    }
    if (buffer.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized retirement authorization");
    }
    return buffer.toByteArray();
  }

  private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }

  private static byte[] readBytes(DataInputStream in, int maximum) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > maximum || length > in.available()) {
      throw new IOException("Invalid retirement authorization field length");
    }
    byte[] result = new byte[length];
    in.readFully(result);
    return result;
  }

  public static DatacenterAsyncRetirementAuthorization fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized retirement authorization");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unknown retirement authorization format");
      }
      var reservation = DatacenterAsyncRetirementReservation.fromBytes(
          readBytes(in, DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH));
      long revision = in.readLong();
      byte[] predecessor = new byte[32];
      in.readFully(predecessor);
      int count = in.readInt();
      if (count != reservation.getMembers().size()) {
        throw new IOException("Invalid retirement authorization evidence count");
      }
      var inspections = new ArrayList<DatacenterAsyncRetirementInspection>();
      var receipts = new ArrayList<byte[]>();
      for (int i = 0; i < count; i++) {
        inspections.add(DatacenterAsyncRetirementInspection.fromBytes(
            readBytes(in, DatacenterAsyncRetirementInspection.MAX_BYTES)));
        receipts.add(readBytes(in, DatacenterAsyncProof.MAX_BYTES));
      }
      var result = new DatacenterAsyncRetirementAuthorization(reservation, revision, predecessor,
          inspections, receipts);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement authorization");
      }
      return result;
    }
  }
}
