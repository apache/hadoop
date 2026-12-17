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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;

/** Committed recovery decision, not an installed DN incarnation or live WRITE capability. */
public final class DatacenterAsyncWriterSuccessor {
  public static final int MAX_BYTES = DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH;
  private final DatacenterAsyncWriterRecovery head;
  private final Reservation target;
  private final long cut;
  private final byte[] content;
  private final List<byte[]> evidence;
  private final byte[] encoded;

  public DatacenterAsyncWriterSuccessor(DatacenterAsyncWriterRecovery head, Reservation target,
      long cut, byte[] content, List<byte[]> evidence) throws IOException {
    this(head, target, cut, content, evidence, false);
  }

  public static DatacenterAsyncWriterSuccessor replacement(DatacenterAsyncWriterRecovery head,
      Reservation target, long cut, byte[] content, List<byte[]> evidence) throws IOException {
    return new DatacenterAsyncWriterSuccessor(head, target, cut, content, evidence, true);
  }

  private DatacenterAsyncWriterSuccessor(DatacenterAsyncWriterRecovery head, Reservation target,
      long cut, byte[] content, List<byte[]> evidence, boolean replacement) throws IOException {
    if (head == null || target == null || target.getPipelineIntent() == null
        || content == null || content.length != 32 || evidence == null
        || cut < head.getAcknowledged() || cut > head.getSent()
        || (cut == 0 && !Arrays.equals(content, DatacenterAsyncPrefixRecord.emptyDigest()))) {
      throw new IOException("Invalid successor decision or acknowledged cut");
    }
    var source = head.getSource();
    var old = source.getPipelineIntent();
    var next = target.getPipelineIntent();
    if (target.getFileId() != source.getFileId()
        || !Arrays.equals(target.getContract().toBytes(), source.getContract().toBytes())
        || target.getReplication() != source.getReplication()
        || target.getMaximumLength() != source.getMaximumLength()
        || !next.getStreamId().equals(old.getStreamId())
        || next.getAttemptId().equals(old.getAttemptId())
        || target.getAuthorityEpoch() < head.getEpoch()
        || !next.getCapacity().getBlockPoolId().equals(old.getCapacity().getBlockPoolId())
        || next.getCapacity().getBlockId() != old.getCapacity().getBlockId()
        || next.getCapacity().getGenerationStamp() <= old.getCapacity().getGenerationStamp()
        || next.getChecksum().getChecksumType() != old.getChecksum().getChecksumType()
        || next.getChecksum().getBytesPerChecksum() != old.getChecksum().getBytesPerChecksum()
        || next.getMembers().size() != old.getMembers().size()
        || evidence.size() != old.getMembers().size() - (replacement ? 1 : 0)) {
      throw new IOException("Successor changes its frozen source contract or version lineage");
    }
    if (replacement) {
      requireReplacementCut(head);
      if (cut != head.getAcknowledged() || !Arrays.equals(content,
          head.getPrefix().toProto().getDurableDigest().toByteArray())) {
        throw new IOException("Replacement does not match the journaled durable digest");
      }
    }
    var copied = new ArrayList<byte[]>();
    int sourceIndex = 0;
    for (int n = 0; n < evidence.size(); n++) {
      var z = next.getMembers().get(n);
      if (replacement && !old.getMembers().get(sourceIndex).getDatanodeUuid()
          .equals(z.getDatanodeUuid())) {
        sourceIndex++;
      }
      byte[] proof = evidence.get(n);
      if (sourceIndex >= old.getMembers().size()
          || !sameStorage(old.getMembers().get(sourceIndex++), z)
          || proof == null || proof.length != 32) {
        throw new IOException("Successor changes independent original sources or evidence shape");
      }
      copied.add(proof.clone());
    }
    if (replacement) {
      var added = next.getMembers().get(evidence.size());
      if (old.getMembers().stream().anyMatch(
          member -> member.getDatanodeUuid().equals(added.getDatanodeUuid()))
          || next.getMembers().stream().anyMatch(
              member -> !source.getContract().getPrimaryDatacenter().equals(member.getDatacenter()))
          || next.getMembers().stream().map(m -> m.getRack()).distinct().count()
              < source.getContract().getLocalRackMinimum()) {
        throw new IOException("Replacement violates source independence or local placement");
      }
    }
    this.head = head;
    this.target = target;
    this.cut = cut;
    this.content = content.clone();
    this.evidence = List.copyOf(copied);
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435753);
      out.writeInt(replacement ? 2 : 1);
      write(out, head.toBytes());
      write(out, target.toBytes());
      out.writeLong(cut);
      out.write(content);
      out.writeInt(copied.size());
      for (var proof : copied) {
        out.write(proof);
      }
    }
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized writer successor decision");
    }
  }

  public static void requireReplacementCut(DatacenterAsyncWriterRecovery head)
      throws IOException {
    var prefix = head.getPrefix();
    if (head.getSource().getPipelineIntent().getMembers().size() < 2 || prefix == null
        || prefix.isAdoptionPrefix()
        || prefix.toProto().getVisibleLength() != head.getAcknowledged()
        || prefix.toProto().getDurableLength() != head.getAcknowledged()
        || !prefix.toProto().getVisibleDigest().equals(prefix.toProto().getDurableDigest())) {
      throw new IOException("Replacement requires an exact journaled durable checkpoint");
    }
  }

  private static boolean sameStorage(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member a,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member b) {
    return a.getDatanodeUuid().equals(b.getDatanodeUuid())
        && a.getStorageId().equals(b.getStorageId()) && a.getRack().equals(b.getRack())
        && a.getDatacenter().equals(b.getDatacenter());
  }

  private static void write(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] read(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > in.available()) {
      throw new IOException("Invalid successor decision field length");
    }
    byte[] value = new byte[length];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncWriterSuccessor fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized successor decision");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      int magic = in.readInt();
      int version = in.readInt();
      if (magic != 0x44435753 || (version != 1 && version != 2)) {
        throw new IOException("Unsupported successor decision format");
      }
      var head = DatacenterAsyncWriterRecovery.fromBytes(read(in));
      var target = Reservation.fromBytes(read(in));
      long cut = in.readLong();
      byte[] content = new byte[32];
      in.readFully(content);
      int count = in.readInt();
      boolean replacement = version == 2;
      if (count != head.getSource().getPipelineIntent().getMembers().size()
          - (replacement ? 1 : 0)) {
        throw new IOException("Wrong successor evidence count");
      }
      var evidence = new ArrayList<byte[]>();
      for (int n = 0; n < count; n++) {
        byte[] digest = new byte[32];
        in.readFully(digest);
        evidence.add(digest);
      }
      var value = new DatacenterAsyncWriterSuccessor(head, target, cut, content, evidence,
          replacement);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical successor decision");
      }
      return value;
    }
  }

  /** Audit binding only; these digests do not reconstitute a fresh signed inspection. */
  public static byte[] evidenceDigest(byte[] request, byte[] response) throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      write(out, request);
      write(out, response);
    }
    return DatacenterAsyncWriterInspection.hash(bytes.toByteArray());
  }
  public boolean matches(String attempt, List<byte[]> proofs) {
    if (!target.getPipelineIntent().getAttemptId().equals(attempt)
        || proofs.size() != evidence.size()) {
      return false;
    }
    for (int n = 0; n < proofs.size(); n++) {
      if (!Arrays.equals(proofs.get(n), evidence.get(n))) {
        return false;
      }
    }
    return true;
  }
  public DatacenterAsyncWriterRecovery getHead() {
    return head;
  }
  public Reservation getTarget() {
    return target;
  }
  public boolean isReplacement() {
    return evidence.size() != target.getPipelineIntent().getMembers().size();
  }
  public int inspectedMemberCount() {
    return evidence.size();
  }
  public DatacenterAsyncPipelineIntent replacementPrefixIntent() throws IOException {
    if (!isReplacement()) {
      throw new IOException("Writer decision does not replace a DataNode");
    }
    var source = head.getSource().getPipelineIntent();
    var next = target.getPipelineIntent();
    var block = head.getSource().getAllocatedBlock();
    block.setNumBytes(cut);
    return DatacenterAsyncPipelineIntent.create(source.getFileId(), block, getEpoch(),
        next.getStreamId(), next.getAttemptId(), source.getContractDigest(),
        source.getReplication(),
        List.of(next.getMembers().get(inspectedMemberCount())), source.getChecksum());
  }

  public long getCut() {
    return cut;
  }
  public byte[] getContentDigest() {
    return content.clone();
  }
  public long getEpoch() {
    return target.getAuthorityEpoch();
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
