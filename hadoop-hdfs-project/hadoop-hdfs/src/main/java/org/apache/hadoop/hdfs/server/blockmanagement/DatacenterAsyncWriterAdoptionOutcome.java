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
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState;

/** Journaled all-member observation. Neither a live DN authority nor namespace GS migration. */
public final class DatacenterAsyncWriterAdoptionOutcome {
  public static final int MAX_BYTES = DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH;
  private static final class Copy {
    private final long dataLength;
    private final long metadataLength;
    private final byte[] data;
    private final byte[] metadata;
    private final byte[] state;
    private final byte[] evidence;
    private Copy(long dataLength, long metadataLength, byte[] data, byte[] metadata,
        byte[] state, byte[] evidence) throws IOException {
      this.dataLength = dataLength;
      this.metadataLength = metadataLength;
      this.data = digest(data);
      this.metadata = digest(metadata);
      this.state = digest(state);
      this.evidence = digest(evidence);
    }
    private boolean samePhysical(Copy other) {
      return dataLength == other.dataLength && metadataLength == other.metadataLength
          && Arrays.equals(data, other.data) && Arrays.equals(metadata, other.metadata);
    }
  }
  private final DatacenterAsyncWriterTarget target;
  private final long previousRevision;
  private final List<Copy> copies;
  private final byte[] encoded;

  private DatacenterAsyncWriterAdoptionOutcome(DatacenterAsyncWriterTarget target,
      long previousRevision, List<Copy> copies) throws IOException {
    if (target == null || previousRevision < 0 || previousRevision >= target.getRevision()
        || copies == null
        || copies.size() != target.getTarget().getPipelineIntent().getMembers().size()) {
      throw new IOException("Invalid adoption outcome revision or independent member count");
    }
    var choice = target.getDecision();
    int chunk = target.getTarget().getPipelineIntent().getChecksum().getBytesPerChecksum();
    for (var copy : copies) {
      if (copy == null || copy.dataLength < choice.getCut()
          || copy.dataLength > choice.getHead().getSent()
          || copy.dataLength > choice.getTarget().getMaximumLength()
          || copy.metadataLength != BlockMetadataHeader.getHeaderSize()
              + (copy.dataLength / chunk + (copy.dataLength % chunk == 0 ? 0 : 1)) * 4) {
        throw new IOException("Adoption outcome has inconsistent physical pair bounds");
      }
    }
    this.target = target;
    this.previousRevision = previousRevision;
    this.copies = List.copyOf(copies);
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x4443574f);
      out.writeInt(1);
      byte[] value = target.toBytes();
      out.writeInt(value.length);
      out.write(value);
      out.writeLong(previousRevision);
      out.writeInt(copies.size());
      for (var copy : copies) {
        out.writeLong(copy.dataLength);
        out.writeLong(copy.metadataLength);
        out.write(copy.data);
        out.write(copy.metadata);
        out.write(copy.state);
        out.write(copy.evidence);
      }
    }
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized adoption outcome");
    }
  }
  private static byte[] digest(byte[] value) throws IOException {
    if (value == null || value.length != 32) {
      throw new IOException("Invalid adoption outcome fingerprint");
    }
    return value.clone();
  }
  public static DatacenterAsyncWriterAdoptionOutcome fromStates(DatacenterAsyncWriterTarget target,
      long previousRevision, List<DatacenterAsyncWriterAdoptedState> states, List<byte[]> evidence)
      throws IOException {
    if (target == null || states == null || evidence == null || states.size() != evidence.size()
        || states.size() != target.getTarget().getPipelineIntent().getMembers().size()) {
      throw new IOException("Adoption outcome requires all current independent adopted states");
    }
    var copies = new ArrayList<Copy>();
    for (int n = 0; n < states.size(); n++) {
      var state = states.get(n);
      var member = target.getTarget().getPipelineIntent().getMembers().get(n);
      if (state == null || !Arrays.equals(state.getPlan().getTarget().toBytes(), target.toBytes())
          || !member.getDatanodeUuid().equals(
              state.getPlan().getMarker().getSource().getDatanodeUuid())
          || !member.getStorageId().equals(state.getPlan().getMarker().getSource().getStorageId())
          || state.getDurablePrefix() != target.getDecision().getCut()) {
        throw new IOException("Adopted member is historical, reordered or outside current target");
      }
      copies.add(new Copy(state.getDataLength(), state.getMetadataLength(), state.getDataHash(),
          state.getMetadataHash(), DatacenterAsyncWriterInspection.hash(state.toBytes()),
          evidence.get(n)));
    }
    return new DatacenterAsyncWriterAdoptionOutcome(target, previousRevision, copies);
  }
  /** Static membership/history check only. Native caller must additionally inspect physical IO. */
  public void requireMemberState(DatacenterAsyncWriterAdoptedState state) throws IOException {
    if (state == null || !Arrays.equals(state.getPlan().getTarget().toBytes(), target.toBytes())) {
      throw new IOException("Publication changes the accepted full target revision");
    }
    var own = state.getPlan().getMarker().getSource();
    var members = target.getTarget().getPipelineIntent().getMembers();
    for (int n = 0; n < members.size(); n++) {
      var member = members.get(n);
      if (member.getDatanodeUuid().equals(own.getDatanodeUuid())
          && member.getStorageId().equals(own.getStorageId())) {
        if (!Arrays.equals(copies.get(n).state,
            DatacenterAsyncWriterInspection.hash(state.toBytes()))) {
          throw new IOException("Publication member differs from accepted physical STATE");
        }
        return;
      }
    }
    throw new IOException("Publication is outside accepted original members");
  }

  public boolean sameStates(List<DatacenterAsyncWriterAdoptedState> states) throws IOException {
    if (states == null || states.size() != copies.size()) {
      return false;
    }
    for (int n = 0; n < copies.size(); n++) {
      if (!Arrays.equals(copies.get(n).state,
          DatacenterAsyncWriterInspection.hash(states.get(n).toBytes()))) {
        return false;
      }
    }
    return true;
  }
  public boolean sameEvidence(List<byte[]> frames) {
    if (frames == null || frames.size() != copies.size()) {
      return false;
    }
    for (int n = 0; n < copies.size(); n++) {
      if (!Arrays.equals(copies.get(n).evidence, frames.get(n))) {
        return false;
      }
    }
    return true;
  }
  public void requireSuccessor(DatacenterAsyncWriterAdoptionOutcome next) throws IOException {
    if (next.previousRevision != target.getRevision()) {
      throw new IOException("Adoption outcome does not follow the current revision");
    }
    requireForwardPhysicalLineage(next);
  }

  /** Check a later outcome against an immutable migration, including after checkpoint. */
  public void requireForwardPhysicalLineage(DatacenterAsyncWriterAdoptionOutcome next)
      throws IOException {
    if (next.target.getRevision() <= target.getRevision() || next.getEpoch() < getEpoch()
        || next.previousRevision < target.getRevision()
        || !Arrays.equals(target.getDecision().toBytes(), next.target.getDecision().toBytes())
        || !target.sameMarkers(next.target) || copies.size() != next.copies.size()) {
      throw new IOException("Adoption outcome regresses target or changes chosen lineage");
    }
    for (int n = 0; n < copies.size(); n++) {
      if (!copies.get(n).samePhysical(next.copies.get(n))) {
        throw new IOException("Adoption outcome changed a previously accepted physical pair");
      }
    }
  }
  public static DatacenterAsyncWriterAdoptionOutcome fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized adoption outcome");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x4443574f || in.readInt() != 1) {
        throw new IOException("Unsupported adoption outcome format");
      }
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncWriterTarget.MAX_BYTES || size > in.available()) {
        throw new IOException("Invalid outcome target length");
      }
      byte[] value = new byte[size];
      in.readFully(value);
      var target = DatacenterAsyncWriterTarget.fromBytes(value);
      long previous = in.readLong();
      int count = in.readInt();
      if (count != target.getTarget().getPipelineIntent().getMembers().size()) {
        throw new IOException("Outcome copy count differs from current target");
      }
      var copies = new ArrayList<Copy>();
      for (int n = 0; n < count; n++) {
        long dataLength = in.readLong();
        long metadataLength = in.readLong();
        var hashes = new byte[4][32];
        for (byte[] hash : hashes) {
          in.readFully(hash);
        }
        copies.add(new Copy(dataLength, metadataLength,
            hashes[0], hashes[1], hashes[2], hashes[3]));
      }
      var result = new DatacenterAsyncWriterAdoptionOutcome(target, previous, copies);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Noncanonical adoption outcome");
      }
      return result;
    }
  }
  public DatacenterAsyncWriterTarget getTarget() {
    return target;
  }
  public long getPreviousRevision() {
    return previousRevision;
  }
  public long getEpoch() {
    return target.getEpoch();
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
