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

/** Journaled pipeline target revision. Not native adoption, readiness or packet WRITE. */
public final class DatacenterAsyncWriterTarget {
  public static final int MAX_BYTES = DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH;
  private final DatacenterAsyncWriterSuccessor decision;
  private final Reservation target;
  private final long revision;
  private final List<byte[]> markers;
  private final List<byte[]> evidence;
  private final byte[] encoded;

  public DatacenterAsyncWriterTarget(DatacenterAsyncWriterSuccessor decision, Reservation target,
      long revision, List<byte[]> markers, List<byte[]> evidence) throws IOException {
    if (decision == null || target == null || target.getPipelineIntent() == null || revision <= 0
        || markers == null || evidence == null) {
      throw new IOException("Missing writer target revision or source evidence");
    }
    var original = decision.getTarget();
    var a = original.getPipelineIntent();
    var z = target.getPipelineIntent();
    if (target.getFileId() != original.getFileId()
        || !Arrays.equals(target.getContract().toBytes(), original.getContract().toBytes())
        || !target.getAllocatedBlock().equals(original.getAllocatedBlock())
        || z.getCapacity().getGenerationStamp() != a.getCapacity().getGenerationStamp()
        || target.getMaximumLength() != original.getMaximumLength()
        || target.getReplication() != original.getReplication()
        || !z.getStreamId().equals(a.getStreamId()) || !z.getAttemptId().equals(a.getAttemptId())
        || target.getAuthorityEpoch() < decision.getEpoch()
        || z.getChecksum().getChecksumType() != a.getChecksum().getChecksumType()
        || z.getChecksum().getBytesPerChecksum() != a.getChecksum().getBytesPerChecksum()
        || z.getMembers().size() != a.getMembers().size()
        || markers.size() != a.getMembers().size() || evidence.size() != markers.size()) {
      throw new IOException("Writer target changes the committed successor choice");
    }
    for (int n = 0; n < a.getMembers().size(); n++) {
      var old = a.getMembers().get(n);
      var current = z.getMembers().get(n);
      if (!old.getDatanodeUuid().equals(current.getDatanodeUuid())
          || !old.getStorageId().equals(current.getStorageId())
          || !old.getRack().equals(current.getRack())
          || !old.getDatacenter().equals(current.getDatacenter())) {
        throw new IOException("Writer target changes original storage or placement minima");
      }
    }
    this.decision = decision;
    this.target = target;
    this.revision = revision;
    this.markers = copy(markers);
    this.evidence = copy(evidence);
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435741);
      out.writeInt(1);
      write(out, decision.toBytes());
      write(out, target.toBytes());
      out.writeLong(revision);
      out.writeInt(markers.size());
      for (int n = 0; n < markers.size(); n++) {
        out.write(this.markers.get(n));
        out.write(this.evidence.get(n));
      }
    }
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized writer target revision");
    }
  }
  private static List<byte[]> copy(List<byte[]> source) throws IOException {
    var result = new ArrayList<byte[]>();
    for (byte[] value : source) {
      if (value == null || value.length != 32) {
        throw new IOException("Invalid writer target fingerprint");
      }
      result.add(value.clone());
    }
    return List.copyOf(result);
  }
  private static boolean equal(List<byte[]> a, List<byte[]> z) {
    if (a.size() != z.size()) {
      return false;
    }
    for (int n = 0; n < a.size(); n++) {
      if (!Arrays.equals(a.get(n), z.get(n))) {
        return false;
      }
    }
    return true;
  }
  public boolean matchesEvidence(List<byte[]> proofs) {
    return proofs != null && equal(evidence, proofs);
  }
  public boolean sameMarkers(DatacenterAsyncWriterTarget other) {
    return other != null && equal(markers, other.markers);
  }
  private static void write(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] read(DataInputStream in) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > in.available()) {
      throw new IOException("Invalid writer target field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncWriterTarget fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer target revision");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435741 || in.readInt() != 1) {
        throw new IOException("Unsupported writer target format");
      }
      var decision = DatacenterAsyncWriterSuccessor.fromBytes(read(in));
      var target = Reservation.fromBytes(read(in));
      long revision = in.readLong();
      int count = in.readInt();
      if (count != target.getPipelineIntent().getMembers().size()) {
        throw new IOException("Writer target evidence count differs from pipeline");
      }
      var markers = new ArrayList<byte[]>();
      var evidence = new ArrayList<byte[]>();
      for (int n = 0; n < count; n++) {
        byte[] marker = new byte[32];
        byte[] proof = new byte[32];
        in.readFully(marker);
        in.readFully(proof);
        markers.add(marker);
        evidence.add(proof);
      }
      var value = new DatacenterAsyncWriterTarget(decision, target, revision, markers, evidence);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer target revision");
      }
      return value;
    }
  }
  public DatacenterAsyncWriterSuccessor getDecision() {
    return decision;
  }
  public Reservation getTarget() {
    return target;
  }
  public long getRevision() {
    return revision;
  }
  public long getEpoch() {
    return target.getAuthorityEpoch();
  }
  public byte[] markerFor(String datanode) throws IOException {
    var members = target.getPipelineIntent().getMembers();
    for (int n = 0; n < members.size(); n++) {
      if (members.get(n).getDatanodeUuid().equals(datanode)) {
        return markers.get(n).clone();
      }
    }
    throw new IOException("No original PREPARED marker for writer target");
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
