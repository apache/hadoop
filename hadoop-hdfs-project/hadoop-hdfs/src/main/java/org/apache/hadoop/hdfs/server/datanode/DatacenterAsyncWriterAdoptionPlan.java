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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;

/** Durable target intent BEFORE physical adoption. Never COMMITTED, readiness or WRITE. */
public final class DatacenterAsyncWriterAdoptionPlan {
  public static final int MAX_BYTES = DatacenterAsyncWriterTarget.MAX_BYTES
      + DatacenterAsyncWriterTransition.MAX_BYTES + 64;
  private final DatacenterAsyncWriterTarget target;
  private final DatacenterAsyncWriterTransition marker;
  private final byte[] encoded;

  public DatacenterAsyncWriterAdoptionPlan(DatacenterAsyncWriterTarget target,
      DatacenterAsyncWriterTransition marker) throws IOException {
    if (target == null || marker == null
        || !Arrays.equals(target.getDecision().toBytes(), marker.getDecision().toBytes())
        || !Arrays.equals(target.markerFor(marker.getSource().getDatanodeUuid()),
            DatacenterAsyncWriterInspection.hash(marker.toBytes()))) {
      throw new IOException("Adoption plan changes original decision or PREPARED marker");
    }
    this.target = target;
    this.marker = marker;
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x4443574a);
      out.writeInt(1);
      write(out, target.toBytes());
      write(out, marker.toBytes());
    }
    bytes.write(DatacenterAsyncWriterInspection.hash(bytes.toByteArray()));
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized adoption plan");
    }
  }
  public void requireCommand(DatacenterAsyncWriterAdoptionCommand command) throws IOException {
    var scope = command.getScope();
    var head = target.getDecision().getHead();
    var own = marker.getSource();
    var intent = own.isImportedPrefix() ? target.getDecision().replacementPrefixIntent()
        : head.getSource().getPipelineIntent();
    var member = target.getTarget().getPipelineIntent().getMembers().stream().filter(m ->
        m.getDatanodeUuid().equals(own.getDatanodeUuid())
            && m.getStorageId().equals(own.getStorageId())).findFirst()
        .orElseThrow(() -> new IOException("Adoption plan changes original storage"));
    if (command.getRevision() != target.getRevision() || scope.getEpoch() != target.getEpoch()
        || !Arrays.equals(command.getTarget(), target.toBytes())
        || !Arrays.equals(command.getMarker(),
            DatacenterAsyncWriterInspection.hash(marker.toBytes()))
        || !scope.getReceiver().getDatanodeUuid().equals(own.getDatanodeUuid())
        || !scope.getReceiver().getStorageId().equals(own.getStorageId())
        || !scope.getBoot().equals(member.getBootId())
        || !Arrays.equals(scope.getIntent().toBytes(),
            intent.toBytes())
        || !scope.getOperationId().equals(head.getOperationId())
        || !Arrays.equals(scope.getHeadDigest(), head.digest())) {
      throw new IOException("Adoption command changes pinned target or original lineage");
    }
  }
  /** Historical local target may be observed under a fresh boot/epoch, never mutated by it. */
  public void requireStatusQuery(DatacenterAsyncWriterAdoptionCommand command) throws IOException {
    var query = DatacenterAsyncWriterTarget.fromBytes(command.getTarget());
    var scope = command.getScope();
    var head = target.getDecision().getHead();
    var own = marker.getSource();
    var intent = own.isImportedPrefix() ? target.getDecision().replacementPrefixIntent()
        : head.getSource().getPipelineIntent();
    if (command.getRevision() != query.getRevision() || query.getRevision() < target.getRevision()
        || query.getEpoch() < target.getEpoch() || scope.getEpoch() < query.getEpoch()
        || !Arrays.equals(query.getDecision().toBytes(), target.getDecision().toBytes())
        || !query.sameMarkers(target)
        || !Arrays.equals(command.getMarker(),
            DatacenterAsyncWriterInspection.hash(marker.toBytes()))
        || !scope.getReceiver().getDatanodeUuid().equals(own.getDatanodeUuid())
        || !scope.getReceiver().getStorageId().equals(own.getStorageId())
        || !Arrays.equals(scope.getIntent().toBytes(),
            intent.toBytes())
        || !scope.getOperationId().equals(head.getOperationId())
        || !Arrays.equals(scope.getHeadDigest(), head.digest())) {
      throw new IOException("Adopted-status query changes pinned choice, lineage or receiver");
    }
  }

  public void requireSuccessor(DatacenterAsyncWriterAdoptionPlan next) throws IOException {
    if (Arrays.equals(encoded, next.encoded)) {
      return;
    }
    if (!Arrays.equals(marker.toBytes(), next.marker.toBytes())
        || !Arrays.equals(target.getDecision().toBytes(), next.target.getDecision().toBytes())
        || !target.sameMarkers(next.target) || next.target.getRevision() <= target.getRevision()
        || next.target.getEpoch() < target.getEpoch()) {
      throw new IOException("Adoption target revision regressed or changed original lineage");
    }
  }
  private static void write(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static byte[] read(DataInputStream in, int max) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > max || size > in.available()) {
      throw new IOException("Invalid adoption plan field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncWriterAdoptionPlan fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized adoption plan");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!Arrays.equals(DatacenterAsyncWriterInspection.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Adoption plan checksum mismatch");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != 0x4443574a || in.readInt() != 1) {
        throw new IOException("Unsupported adoption plan format");
      }
      var value = new DatacenterAsyncWriterAdoptionPlan(DatacenterAsyncWriterTarget.fromBytes(
          read(in, DatacenterAsyncWriterTarget.MAX_BYTES)), DatacenterAsyncWriterTransition
              .fromBytes(read(in, DatacenterAsyncWriterTransition.MAX_BYTES)));
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical adoption plan");
      }
      return value;
    }
  }
  public DatacenterAsyncWriterTarget getTarget() {
    return target;
  }
  public DatacenterAsyncWriterTransition getMarker() {
    return marker;
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
