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
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection;

/** Durable cancellation decision, not a DN cancellation receipt or permission to release work. */
public final class DatacenterAsyncRetirementAbortIntent {
  private static final int MAGIC = 0x44414149;
  private final DatacenterAsyncRetirementAuthorization origin;
  private final long revision;
  private final byte[] predecessor;
  private final DatacenterAsyncRetirementInspection target;

  public DatacenterAsyncRetirementAbortIntent(DatacenterAsyncRetirementAuthorization origin,
      long revision, byte[] predecessor, DatacenterAsyncRetirementInspection target)
      throws IOException {
    if (origin == null || revision <= 0 || predecessor == null || predecessor.length != 32
        || target == null || (revision == 1 && !Arrays.equals(predecessor, origin.digest()))
        || (revision > 1 && Arrays.equals(predecessor, new byte[32]))) {
      throw new IOException("Invalid abort intent revision/source");
    }
    this.origin = origin;
    this.revision = revision;
    this.predecessor = predecessor.clone();
    this.target = target;
    var source = origin.getReservation().getSource();
    var old = source.getReservation().getPipelineIntent();
    var expected = origin.getReservation().getMembers().get(0);
    var intent = target.getIntent();
    var member = intent.getMembers().get(0);
    var block = intent.getCapacity();
    var frozen = source.getIdentity().getBlock();
    if (getEpoch() < origin.getEpoch() || intent.getFileId() != source.getIdentity().getFileId()
        || !block.getBlockPoolId().equals(frozen.getBlockPoolId())
        || block.getBlockId() != frozen.getBlockId()
        || block.getGenerationStamp() != frozen.getGenerationStamp()
        || block.getNumBytes() != frozen.getNumBytes()
        || !intent.getStreamId().equals(origin.getReservation().getOperationId())
        || intent.getReplication() != source.getReplication()
        || !Arrays.equals(intent.getContractDigest(), old.getContractDigest())
        || !Arrays.equals(intent.getChecksum().getHeader(), old.getChecksum().getHeader())
        || !Arrays.equals(target.getContentDigest(), source.getIdentity().getChecksumDigest())
        || !member.getDatanodeUuid().equals(expected.getDatanodeUuid())
        || !member.getStorageId().equals(expected.getStorageId())) {
      throw new IOException("Abort intent changes frozen source or target identity");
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
  public DatacenterAsyncRetirementInspection getTarget() {
    return target;
  }
  public long getEpoch() {
    return target.getIntent().getAuthorityEpoch();
  }
  public byte[] digest() throws IOException {
    return DatacenterAsyncRetirementInspection.fingerprint(toBytes());
  }
  public DatacenterAsyncRetirementCommand command() throws IOException {
    return new DatacenterAsyncRetirementCommand(target, digest(), revision,
        origin.getTargetFingerprint());
  }
  public void requireSuccessor(DatacenterAsyncRetirementAbortIntent previous) throws IOException {
    if (previous == null || previous.revision == Long.MAX_VALUE || revision != previous.revision + 1
        || getEpoch() < previous.getEpoch() || !Arrays.equals(predecessor, previous.digest())
        || !Arrays.equals(origin.toBytes(), previous.origin.toBytes())) {
      throw new IOException("Abort intent revision/epoch/base lineage changed");
    }
  }

  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      writeBytes(out, origin.toBytes());
      out.writeLong(revision);
      out.write(predecessor);
      writeBytes(out, target.toBytes());
    }
    if (bytes.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized abort intent");
    }
    return bytes.toByteArray();
  }
  private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] readBytes(DataInputStream in) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH
        || size > in.available()) {
      throw new IOException("Invalid abort intent field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncRetirementAbortIntent fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing/oversized abort intent");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported abort intent");
      }
      var origin = DatacenterAsyncRetirementAuthorization.fromBytes(readBytes(in));
      long revision = in.readLong();
      byte[] predecessor = new byte[32];
      in.readFully(predecessor);
      var target = DatacenterAsyncRetirementInspection.fromBytes(readBytes(in));
      var result = new DatacenterAsyncRetirementAbortIntent(origin, revision, predecessor, target);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical abort intent");
      }
      return result;
    }
  }
}
