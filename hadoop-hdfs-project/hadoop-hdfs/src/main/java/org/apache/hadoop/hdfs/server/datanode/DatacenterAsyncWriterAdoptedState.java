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
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;

/** Durable unpublished adopted pair. Not a packet grant or an ordinary writable STATE. */
public final class DatacenterAsyncWriterAdoptedState {
  public static final int MAX_BYTES = DatacenterAsyncWriterAdoptionPlan.MAX_BYTES + 128;
  private final DatacenterAsyncWriterAdoptionPlan plan;
  private final long dataLength;
  private final long metadataLength;
  private final byte[] dataHash;
  private final byte[] metadataHash;
  private final byte[] encoded;

  public DatacenterAsyncWriterAdoptedState(DatacenterAsyncWriterAdoptionPlan plan,
      long dataLength, long metadataLength, byte[] dataHash, byte[] metadataHash)
      throws IOException {
    if (plan == null || dataHash == null || dataHash.length != 32 || metadataHash == null
        || metadataHash.length != 32) {
      throw new IOException("Missing adopted pair identity");
    }
    var choice = plan.getTarget().getDecision();
    int chunk = plan.getMarker().getSource().getChecksum().getBytesPerChecksum();
    long sums = (dataLength / chunk + (dataLength % chunk == 0 ? 0 : 1)) * 4;
    if (dataLength < choice.getCut() || dataLength > choice.getHead().getSent()
        || dataLength > choice.getTarget().getMaximumLength()
        || metadataLength != BlockMetadataHeader.getHeaderSize() + sums) {
      throw new IOException("Adopted physical pair violates committed cut or checksum size");
    }
    this.plan = plan;
    this.dataLength = dataLength;
    this.metadataLength = metadataLength;
    this.dataHash = dataHash.clone();
    this.metadataHash = metadataHash.clone();
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435744);
      out.writeInt(1);
      byte[] value = plan.toBytes();
      out.writeInt(value.length);
      out.write(value);
      out.writeLong(dataLength);
      out.writeLong(metadataLength);
      out.write(dataHash);
      out.write(metadataHash);
    }
    bytes.write(DatacenterAsyncWriterInspection.hash(bytes.toByteArray()));
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized adopted pair STATE");
    }
  }
  public static DatacenterAsyncWriterAdoptedState fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized adopted STATE");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!Arrays.equals(DatacenterAsyncWriterInspection.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Adopted STATE checksum mismatch");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != 0x44435744 || in.readInt() != 1) {
        throw new IOException("Unsupported adopted STATE format");
      }
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncWriterAdoptionPlan.MAX_BYTES
          || size > in.available()) {
        throw new IOException("Invalid adopted STATE plan length");
      }
      byte[] plan = new byte[size];
      in.readFully(plan);
      long dataLength = in.readLong();
      long metadataLength = in.readLong();
      byte[] dataHash = new byte[32];
      byte[] metadataHash = new byte[32];
      in.readFully(dataHash);
      in.readFully(metadataHash);
      var value = new DatacenterAsyncWriterAdoptedState(DatacenterAsyncWriterAdoptionPlan
          .fromBytes(plan), dataLength, metadataLength, dataHash, metadataHash);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical adopted STATE");
      }
      return value;
    }
  }
  /** A new authority revision may not replace bytes, physical shape or original lineage. */
  public void requireSuccessor(DatacenterAsyncWriterAdoptedState next) throws IOException {
    plan.requireSuccessor(next.plan);
    if (dataLength != next.dataLength || metadataLength != next.metadataLength
        || !Arrays.equals(dataHash, next.dataHash)
        || !Arrays.equals(metadataHash, next.metadataHash)) {
      throw new IOException("Adopted forward revision changes physical pair identity");
    }
  }

  public DatacenterAsyncWriterAdoptionPlan getPlan() {
    return plan;
  }
  public ExtendedBlock getBlock() {
    var block = new ExtendedBlock(plan.getTarget().getTarget().getAllocatedBlock());
    block.setNumBytes(plan.getTarget().getDecision().getCut());
    return block;
  }
  /** Native producer forces DATA before this record; no remote durability is implied. */
  public long getDurablePrefix() {
    return plan.getTarget().getDecision().getCut();
  }
  public long getDataLength() {
    return dataLength;
  }
  public long getMetadataLength() {
    return metadataLength;
  }
  public byte[] getDataHash() {
    return dataHash.clone();
  }
  public byte[] getMetadataHash() {
    return metadataHash.clone();
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
