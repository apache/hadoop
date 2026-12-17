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
import java.security.MessageDigest;
import java.util.Arrays;

/** Local purge journal, not live authority or proof of a committed NN FINISH. */
public final class DatacenterAsyncRetirementReclamation {
  public static final int MAX_BYTES = DatacenterAsyncRetirementTombstone.MAX_BYTES + 256;
  private static final int MAGIC = 0x44415250;
  private final DatacenterAsyncRetirementTombstone retirement;
  private final byte[] finish;
  private final long metaLength;
  private final byte[] metaHash;
  private final boolean complete;

  public DatacenterAsyncRetirementReclamation(DatacenterAsyncRetirementTombstone retirement,
      byte[] finish, long metaLength, byte[] metaHash, boolean complete) throws IOException {
    if (retirement == null || finish == null || finish.length != 32
        || Arrays.equals(finish, new byte[32]) || metaLength <= 0
        || metaHash == null || metaHash.length != 32) {
      throw new IOException("Invalid reclamation scope or metadata length/hash");
    }
    try {
      Math.addExact(retirement.getState().getVisiblePrefix(), metaLength);
    } catch (ArithmeticException overflow) {
      throw new IOException("Reclamation pair length overflow", overflow);
    }
    this.retirement = retirement;
    this.finish = finish.clone();
    this.metaLength = metaLength;
    this.metaHash = metaHash.clone();
    this.complete = complete;
  }

  public DatacenterAsyncRetirementTombstone getRetirement() {
    return retirement;
  }
  public byte[] getFinishDigest() {
    return finish.clone();
  }
  public long getDataLength() {
    return retirement.getState().getVisiblePrefix();
  }
  public long getMetaLength() {
    return metaLength;
  }
  public byte[] getMetaHash() {
    return metaHash.clone();
  }
  /** Logical file lengths only, NOT allocated disk bytes or a dfsUsed accounting instruction. */
  public long getPairLength() {
    return getDataLength() + metaLength;
  }
  public boolean isComplete() {
    return complete;
  }
  public DatacenterAsyncRetirementReclamation completed() throws IOException {
    return new DatacenterAsyncRetirementReclamation(retirement, finish, metaLength, metaHash, true);
  }

  void requireSamePlan(DatacenterAsyncRetirementReclamation other) throws IOException {
    if (other == null || !Arrays.equals(retirement.toBytes(), other.retirement.toBytes())
        || !Arrays.equals(finish, other.finish) || metaLength != other.metaLength
        || !Arrays.equals(metaHash, other.metaHash)) {
      throw new IOException("Reclamation conflicts with the retained plan");
    }
  }

  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      byte[] marker = retirement.toBytes();
      out.writeInt(marker.length);
      out.write(marker);
      out.write(finish);
      out.writeLong(metaLength);
      out.write(metaHash);
      out.writeBoolean(complete);
    }
    bytes.write(DatacenterAsyncReplicaState.hash(bytes.toByteArray()));
    return bytes.toByteArray();
  }

  public static DatacenterAsyncRetirementReclamation fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing/oversized reclamation record");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!MessageDigest.isEqual(DatacenterAsyncReplicaState.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Corrupt reclamation record");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported reclamation record");
      }
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncRetirementTombstone.MAX_BYTES
          || size > in.available()) {
        throw new IOException("Invalid reclamation tombstone length");
      }
      byte[] marker = new byte[size];
      in.readFully(marker);
      byte[] finish = new byte[32];
      in.readFully(finish);
      long length = in.readLong();
      byte[] hash = new byte[32];
      in.readFully(hash);
      boolean complete = in.readBoolean();
      var result = new DatacenterAsyncRetirementReclamation(
          DatacenterAsyncRetirementTombstone.fromBytes(marker), finish, length, hash, complete);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical reclamation record");
      }
      return result;
    }
  }
}
