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
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;

/** Frozen writer recovery intent. It is NOT a drain receipt or permission for a successor. */
public final class DatacenterAsyncWriterRecovery {
  private static final int MAGIC = 0x44435731;
  public static final int MAX_BYTES = DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH;
  private final Reservation source;
  private final DatacenterAsyncPrefixRecord prefix;
  private final String operation;
  private final long epoch;
  private final long acknowledged;
  private final long sent;
  private final byte[] encoded;

  public DatacenterAsyncWriterRecovery(Reservation source, DatacenterAsyncPrefixRecord prefix,
      String operation, long epoch, long acknowledged, long sent) throws IOException {
    try {
      if (operation == null || !UUID.fromString(operation).toString().equals(operation)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Noncanonical writer recovery operation UUID", invalid);
    }
    if (source == null || source.getPipelineIntent() == null || epoch < source.getAuthorityEpoch()
        || acknowledged < 0 || sent < acknowledged || sent > source.getMaximumLength()
        || (prefix != null && (!Arrays.equals(prefix.getReservation().toBytes(), source.toBytes())
            || epoch < prefix.toProto().getAuthorityEpoch()
            || acknowledged < prefix.toProto().getVisibleLength()))) {
      throw new IOException("Writer recovery changes source or regresses its confirmed bounds");
    }
    this.source = source;
    this.prefix = prefix;
    this.operation = operation;
    this.epoch = epoch;
    this.acknowledged = acknowledged;
    this.sent = sent;
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      out.writeUTF(operation);
      out.writeLong(epoch);
      out.writeLong(acknowledged);
      out.writeLong(sent);
      write(out, source.toBytes());
      write(out, prefix == null ? new byte[0] : prefix.toBytes());
    }
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Writer recovery intent exceeds its encoding bound");
    }
  }

  private static void write(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }

  private static byte[] read(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length < 0 || length > in.available()) {
      throw new IOException("Truncated writer recovery field");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }

  public static DatacenterAsyncWriterRecovery fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer recovery intent");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported writer recovery format");
      }
      String operation = in.readUTF();
      long epoch = in.readLong();
      long acknowledged = in.readLong();
      long sent = in.readLong();
      var source = Reservation.fromBytes(read(in));
      byte[] prefix = read(in);
      var value = new DatacenterAsyncWriterRecovery(source, prefix.length == 0 ? null
          : DatacenterAsyncPrefixRecord.fromBytes(prefix), operation, epoch, acknowledged, sent);
      if (in.read() != -1 || !Arrays.equals(bytes, value.encoded)) {
        throw new IOException("Noncanonical writer recovery intent");
      }
      return value;
    }
  }

  public byte[] digest() throws IOException {
    try {
      return java.security.MessageDigest.getInstance("SHA-256").digest(encoded);
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IOException(impossible);
    }
  }

  public Reservation getSource() {
    return source;
  }
  public DatacenterAsyncPrefixRecord getPrefix() {
    return prefix;
  }
  public String getOperationId() {
    return operation;
  }
  public long getEpoch() {
    return epoch;
  }
  public long getAcknowledged() {
    return acknowledged;
  }
  public long getSent() {
    return sent;
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
