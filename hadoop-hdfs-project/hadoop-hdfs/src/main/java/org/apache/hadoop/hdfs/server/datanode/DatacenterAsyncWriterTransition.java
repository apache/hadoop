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
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;

/** Persistent PREPARED denial marker. Not native adoption, fresh authority or new WRITE. */
public final class DatacenterAsyncWriterTransition {
  public static final int MAX_BYTES = DatacenterAsyncWriterSuccessor.MAX_BYTES
      + DatacenterAsyncReplicaState.MAX_BYTES + 4096;
  private final DatacenterAsyncWriterSuccessor decision;
  private final DatacenterAsyncReplicaState source;
  private final byte[] encoded;

  public DatacenterAsyncWriterTransition(DatacenterAsyncWriterSuccessor decision,
      DatacenterAsyncReplicaState source) throws IOException {
    if (decision == null || source == null) {
      throw new IOException("Missing writer transition decision or original STATE");
    }
    if (source.isImportedPrefix()) {
      source.requireReplacementPrefix(decision.replacementPrefixIntent(),
          decision.getContentDigest());
    } else {
      source.requireFrozenWriterIntent(decision.getHead().getSource().getPipelineIntent());
    }
    if (source.getVisiblePrefix() > decision.getCut()) {
      throw new IOException("Writer transition cannot regress a locally retained visible cut");
    }
    this.decision = decision;
    this.source = source;
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435754);
      out.writeInt(1);
      write(out, decision.toBytes());
      write(out, source.toBytes());
    }
    byte[] body = bytes.toByteArray();
    bytes.write(DatacenterAsyncWriterInspection.hash(body));
    encoded = bytes.toByteArray();
    if (encoded.length > MAX_BYTES) {
      throw new IOException("Oversized writer transition record");
    }
  }
  private static void write(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static byte[] read(DataInputStream in, int max) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > max || size > in.available()) {
      throw new IOException("Invalid writer transition field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncWriterTransition fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer transition record");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!Arrays.equals(DatacenterAsyncWriterInspection.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Writer transition checksum mismatch");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != 0x44435754 || in.readInt() != 1) {
        throw new IOException("Unsupported writer transition format");
      }
      var decision = DatacenterAsyncWriterSuccessor.fromBytes(
          read(in, DatacenterAsyncWriterSuccessor.MAX_BYTES));
      var state = DatacenterAsyncReplicaState.fromBytes(
          read(in, DatacenterAsyncReplicaState.MAX_BYTES));
      var value = new DatacenterAsyncWriterTransition(decision, state);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer transition record");
      }
      return value;
    }
  }
  public DatacenterAsyncReplicaState getSource() {
    return source;
  }
  public DatacenterAsyncWriterSuccessor getDecision() {
    return decision;
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
}
