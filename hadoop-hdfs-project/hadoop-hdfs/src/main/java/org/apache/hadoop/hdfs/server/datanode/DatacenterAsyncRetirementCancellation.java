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
import java.util.UUID;

/**
 * Durable denial of one retirement operation before its quarantine marker.
 * This record does not exclude the replica, restore quarantined data, prove
 * physical durability, or authorize cancellation. Native callers must validate
 * separate cancellation authority and serialize against the quarantine mover.
 */
public final class DatacenterAsyncRetirementCancellation {
  public static final int MAX_BYTES = DatacenterAsyncReplicaState.MAX_BYTES + 1024;
  private static final int MAGIC = 0x44415243;
  private final DatacenterAsyncReplicaState state;
  private final String operation;
  private final byte[] authorization;

  public DatacenterAsyncRetirementCancellation(DatacenterAsyncReplicaState state,
      String operation, byte[] authorization, byte[] fingerprint) throws IOException {
    if (state == null || authorization == null || authorization.length != 32
        || fingerprint == null || fingerprint.length != 32
        || (!state.isOriginalSealedWriter()
            && (!state.isImportedCopy() || state.isImportedPrefix() || !state.isFinalized()))
        || !MessageDigest.isEqual(fingerprint, DatacenterAsyncReplicaState.hash(state.toBytes()))) {
      throw new IOException("Retirement cancellation needs the exact sealed state fingerprint");
    }
    try {
      if (operation == null || !UUID.fromString(operation).toString().equals(operation)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid retirement operation UUID", invalid);
    }
    this.state = state;
    this.operation = operation;
    this.authorization = authorization.clone();
  }

  public DatacenterAsyncReplicaState getState() {
    return state;
  }

  public String getOperationId() {
    return operation;
  }

  public byte[] getAuthorizationDigest() {
    return authorization.clone();
  }

  /** Reauthorization may refresh authority, never the stable operation or target incarnation. */
  void requireSameOperation(DatacenterAsyncRetirementCancellation next) throws IOException {
    if (next == null || !operation.equals(next.operation)
        || !Arrays.equals(state.toBytes(), next.state.toBytes())) {
      throw new IOException("Retirement operation conflicts with the retained cancellation");
    }
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      out.writeUTF(operation);
      out.write(authorization);
      byte[] label = state.toBytes();
      out.writeInt(label.length);
      out.write(label);
    }
    byte[] body = buffer.toByteArray();
    buffer.write(DatacenterAsyncReplicaState.hash(body));
    return buffer.toByteArray();
  }

  public static DatacenterAsyncRetirementCancellation fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing/oversized retirement cancellation");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!MessageDigest.isEqual(DatacenterAsyncReplicaState.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Corrupt retirement cancellation");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement cancellation format");
      }
      String operation = in.readUTF();
      byte[] authorization = new byte[32];
      in.readFully(authorization);
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncReplicaState.MAX_BYTES || size != in.available()) {
        throw new IOException("Invalid retirement cancellation label length");
      }
      byte[] label = new byte[size];
      in.readFully(label);
      var result = new DatacenterAsyncRetirementCancellation(
          DatacenterAsyncReplicaState.fromBytes(label), operation, authorization,
          DatacenterAsyncReplicaState.hash(label));
      if (!Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Noncanonical retirement cancellation");
      }
      return result;
    }
  }
}
