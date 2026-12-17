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

package org.apache.hadoop.hdfs.security.token.block;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;

/** Current authority for PREPARED denial only; not DATA sync, adoption or packet WRITE. */
public final class DatacenterAsyncWriterTransitionCommand {
  public static final int MAX_BYTES = 2 * 1024 * 1024;
  private final DatacenterAsyncWriterFreeze scope;
  private final byte[] decision;
  public DatacenterAsyncWriterTransitionCommand(DatacenterAsyncWriterFreeze scope,
      byte[] decision) throws IOException {
    if (scope == null || decision == null || decision.length == 0
        || decision.length > 1024 * 1024) {
      throw new IOException("Invalid writer transition command");
    }
    this.scope = scope;
    this.decision = decision.clone();
  }
  public DatacenterAsyncWriterFreeze getScope() {
    return scope;
  }
  public byte[] getDecision() {
    return decision.clone();
  }
  public byte[] getDecisionDigest() throws IOException {
    return DatacenterAsyncWriterInspection.hash(decision);
  }
  public byte[] digest() throws IOException {
    return DatacenterAsyncWriterInspection.hash(toBytes());
  }
  private static void write(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static byte[] read(DataInputStream in, int max) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > max || size > in.available()) {
      throw new IOException("Invalid writer transition command field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435750);
      out.writeInt(1);
      write(out, scope.toBytes());
      write(out, decision);
    }
    return bytes.toByteArray();
  }
  public static DatacenterAsyncWriterTransitionCommand fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer transition command");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435750 || in.readInt() != 1) {
        throw new IOException("Unsupported writer transition command format");
      }
      var value = new DatacenterAsyncWriterTransitionCommand(DatacenterAsyncWriterFreeze
          .fromBytes(read(in, DatacenterAsyncWriterFreeze.MAX_BYTES)), read(in, 1024 * 1024));
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer transition command");
      }
      return value;
    }
  }
  public static final class Request {
    private final DatacenterAsyncWriterTransitionCommand command;
    private final byte[] grant;
    public Request(DatacenterAsyncWriterTransitionCommand command, byte[] grant)
        throws IOException {
      if (command == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer transition request");
      }
      this.command = command;
      this.grant = grant.clone();
    }
    public DatacenterAsyncWriterTransitionCommand getCommand() {
      return command;
    }
    public byte[] getGrant() {
      return grant.clone();
    }
    public byte[] toBytes() throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        write(out, command.toBytes());
        write(out, grant);
      }
      return bytes.toByteArray();
    }
    public static Request fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
        throw new IOException("Missing or oversized writer transition request");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var value = new Request(DatacenterAsyncWriterTransitionCommand.fromBytes(
            read(in, MAX_BYTES)), read(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
          throw new IOException("Noncanonical writer transition request");
        }
        return value;
      }
    }
  }
}
