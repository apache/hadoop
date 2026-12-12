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

/** Authority for publication of a migrated writer, never packet WRITE or completion. */
public final class DatacenterAsyncWriterPublicationCommand {
  public static final int MAX_BYTES = 4 * 1024 * 1024;
  private final DatacenterAsyncWriterAdoptionCommand target;
  private final byte[] migration;
  public DatacenterAsyncWriterPublicationCommand(DatacenterAsyncWriterAdoptionCommand target,
      byte[] migration) throws IOException {
    if (target == null || migration == null || migration.length == 0
        || migration.length > 1024 * 1024) {
      throw new IOException("Missing or oversized writer publication authority");
    }
    this.target = target;
    this.migration = migration.clone();
  }
  public DatacenterAsyncWriterAdoptionCommand getTarget() {
    return target;
  }
  public DatacenterAsyncWriterFreeze getScope() {
    return target.getScope();
  }
  public byte[] getMigration() {
    return migration.clone();
  }
  public byte[] migrationDigest() throws IOException {
    return DatacenterAsyncWriterInspection.hash(migration);
  }
  public byte[] digest() throws IOException {
    return DatacenterAsyncWriterInspection.hash(toBytes());
  }
  private static void write(DataOutputStream out, byte[] bytes) throws IOException {
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static byte[] read(DataInputStream in, int maximum) throws IOException {
    int count = in.readInt();
    if (count <= 0 || count > maximum || count > in.available()) {
      throw new IOException("Invalid publication authority field length");
    }
    byte[] bytes = new byte[count];
    in.readFully(bytes);
    return bytes;
  }
  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435750);
      out.writeInt(1);
      write(out, target.toBytes());
      write(out, migration);
    }
    return bytes.toByteArray();
  }
  public static DatacenterAsyncWriterPublicationCommand fromBytes(byte[] bytes)
      throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized publication command");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435750 || in.readInt() != 1) {
        throw new IOException("Unsupported publication command");
      }
      var value = new DatacenterAsyncWriterPublicationCommand(
          DatacenterAsyncWriterAdoptionCommand.fromBytes(read(in,
              DatacenterAsyncWriterAdoptionCommand.MAX_BYTES)), read(in, 1024 * 1024));
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical publication command");
      }
      return value;
    }
  }
  public static final class Request {
    private final DatacenterAsyncWriterPublicationCommand command;
    private final byte[] grant;
    public Request(DatacenterAsyncWriterPublicationCommand command, byte[] grant)
        throws IOException {
      if (command == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Missing publication request authority");
      }
      this.command = command;
      this.grant = grant.clone();
    }
    public DatacenterAsyncWriterPublicationCommand getCommand() {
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
        throw new IOException("Missing or oversized publication request");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var value = new Request(DatacenterAsyncWriterPublicationCommand.fromBytes(
            read(in, MAX_BYTES)), read(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
          throw new IOException("Noncanonical publication request");
        }
        return value;
      }
    }
  }
}
