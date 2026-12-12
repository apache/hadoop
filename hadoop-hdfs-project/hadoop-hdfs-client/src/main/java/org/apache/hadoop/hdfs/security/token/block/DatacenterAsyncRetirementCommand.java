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

/** Exact quarantine capability scope; decoding alone is never mutation authority. */
public final class DatacenterAsyncRetirementCommand {
  public static final int MAX_BYTES = DatacenterAsyncRetirementInspection.MAX_BYTES + 128;
  public static final int MAX_REQUEST_BYTES = MAX_BYTES + DatacenterAsyncProof.MAX_BYTES + 8;
  private static final int MAGIC = 0x44415243;
  private final DatacenterAsyncRetirementInspection target;
  private final byte[] authorization;
  private final long revision;
  private final byte[] fingerprint;

  public DatacenterAsyncRetirementCommand(DatacenterAsyncRetirementInspection target,
      byte[] authorization, long revision, byte[] fingerprint) throws IOException {
    if (target == null || authorization == null || authorization.length != 32
        || revision <= 0 || fingerprint == null || fingerprint.length != 32) {
      throw new IOException("Invalid retirement command authorization/scope");
    }
    this.target = target;
    this.authorization = authorization.clone();
    this.revision = revision;
    this.fingerprint = fingerprint.clone();
  }

  public DatacenterAsyncRetirementInspection getTarget() {
    return target;
  }

  public byte[] getAuthorizationDigest() {
    return authorization.clone();
  }

  public long getRevision() {
    return revision;
  }

  public byte[] getTargetFingerprint() {
    return fingerprint.clone();
  }

  public byte[] digest() throws IOException {
    return DatacenterAsyncRetirementInspection.fingerprint(toBytes());
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      byte[] scope = target.toBytes();
      out.writeInt(scope.length);
      out.write(scope);
      out.write(authorization);
      out.writeLong(revision);
      out.write(fingerprint);
    }
    if (buffer.size() > MAX_BYTES) {
      throw new IOException("Oversized retirement command");
    }
    return buffer.toByteArray();
  }

  private static byte[] readBounded(DataInputStream in, int maximum) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > maximum || size > in.available()) {
      throw new IOException("Invalid retirement command field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }

  public static DatacenterAsyncRetirementCommand fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > MAX_BYTES) {
      throw new IOException("Missing/oversized retirement command");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement command");
      }
      var target = DatacenterAsyncRetirementInspection.fromBytes(
          readBounded(in, DatacenterAsyncRetirementInspection.MAX_BYTES));
      byte[] authorization = new byte[32];
      in.readFully(authorization);
      long revision = in.readLong();
      byte[] fingerprint = new byte[32];
      in.readFully(fingerprint);
      var result = new DatacenterAsyncRetirementCommand(target, authorization, revision,
          fingerprint);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement command");
      }
      return result;
    }
  }

  public static final class Request {
    private final DatacenterAsyncRetirementCommand command;
    private final byte[] grant;

    public Request(DatacenterAsyncRetirementCommand command, byte[] grant) throws IOException {
      if (command == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement command request");
      }
      this.command = command;
      this.grant = grant.clone();
    }

    public DatacenterAsyncRetirementCommand getCommand() {
      return command;
    }

    public byte[] getGrant() {
      return grant.clone();
    }

    public byte[] toBytes() throws IOException {
      var buffer = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(buffer)) {
        byte[] scope = command.toBytes();
        out.writeInt(scope.length);
        out.write(scope);
        out.writeInt(grant.length);
        out.write(grant);
      }
      if (buffer.size() > MAX_REQUEST_BYTES) {
        throw new IOException("Oversized retirement command request");
      }
      return buffer.toByteArray();
    }

    public static Request fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length > MAX_REQUEST_BYTES) {
        throw new IOException("Missing/oversized retirement command request");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var result = new Request(DatacenterAsyncRetirementCommand.fromBytes(
            readBounded(in, MAX_BYTES)), readBounded(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
          throw new IOException("Trailing/noncanonical retirement command request");
        }
        return result;
      }
    }
  }
}
