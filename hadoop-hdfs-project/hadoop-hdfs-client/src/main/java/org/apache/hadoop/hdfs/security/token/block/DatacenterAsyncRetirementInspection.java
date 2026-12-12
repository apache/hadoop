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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.UUID;

/** Read-only retirement inspection scope. One-member intent is identity encoding, not WRITE. */
public final class DatacenterAsyncRetirementInspection {
  public static final int MAX_BYTES = 128 * 1024;
  private static final int MAGIC = 0x44415249;
  private final DatacenterAsyncPipelineIntent intent;
  private final byte[] content;
  private final String observation;

  public DatacenterAsyncRetirementInspection(DatacenterAsyncPipelineIntent intent,
      byte[] content, String observation) throws IOException {
    if (intent == null || intent.getMembers().size() != 1 || content == null
        || content.length != 32) {
      throw new IOException("Invalid retirement inspection scope");
    }
    try {
      if (observation == null || !UUID.fromString(observation).toString().equals(observation)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid retirement inspection observation", invalid);
    }
    this.intent = intent;
    this.content = content.clone();
    this.observation = observation;
  }

  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }

  public byte[] getContentDigest() {
    return content.clone();
  }

  public String getObservation() {
    return observation;
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      byte[] encoded = intent.toBytes();
      out.writeInt(encoded.length);
      out.write(encoded);
      out.write(content);
      out.writeUTF(observation);
    }
    return buffer.toByteArray();
  }

  public static byte[] fingerprint(byte[] bytes) throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(bytes);
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException(unavailable);
    }
  }

  public byte[] digest() throws IOException {
    return fingerprint(toBytes());
  }

  private static byte[] readBounded(DataInputStream in, int maximum) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > maximum || length > in.available()) {
      throw new IOException("Invalid retirement inspection field length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }

  public static DatacenterAsyncRetirementInspection fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized retirement inspection");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement inspection");
      }
      var intent = DatacenterAsyncPipelineIntent.fromBytes(
          readBounded(in, DatacenterAsyncPipelineIntent.MAX_BYTES));
      byte[] content = new byte[32];
      in.readFully(content);
      var result = new DatacenterAsyncRetirementInspection(intent, content, in.readUTF());
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement inspection");
      }
      return result;
    }
  }

  public static final class Request {
    private final DatacenterAsyncRetirementInspection inspection;
    private final byte[] grant;

    public Request(DatacenterAsyncRetirementInspection inspection, byte[] grant)
        throws IOException {
      if (inspection == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement inspection request");
      }
      this.inspection = inspection;
      this.grant = grant.clone();
    }

    public DatacenterAsyncRetirementInspection getInspection() {
      return inspection;
    }

    public byte[] getGrant() {
      return grant.clone();
    }

    public byte[] toBytes() throws IOException {
      var buffer = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(buffer)) {
        byte[] scope = inspection.toBytes();
        out.writeInt(scope.length);
        out.write(scope);
        out.writeInt(grant.length);
        out.write(grant);
      }
      if (buffer.size() > MAX_BYTES) {
        throw new IOException("Oversized retirement request");
      }
      return buffer.toByteArray();
    }

    public static Request fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length > MAX_BYTES) {
        throw new IOException("Missing or oversized retirement request");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var result = new Request(DatacenterAsyncRetirementInspection.fromBytes(
            readBounded(in, MAX_BYTES)), readBounded(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
          throw new IOException("Trailing/noncanonical retirement request");
        }
        return result;
      }
    }
  }
}
