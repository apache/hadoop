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

/**
 * Writer barrier scope: version1 drains, version2 excludes a historical boot.
 * Decoding grants no authority or successor WRITE.
 */
public final class DatacenterAsyncWriterFreeze {
  public static final int MAX_BYTES = DatacenterAsyncPipelineIntent.MAX_BYTES + 2048;
  public static final int MAX_REQUEST_BYTES = MAX_BYTES + DatacenterAsyncProof.MAX_BYTES + 8;
  private final DatacenterAsyncPipelineIntent intent;
  private final byte[] head;
  private final String operation;
  private final long epoch;
  private final DatacenterAsyncProof.Target receiver;
  private final String boot;
  private final String observation;
  private final String nonce;
  private final long waitMillis;
  private final boolean rebootFenced;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public DatacenterAsyncWriterFreeze(DatacenterAsyncPipelineIntent intent, byte[] head,
      String operation, long epoch, DatacenterAsyncProof.Target receiver, String boot,
      String observation, String nonce, long waitMillis) throws IOException {
    if (intent == null || head == null || head.length != 32 || receiver == null
        || epoch < intent.getAuthorityEpoch() || waitMillis <= 0 || waitMillis > 30000) {
      throw new IOException("Invalid writer freeze scope or wait bound");
    }
    uuid(operation);
    uuid(boot);
    uuid(observation);
    uuid(nonce);
    var member = intent.getMembers().stream().filter(m ->
        m.getDatanodeUuid().equals(receiver.getDatanodeUuid())
            && m.getStorageId().equals(receiver.getStorageId())).findFirst()
        .orElseThrow(() -> new IOException("Writer barrier changes its source member/storage"));
    if (receiver.getObservationNonce() != null) {
      throw new IOException("Writer barrier receiver must not carry receipt observation");
    }
    rebootFenced = !member.getBootId().equals(boot);
    this.intent = intent;
    this.head = head.clone();
    this.operation = operation;
    this.epoch = epoch;
    this.receiver = receiver;
    this.boot = boot;
    this.observation = observation;
    this.nonce = nonce;
    this.waitMillis = waitMillis;
  }

  private static void uuid(String text) throws IOException {
    try {
      if (text == null || !UUID.fromString(text).toString().equals(text)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid writer freeze UUID", invalid);
    }
  }

  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }
  public byte[] getHeadDigest() {
    return head.clone();
  }
  public String getOperationId() {
    return operation;
  }
  public long getEpoch() {
    return epoch;
  }
  public DatacenterAsyncProof.Target getReceiver() {
    return receiver;
  }
  public String getBoot() {
    return boot;
  }
  public String getObservation() {
    return observation;
  }
  public long getWaitMillis() {
    return waitMillis;
  }

  public boolean isRebootFenced() {
    return rebootFenced;
  }

  public byte[] digest() throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(toBytes());
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException(impossible);
    }
  }

  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435746);
      out.writeInt(rebootFenced ? 2 : 1);
      byte[] source = intent.toBytes();
      out.writeInt(source.length);
      out.write(source);
      out.write(head);
      out.writeUTF(operation);
      out.writeLong(epoch);
      out.writeUTF(receiver.getDatanodeUuid());
      out.writeUTF(receiver.getStorageId());
      out.writeUTF(boot);
      out.writeUTF(observation);
      out.writeUTF(nonce);
      out.writeLong(waitMillis);
    }
    if (bytes.size() > MAX_BYTES) {
      throw new IOException("Writer freeze exceeds its bound");
    }
    return bytes.toByteArray();
  }

  private static byte[] read(DataInputStream in, int maximum) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > maximum || length > in.available()) {
      throw new IOException("Invalid writer freeze field length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }

  public static DatacenterAsyncWriterFreeze fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer freeze");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      int magic = in.readInt();
      int version = in.readInt();
      if (magic != 0x44435746 || (version != 1 && version != 2)) {
        throw new IOException("Unsupported writer freeze format");
      }
      var intent = DatacenterAsyncPipelineIntent.fromBytes(
          read(in, DatacenterAsyncPipelineIntent.MAX_BYTES));
      byte[] head = new byte[32];
      in.readFully(head);
      var value = new DatacenterAsyncWriterFreeze(intent, head, in.readUTF(), in.readLong(),
          new DatacenterAsyncProof.Target(in.readUTF(), in.readUTF()), in.readUTF(), in.readUTF(),
          in.readUTF(), in.readLong());
      if ((version == 2) != value.isRebootFenced() || in.read() != -1
          || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer freeze");
      }
      return value;
    }
  }

  public static final class Request {
    private final DatacenterAsyncWriterFreeze command;
    private final byte[] grant;
    public Request(DatacenterAsyncWriterFreeze command, byte[] grant) throws IOException {
      if (command == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer freeze request");
      }
      this.command = command;
      this.grant = grant.clone();
    }
    public DatacenterAsyncWriterFreeze getCommand() {
      return command;
    }
    public byte[] getGrant() {
      return grant.clone();
    }
    public byte[] toBytes() throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        byte[] scope = command.toBytes();
        out.writeInt(scope.length);
        out.write(scope);
        out.writeInt(grant.length);
        out.write(grant);
      }
      return bytes.toByteArray();
    }
    public static Request fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length == 0 || bytes.length > MAX_REQUEST_BYTES) {
        throw new IOException("Missing or oversized writer freeze request");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var value = new Request(DatacenterAsyncWriterFreeze.fromBytes(read(in, MAX_BYTES)),
            read(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
          throw new IOException("Noncanonical writer freeze request");
        }
        return value;
      }
    }
  }
}
