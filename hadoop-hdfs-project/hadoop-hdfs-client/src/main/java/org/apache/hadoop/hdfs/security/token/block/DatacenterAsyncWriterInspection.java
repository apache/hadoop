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

/** Bounded physical inspection scope/result; decoding is not live authority. */
public final class DatacenterAsyncWriterInspection {
  public static final int MAX_BYTES = 2 * 1024 * 1024;
  public static final int MAX_RESULT_BYTES = DatacenterAsyncProof.MAX_BYTES + 256;
  private final DatacenterAsyncWriterFreeze barrier;
  private final byte[] head;
  private final byte[] barrierDigest;
  private final long revision;
  private final long cut;

  public DatacenterAsyncWriterInspection(DatacenterAsyncWriterFreeze barrier, byte[] head,
      byte[] barrierDigest, long revision, long cut) throws IOException {
    if (barrier == null || head == null || head.length == 0 || head.length > 1024 * 1024
        || barrierDigest == null || barrierDigest.length != 32 || revision <= 0 || cut < 0
        || cut > barrier.getIntent().getCapacity().getNumBytes()
        || !Arrays.equals(hash(head), barrier.getHeadDigest())) {
      throw new IOException("Invalid writer inspection scope");
    }
    this.barrier = barrier;
    this.head = head.clone();
    this.barrierDigest = barrierDigest.clone();
    this.revision = revision;
    this.cut = cut;
  }
  public DatacenterAsyncWriterFreeze getBarrier() {
    return barrier;
  }
  public byte[] getHead() {
    return head.clone();
  }
  public byte[] getBarrierDigest() {
    return barrierDigest.clone();
  }
  public long getRevision() {
    return revision;
  }
  public long getCut() {
    return cut;
  }
  public byte[] digest() throws IOException {
    return hash(toBytes());
  }
  public static byte[] hash(byte[] bytes) throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(bytes);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException("SHA-256 unavailable", impossible);
    }
  }
  private static void write(DataOutputStream out, byte[] value) throws IOException {
    out.writeInt(value.length);
    out.write(value);
  }
  private static byte[] read(DataInputStream in, int maximum) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > maximum || size > in.available()) {
      throw new IOException("Invalid writer inspection field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435749);
      out.writeInt(1);
      write(out, barrier.toBytes());
      write(out, head);
      out.write(barrierDigest);
      out.writeLong(revision);
      out.writeLong(cut);
    }
    return bytes.toByteArray();
  }
  public static DatacenterAsyncWriterInspection fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Invalid writer inspection command size");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435749 || in.readInt() != 1) {
        throw new IOException("Unsupported writer inspection format");
      }
      var barrier = DatacenterAsyncWriterFreeze.fromBytes(read(in,
          DatacenterAsyncWriterFreeze.MAX_BYTES));
      byte[] head = read(in, 1024 * 1024);
      byte[] digest = new byte[32];
      in.readFully(digest);
      var value = new DatacenterAsyncWriterInspection(barrier, head, digest, in.readLong(),
          in.readLong());
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer inspection command");
      }
      return value;
    }
  }

  public static final class Request {
    private final DatacenterAsyncWriterInspection command;
    private final byte[] grant;
    public Request(DatacenterAsyncWriterInspection command, byte[] grant) throws IOException {
      if (command == null || grant == null || grant.length == 0
          || grant.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer inspection request");
      }
      this.command = command;
      this.grant = grant.clone();
    }
    public DatacenterAsyncWriterInspection getCommand() {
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
        throw new IOException("Invalid writer inspection request size");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var value = new Request(DatacenterAsyncWriterInspection.fromBytes(read(in, MAX_BYTES)),
            read(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
          throw new IOException("Noncanonical writer inspection request");
        }
        return value;
      }
    }
  }

  /** Read-only observation. sync=false; no write/delivery capability or disk-sync claim. */
  public static final class Result {
    private final DatacenterAsyncWriterInspection command;
    private final long physical;
    private final byte[] content;
    private final byte[] state;
    private final byte[] receipt;
    public Result(DatacenterAsyncWriterInspection command, long physical, byte[] content,
        byte[] state, byte[] receipt) throws IOException {
      if (command == null || physical < command.cut
          || physical > command.barrier.getIntent().getCapacity().getNumBytes()
          || content == null || content.length != 32 || state == null || state.length != 32
          || receipt == null || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer inspection result");
      }
      this.command = command;
      this.physical = physical;
      this.content = content.clone();
      this.state = state.clone();
      this.receipt = receipt.clone();
    }
    public long getPhysicalLength() {
      return physical;
    }
    public byte[] getContentDigest() {
      return content.clone();
    }
    public byte[] getReceipt() {
      return receipt.clone();
    }
    public byte[] digest() throws IOException {
      return hash(body());
    }
    private byte[] body() throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        out.writeInt(0x44435752);
        out.writeInt(1);
        out.write(command.digest());
        out.writeLong(physical);
        out.writeLong(command.cut);
        out.write(content);
        out.write(state);
      }
      return bytes.toByteArray();
    }
    public Result signed(byte[] proof) throws IOException {
      return new Result(command, physical, content, state, proof);
    }
    public byte[] toBytes() throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        out.write(body());
        write(out, receipt);
      }
      return bytes.toByteArray();
    }
    public static Result fromBytes(DatacenterAsyncWriterInspection command, byte[] bytes)
        throws IOException {
      if (bytes == null || bytes.length == 0 || bytes.length > MAX_RESULT_BYTES) {
        throw new IOException("Invalid writer inspection result size");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        if (in.readInt() != 0x44435752 || in.readInt() != 1) {
          throw new IOException("Unsupported writer inspection result");
        }
        byte[] digest = new byte[32];
        in.readFully(digest);
        long physical = in.readLong();
        long cut = in.readLong();
        byte[] content = new byte[32];
        byte[] state = new byte[32];
        in.readFully(content);
        in.readFully(state);
        var value = new Result(command, physical, content, state,
            read(in, DatacenterAsyncProof.MAX_BYTES));
        if (cut != command.cut || !Arrays.equals(digest, command.digest())
            || in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
          throw new IOException("Writer inspection result belongs to another command");
        }
        return value;
      }
    }
  }
}
