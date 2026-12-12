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

/** Observed exact physical location, not completion/durability or permission to mutate. */
public final class DatacenterAsyncRetirementStatus {
  public static final int MAX_BYTES = DatacenterAsyncRetirementCommand.MAX_BYTES + 128;
  public static final int MAX_RESPONSE_BYTES = MAX_BYTES + DatacenterAsyncProof.MAX_BYTES + 8;
  private static final int MAGIC = 0x44415253;

  /** Wire order is fixed; future phases may only be appended. */
  public enum Phase {
    PUBLISHED, PREPARED, DATA_MOVED, META_MOVED, QUARANTINED
  }

  private final DatacenterAsyncRetirementCommand command;
  private final Phase phase;
  private final boolean inventory;
  private final byte[] firstAuthorization;

  public DatacenterAsyncRetirementStatus(DatacenterAsyncRetirementCommand command, Phase phase,
      boolean inventory, byte[] firstAuthorization) throws IOException {
    if (command == null || phase == null || firstAuthorization == null
        || firstAuthorization.length != 32 || (phase == Phase.PUBLISHED && (!inventory
            || !Arrays.equals(firstAuthorization, new byte[32])))
        || (inventory && phase != Phase.PUBLISHED && phase != Phase.PREPARED)) {
      throw new IOException("Invalid retirement status phase/inventory");
    }
    this.command = command;
    this.phase = phase;
    this.inventory = inventory;
    this.firstAuthorization = firstAuthorization.clone();
  }

  public DatacenterAsyncRetirementCommand getCommand() {
    return command;
  }

  public Phase getPhase() {
    return phase;
  }

  public boolean isInInventory() {
    return inventory;
  }

  public byte[] getFirstAuthorizationDigest() {
    return firstAuthorization.clone();
  }

  public byte[] digest() throws IOException {
    return DatacenterAsyncRetirementInspection.fingerprint(toBytes());
  }

  public byte[] toBytes() throws IOException {
    var buffer = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(buffer)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      byte[] scope = command.toBytes();
      out.writeInt(scope.length);
      out.write(scope);
      out.writeInt(phase.ordinal());
      out.writeBoolean(inventory);
      out.write(firstAuthorization);
    }
    if (buffer.size() > MAX_BYTES) {
      throw new IOException("Oversized retirement status");
    }
    return buffer.toByteArray();
  }

  private static byte[] readBounded(DataInputStream in, int limit) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > limit || size > in.available()) {
      throw new IOException("Invalid retirement status field size");
    }
    byte[] result = new byte[size];
    in.readFully(result);
    return result;
  }

  public static DatacenterAsyncRetirementStatus fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > MAX_BYTES) {
      throw new IOException("Missing/oversized retirement status");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unsupported retirement status");
      }
      var command = DatacenterAsyncRetirementCommand.fromBytes(
          readBounded(in, DatacenterAsyncRetirementCommand.MAX_BYTES));
      int code = in.readInt();
      if (code < 0 || code >= Phase.values().length) {
        throw new IOException("Unknown retirement status phase");
      }
      boolean inventory = in.readBoolean();
      byte[] first = new byte[32];
      in.readFully(first);
      var result = new DatacenterAsyncRetirementStatus(command, Phase.values()[code], inventory,
          first);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing/noncanonical retirement status");
      }
      return result;
    }
  }

  /** Bounded transport envelope only; callers still owe MAC/window/scope verification. */
  public static final class Response {
    private final DatacenterAsyncRetirementStatus status;
    private final byte[] receipt;

    public Response(DatacenterAsyncRetirementStatus status, byte[] receipt) throws IOException {
      if (status == null || receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement status response");
      }
      this.status = status;
      this.receipt = receipt.clone();
    }

    public DatacenterAsyncRetirementStatus getStatus() {
      return status;
    }

    public byte[] getReceipt() {
      return receipt.clone();
    }

    public byte[] toBytes() throws IOException {
      var buffer = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(buffer)) {
        byte[] value = status.toBytes();
        out.writeInt(value.length);
        out.write(value);
        out.writeInt(receipt.length);
        out.write(receipt);
      }
      if (buffer.size() > MAX_RESPONSE_BYTES) {
        throw new IOException("Oversized retirement status response");
      }
      return buffer.toByteArray();
    }

    public static Response fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length > MAX_RESPONSE_BYTES) {
        throw new IOException("Missing/oversized retirement status response");
      }
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        var result = new Response(DatacenterAsyncRetirementStatus.fromBytes(
            readBounded(in, MAX_BYTES)), readBounded(in, DatacenterAsyncProof.MAX_BYTES));
        if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
          throw new IOException("Trailing/noncanonical retirement status response");
        }
        return result;
      }
    }
  }
}
