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

/** Bounded response; opaque local STATE is not validated or authenticated by decoding. */
public final class DatacenterAsyncWriterAdoptionStatus {
  public static final int MAX_STATE_BYTES = 4 * 1024 * 1024;
  public static final int MAX_BYTES = MAX_STATE_BYTES + DatacenterAsyncProof.MAX_BYTES + 16;
  private final byte[] state;
  private final byte[] receipt;
  public DatacenterAsyncWriterAdoptionStatus(byte[] state, byte[] receipt) throws IOException {
    if (state == null || state.length == 0 || state.length > MAX_STATE_BYTES || receipt == null
        || receipt.length == 0 || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Invalid adopted-status response");
    }
    this.state = state.clone();
    this.receipt = receipt.clone();
  }
  public byte[] getState() {
    return state.clone();
  }
  public byte[] getReceipt() {
    return receipt.clone();
  }
  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435752);
      out.writeInt(1);
      out.writeInt(state.length);
      out.write(state);
      out.writeInt(receipt.length);
      out.write(receipt);
    }
    return bytes.toByteArray();
  }
  private static byte[] read(DataInputStream in, int maximum) throws IOException {
    int size = in.readInt();
    if (size <= 0 || size > maximum || size > in.available()) {
      throw new IOException("Invalid adopted-status response field length");
    }
    byte[] value = new byte[size];
    in.readFully(value);
    return value;
  }
  public static DatacenterAsyncWriterAdoptionStatus fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized adopted-status response");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435752 || in.readInt() != 1) {
        throw new IOException("Unsupported adopted-status response format");
      }
      var value = new DatacenterAsyncWriterAdoptionStatus(read(in, MAX_STATE_BYTES),
          read(in, DatacenterAsyncProof.MAX_BYTES));
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical adopted-status response");
      }
      return value;
    }
  }
}
