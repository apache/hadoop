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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze;

/** Historical admitted writer barrier; NOT fresh read/WRITE or physical DATA authority. */
public final class DatacenterAsyncWriterBarrier {
  public static final int MAX_BYTES = DatacenterAsyncWriterFreeze.MAX_REQUEST_BYTES + 65536 + 24;
  private final DatacenterAsyncWriterFreeze.Request request;
  private final byte[] receipt;
  private final long revision;

  public DatacenterAsyncWriterBarrier(DatacenterAsyncWriterFreeze.Request request,
      byte[] receipt, long revision) throws IOException {
    if (request == null || receipt == null || receipt.length == 0 || receipt.length > 65536
        || revision <= 0) {
      throw new IOException("Invalid writer barrier fact");
    }
    this.request = DatacenterAsyncWriterFreeze.Request.fromBytes(request.toBytes());
    this.receipt = receipt.clone();
    this.revision = revision;
  }

  public DatacenterAsyncWriterFreeze.Request getRequest() {
    return request;
  }
  public byte[] getReceipt() {
    return receipt.clone();
  }
  public long getRevision() {
    return revision;
  }
  public long getEpoch() {
    return request.getCommand().getEpoch();
  }
  public boolean matches(DatacenterAsyncWriterFreeze.Request other, byte[] result)
      throws IOException {
    return other != null && Arrays.equals(request.toBytes(), other.toBytes())
        && Arrays.equals(receipt, result);
  }

  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435742);
      out.writeInt(1);
      out.writeLong(revision);
      byte[] body = request.toBytes();
      out.writeInt(body.length);
      out.write(body);
      out.writeInt(receipt.length);
      out.write(receipt);
    }
    byte[] result = bytes.toByteArray();
    if (result.length > MAX_BYTES) {
      throw new IOException("Oversized writer barrier fact");
    }
    return result;
  }

  private static byte[] read(DataInputStream in, int max) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > max || length > in.available()) {
      throw new IOException("Invalid writer barrier field length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes;
  }

  public static DatacenterAsyncWriterBarrier fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer barrier fact");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != 0x44435742 || in.readInt() != 1) {
        throw new IOException("Unsupported writer barrier format");
      }
      long revision = in.readLong();
      var request = DatacenterAsyncWriterFreeze.Request.fromBytes(
          read(in, DatacenterAsyncWriterFreeze.MAX_REQUEST_BYTES));
      var value = new DatacenterAsyncWriterBarrier(request, read(in, 65536), revision);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer barrier fact");
      }
      return value;
    }
  }
}
