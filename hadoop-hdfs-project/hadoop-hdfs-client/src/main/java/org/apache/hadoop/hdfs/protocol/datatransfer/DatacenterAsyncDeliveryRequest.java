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
package org.apache.hadoop.hdfs.protocol.datatransfer;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpDatacenterAsyncDeliveryProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.thirdparty.protobuf.CodedInputStream;

/** Bounded copy-only header. Decoding never authenticates a grant or token. */
public final class DatacenterAsyncDeliveryRequest {
  public static final int MAX_BYTES = 128 * 1024;
  public static final int MAX_ENCODED_BYTES = MAX_BYTES + 5;
  public static final int MAX_CHUNK_BYTES = 1024 * 1024;
  private final OpDatacenterAsyncDeliveryProto proto;
  private final DatacenterAsyncPipelineIntent intent;

  public static DatacenterAsyncDeliveryRequest create(DatacenterAsyncPipelineIntent intent,
      Token<BlockTokenIdentifier> token, byte[] grant) throws IOException {
    if (intent == null || token == null || grant == null) {
      throw new IOException("Missing delivery intent/transport/grant");
    }
    return new DatacenterAsyncDeliveryRequest(OpDatacenterAsyncDeliveryProto.newBuilder()
        .setProtocolVersion(1).setIntent(ByteString.copyFrom(intent.toBytes()))
        .setToken(PBHelperClient.convert(token)).setGrant(ByteString.copyFrom(grant)).build());
  }

  private DatacenterAsyncDeliveryRequest(OpDatacenterAsyncDeliveryProto p) throws IOException {
    if (!p.isInitialized() || p.getProtocolVersion() != 1 || p.getSerializedSize() > MAX_BYTES
        || !p.getUnknownFields().asMap().isEmpty()
        || !p.getToken().getUnknownFields().asMap().isEmpty()
        || p.getToken().getIdentifier().size() > 16384
        || p.getToken().getPassword().size() > 1024) {
      throw new IOException("Unsupported delivery quarantine header");
    }
    intent = DatacenterAsyncPipelineIntent.fromBytes(p.getIntent().toByteArray());
    var claim = DatacenterAsyncProof.fromBytes(p.getGrant().toByteArray()).getClaims();
    if (intent.getMembers().size() != 1
        || !claim.getPurpose().isDeliveryGrant()
        || !Arrays.equals(claim.getAuthorityDigest(), intent.digest())) {
      throw new IOException("Delivery header changes signed copy-only intent");
    }
    BlockTokenIdentifier.decodeAsyncTransport(p.getToken().getIdentifier().toByteArray());
    proto = p;
  }

  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }
  public Token<BlockTokenIdentifier> getToken() {
    return PBHelperClient.convert(proto.getToken());
  }
  public byte[] getGrant() {
    return proto.getGrant().toByteArray();
  }
  public void writeDelimitedTo(OutputStream out) throws IOException {
    proto.writeDelimitedTo(out);
  }
  public static DatacenterAsyncDeliveryRequest readDelimitedFrom(DataInputStream in)
      throws IOException {
    int first = in.read();
    if (first < 0) {
      throw new IOException("Missing delivery header");
    }
    int length = CodedInputStream.readRawVarint32(first, in);
    if (length <= 0 || length > MAX_BYTES) {
      throw new IOException("Oversized delivery header");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    var p = OpDatacenterAsyncDeliveryProto.parseFrom(bytes);
    if (!Arrays.equals(bytes, p.toByteArray())) {
      throw new IOException("Noncanonical delivery header");
    }
    return new DatacenterAsyncDeliveryRequest(p);
  }

  /** Emit one bounded chunk; the receiver independently checks offset, CRC and total cut. */
  public static void writeChunk(DataOutputStream out, long offset, byte[] bytes, byte[] sums)
      throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_CHUNK_BYTES
        || sums == null || sums.length > MAX_CHUNK_BYTES * 4 || offset < 0) {
      throw new IOException("Invalid delivery chunk frame");
    }
    out.writeInt(bytes.length);
    out.writeLong(offset);
    out.writeInt(sums.length);
    out.write(bytes);
    out.write(sums);
    out.flush();
  }

  /** A quarantine result only: not a signed receipt or permission to credit remote protection. */
  public static byte[] readVerifiedDigest(DataInputStream in) throws IOException {
    if (in.readUnsignedByte() != 2) {
      throw new IOException("Unsupported delivery quarantine result");
    }
    byte[] digest = new byte[32];
    in.readFully(digest);
    return digest;
  }
  public static byte[] readPublishedReceipt(DataInputStream in) throws IOException {
    if (in.readUnsignedByte() != 3) {
      throw new IOException("Missing native delivery receipt response");
    }
    return readPublishedReceiptBody(in);
  }

  public static byte[] readPublishedReceiptBody(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Invalid native delivery receipt size");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return bytes; // NN still owes MAC, observation, attempt and QJM commit checks.
  }

}
