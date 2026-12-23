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
import java.util.UUID;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpDatacenterAsyncPrefixProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.thirdparty.protobuf.CodedInputStream;

/** Bounded checkpoint transport; a decoded request is not authenticated authority. */
public final class DatacenterAsyncPrefixRequest {
  public static final int MAX_BYTES = 128 * 1024;
  private final OpDatacenterAsyncPrefixProto proto;

  public static DatacenterAsyncPrefixRequest create(ExtendedBlock prefix,
      Token<BlockTokenIdentifier> transport, byte[] grant, String receiver, String storage,
      boolean sync, String boundary) throws IOException {
    return new DatacenterAsyncPrefixRequest(builder(prefix, transport, grant, receiver, storage)
        .setProtocolVersion(1).setSync(sync).setBoundaryId(boundary).build());
  }

  /** Request synchronized FINALIZED evidence for the exact recovered block. */
  public static DatacenterAsyncPrefixRequest createFinalizedSuccessor(ExtendedBlock block,
      Token<BlockTokenIdentifier> transport, byte[] grant, String receiver, String storage)
      throws IOException {
    var claims = DatacenterAsyncProof.fromBytes(grant).getClaims();
    return new DatacenterAsyncPrefixRequest(builder(block, transport, grant, receiver, storage)
        .setProtocolVersion(2).setSync(true).setBoundaryId(claims.getOperation()).build());
  }

  /** Read back a placed successor using a fresh, read-only checkpoint capability. */
  public static DatacenterAsyncPrefixRequest inspectFinalizedSuccessor(ExtendedBlock block,
      Token<BlockTokenIdentifier> transport, byte[] grant, String receiver, String storage)
      throws IOException {
    var claims = DatacenterAsyncProof.fromBytes(grant).getClaims();
    return new DatacenterAsyncPrefixRequest(builder(block, transport, grant, receiver, storage)
        .setProtocolVersion(3).setSync(true).setBoundaryId(claims.getOperation()).build());
  }

  private static OpDatacenterAsyncPrefixProto.Builder builder(ExtendedBlock block,
      Token<BlockTokenIdentifier> transport, byte[] grant, String receiver, String storage) {
    return OpDatacenterAsyncPrefixProto.newBuilder().setPrefix(PBHelperClient.convert(block))
        .setToken(PBHelperClient.convert(transport)).setGrant(ByteString.copyFrom(grant))
        .setReceiverDatanodeUuid(receiver).setStorageId(storage);
  }

  private DatacenterAsyncPrefixRequest(OpDatacenterAsyncPrefixProto p) throws IOException {
    int version = p.getProtocolVersion();
    if (!p.isInitialized() || version < 1 || version > 3 || p.getSerializedSize() > MAX_BYTES
        || !p.getUnknownFields().asMap().isEmpty()
        || !p.getPrefix().getUnknownFields().asMap().isEmpty()
        || !p.getToken().getUnknownFields().asMap().isEmpty()
        || !p.getPrefix().getPoolIdBytes().isValidUtf8()
        || !p.getReceiverDatanodeUuidBytes().isValidUtf8()
        || !p.getStorageIdBytes().isValidUtf8() || !p.getBoundaryIdBytes().isValidUtf8()
        || p.getReceiverDatanodeUuidBytes().isEmpty()
        || p.getReceiverDatanodeUuidBytes().size() > 256
        || p.getStorageIdBytes().isEmpty() || p.getStorageIdBytes().size() > 256
        || p.getToken().getIdentifier().size() > 16384
        || p.getToken().getPassword().size() > 4096) {
      throw new IOException("Unsupported async checkpoint header");
    }
    try {
      if (!UUID.fromString(p.getBoundaryId()).toString().equals(p.getBoundaryId())) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid checkpoint boundary UUID", invalid);
    }
    var claim = DatacenterAsyncProof.fromBytes(p.getGrant().toByteArray()).getClaims();
    var signed = claim.getBlock();
    var prefix = PBHelperClient.convert(p.getPrefix());
    var purpose = version == 2 ? DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT
        : DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT;
    if (claim.getPurpose() != purpose
        || (version != 1 && (!p.getSync() || !p.getBoundaryId().equals(claim.getOperation())))
        || !signed.getBlockPoolId().equals(prefix.getBlockPoolId())
        || signed.getBlockId() != prefix.getBlockId()
        || signed.getGenerationStamp() != prefix.getGenerationStamp()
        || prefix.getNumBytes() <= 0 || prefix.getNumBytes() > signed.getNumBytes()
        || claim.getTargets().stream().noneMatch(t ->
            t.getDatanodeUuid().equals(p.getReceiverDatanodeUuid())
                && t.getStorageId().equals(p.getStorageId()))) {
      throw new IOException("Checkpoint header changes its signed inspection scope");
    }
    BlockTokenIdentifier.decodeAsyncTransport(p.getToken().getIdentifier().toByteArray());
    proto = p;
  }

  public ExtendedBlock getPrefix() {
    return PBHelperClient.convert(proto.getPrefix());
  }
  public Token<BlockTokenIdentifier> getToken() {
    return PBHelperClient.convert(proto.getToken());
  }
  public byte[] getGrant() {
    return proto.getGrant().toByteArray();
  }
  public String getReceiver() {
    return proto.getReceiverDatanodeUuid();
  }
  public String getStorage() {
    return proto.getStorageId();
  }
  public boolean isFinalizedSuccessor() {
    return proto.getProtocolVersion() >= 2;
  }
  public boolean usesFinalizedInspectionGrant() {
    return proto.getProtocolVersion() == 3;
  }
  public boolean getSync() {
    return proto.getSync();
  }
  public String getBoundary() {
    return proto.getBoundaryId();
  }
  public void writeDelimitedTo(OutputStream out) throws IOException {
    proto.writeDelimitedTo(out);
  }
  public static DatacenterAsyncPrefixRequest readDelimitedFrom(DataInputStream in)
      throws IOException {
    int first = in.read();
    if (first < 0) {
      throw new IOException("Missing checkpoint header");
    }
    int length = CodedInputStream.readRawVarint32(first, in);
    if (length <= 0 || length > MAX_BYTES) {
      throw new IOException("Oversized checkpoint header");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    var p = OpDatacenterAsyncPrefixProto.parseFrom(bytes);
    if (!Arrays.equals(bytes, p.toByteArray())) {
      throw new IOException("Noncanonical checkpoint header");
    }
    return new DatacenterAsyncPrefixRequest(p);
  }
  public static void writeReceipt(DataOutputStream out, byte[] receipt) throws IOException {
    if (receipt == null || receipt.length == 0 || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Invalid checkpoint receipt size");
    }
    out.writeByte(1);
    out.writeInt(receipt.length);
    out.write(receipt);
    out.flush();
  }
  public static byte[] readReceipt(DataInputStream in) throws IOException {
    if (in.readUnsignedByte() != 1) {
      throw new IOException("Unsupported checkpoint response");
    }
    int size = in.readInt();
    if (size <= 0 || size > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Oversized checkpoint response");
    }
    byte[] receipt = new byte[size];
    in.readFully(receipt);
    return receipt; // The NN must still authenticate MAC,scope and current observation nonce.
  }
}
