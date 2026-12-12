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

import java.io.IOException;
import java.security.MessageDigest;
import java.util.Arrays;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatacenterAsyncAllocationProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/** Bounded canonical allocation reply; DN authentication of the writer MAC is still required. */
public final class DatacenterAsyncAllocation {
  public static final int MAX_BYTES = 1024 * 1024;
  private final DatacenterAsyncAllocationProto value;
  private final DatacenterAsyncPipelineIntent intent;

  public static DatacenterAsyncAllocation create(LocatedBlock located,
      DatacenterAsyncPipelineIntent intent, byte[] grant) throws IOException {
    return new DatacenterAsyncAllocation(DatacenterAsyncAllocationProto.newBuilder()
        .setFormatVersion(1).setLocatedBlock(PBHelperClient.convertLocatedBlock(located))
        .setPipelineIntent(ByteString.copyFrom(intent.toBytes()))
        .setWriteGrant(ByteString.copyFrom(grant)).build());
  }

  private DatacenterAsyncAllocation(DatacenterAsyncAllocationProto proto) throws IOException {
    if (!proto.isInitialized() || proto.getFormatVersion() != 1
        || proto.getSerializedSize() > MAX_BYTES || !proto.getUnknownFields().asMap().isEmpty()
        || !proto.getLocatedBlock().getUnknownFields().asMap().isEmpty()
        || !proto.getLocatedBlock().getB().getUnknownFields().asMap().isEmpty()
        || !proto.getLocatedBlock().getB().getPoolIdBytes().isValidUtf8()) {
      throw new IOException("Unsupported native async allocation envelope");
    }
    intent = DatacenterAsyncPipelineIntent.fromBytes(proto.getPipelineIntent().toByteArray());
    var proof = DatacenterAsyncProof.fromBytes(proto.getWriteGrant().toByteArray()).getClaims();
    var located = PBHelperClient.convertLocatedBlockProto(proto.getLocatedBlock());
    var block = located.getBlock();
    var capacity = intent.getCapacity();
    var nodes = located.getLocations();
    var ids = located.getStorageIDs();
    var types = located.getStorageTypes();
    var token = located.getBlockToken();
    var transport = BlockTokenIdentifier.decodeAsyncTransport(token.getIdentifier());
    if (located.isStriped() || located.isCorrupt() || located.getStartOffset() < 0
        || block.getNumBytes() != 0 || !block.equals(capacity)
        || proof.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT
        || proof.getFileId() != intent.getFileId() || proof.getEpoch() != intent.getAuthorityEpoch()
        || !proof.getBlock().equals(capacity)
        || proof.getBlock().getNumBytes() != capacity.getNumBytes()
        || !proof.getOperation().equals(intent.getStreamId())
        || !MessageDigest.isEqual(proof.getAuthorityDigest(), intent.digest())
        || !MessageDigest.isEqual(proof.getContractDigest(), intent.getContractDigest())
        || !transport.getBlockPoolId().equals(capacity.getBlockPoolId())
        || transport.getBlockId() != capacity.getBlockId()
        || !token.getKind().equals(new BlockTokenIdentifier().getKind())
        || token.getPassword().length == 0 || token.getPassword().length > 1024
        || nodes.length != intent.getMembers().size() || ids == null || types == null
        || ids.length != nodes.length || types.length != nodes.length
        || !Arrays.equals(ids, transport.getStorageIds())) {
      throw new IOException("Async allocation changes pipeline/version/transport scope");
    }
    for (int i = 0; i < nodes.length; i++) {
      var member = intent.getMembers().get(i);
      if (!member.getDatanodeUuid().equals(nodes[i].getDatanodeUuid())
          || !member.getStorageId().equals(ids[i])) {
        throw new IOException("Async allocation changes ordered native storage targets");
      }
    }
    value = proto;
  }

  public LocatedBlock getLocatedBlock() {
    return PBHelperClient.convertLocatedBlockProto(value.getLocatedBlock());
  }
  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }
  public byte[] getGrant() {
    return value.getWriteGrant().toByteArray();
  }
  public byte[] toBytes() {
    return value.toByteArray();
  }
  public static DatacenterAsyncAllocation fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized async allocation");
    }
    var result = new DatacenterAsyncAllocation(DatacenterAsyncAllocationProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, result.toBytes())) {
      throw new IOException("Noncanonical async allocation");
    }
    return result;
  }
}
