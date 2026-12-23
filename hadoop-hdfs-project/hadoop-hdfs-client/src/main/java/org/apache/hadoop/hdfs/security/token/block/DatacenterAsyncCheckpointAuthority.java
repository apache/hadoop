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
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatacenterAsyncCheckpointAuthorityProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/** Bounded NN response; decoding does not independently authenticate its server MAC. */
public final class DatacenterAsyncCheckpointAuthority {
  public static final int MAX_BYTES = 192 * 1024;
  private final DatacenterAsyncCheckpointAuthorityProto value;
  private final DatacenterAsyncPipelineIntent intent;

  public static DatacenterAsyncCheckpointAuthority create(DatacenterAsyncPipelineIntent intent,
      byte[] grant, Token<BlockTokenIdentifier> transport) throws IOException {
    return new DatacenterAsyncCheckpointAuthority(DatacenterAsyncCheckpointAuthorityProto
        .newBuilder()
        .setFormatVersion(1).setPipelineIntent(ByteString.copyFrom(intent.toBytes()))
        .setSourceGrant(ByteString.copyFrom(grant)).setTransport(PBHelperClient.convert(transport))
        .build());
  }

  private DatacenterAsyncCheckpointAuthority(DatacenterAsyncCheckpointAuthorityProto proto)
      throws IOException {
    if (!proto.isInitialized() || proto.getFormatVersion() != 1
        || proto.getSerializedSize() > MAX_BYTES || !proto.getUnknownFields().asMap().isEmpty()
        || !proto.getTransport().getUnknownFields().asMap().isEmpty()
        || !proto.getTransport().getKindBytes().isValidUtf8()
        || !proto.getTransport().getServiceBytes().isValidUtf8()
        || proto.getTransport().getServiceBytes().size() > 1024
        || !proto.getTransport().getKind().equals(new BlockTokenIdentifier().getKind().toString())
        || proto.getTransport().getPassword().isEmpty()
        || proto.getTransport().getPassword().size() > 1024) {
      throw new IOException("Unsupported checkpoint authority envelope");
    }
    intent = DatacenterAsyncPipelineIntent.fromBytes(proto.getPipelineIntent().toByteArray());
    var proof = DatacenterAsyncProof.fromBytes(proto.getSourceGrant().toByteArray()).getClaims();
    var token = BlockTokenIdentifier.decodeAsyncTransport(proto.getTransport().getIdentifier()
        .toByteArray());
    if (proof.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT
        || !MessageDigest.isEqual(proof.getAuthorityDigest(), intent.digest())
        || proof.getFileId() != intent.getFileId()
        || proof.getEpoch() < intent.getAuthorityEpoch()
        || !proof.getOperation().equals(intent.getStreamId())
        || !MessageDigest.isEqual(proof.getContractDigest(), intent.getContractDigest())
        || !proof.getBlock().equals(intent.getCapacity())
        || proof.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
        || proof.getTargets().size() != intent.getMembers().size()
        || !token.getBlockPoolId().equals(intent.getCapacity().getBlockPoolId())
        || token.getBlockId() != intent.getCapacity().getBlockId()
        || !Arrays.equals(token.getStorageIds(), intent.getMembers().stream()
            .map(DatacenterAsyncPipelineIntent.Member::getStorageId).toArray(String[]::new))) {
      throw new IOException("Checkpoint authority changes its pipeline/transport scope");
    }
    for (int i = 0; i < intent.getMembers().size(); i++) {
      var member = intent.getMembers().get(i);
      var target = proof.getTargets().get(i);
      if (!member.getDatanodeUuid().equals(target.getDatanodeUuid())
          || !member.getStorageId().equals(target.getStorageId())) {
        throw new IOException("Checkpoint grant changes ordered target scope");
      }
    }
    value = proto;
  }

  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }
  public byte[] getGrant() {
    return value.getSourceGrant().toByteArray();
  }
  public Token<BlockTokenIdentifier> getTransport() {
    return PBHelperClient.convert(value.getTransport());
  }
  public byte[] toBytes() {
    return value.toByteArray();
  }
  public static DatacenterAsyncCheckpointAuthority fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized checkpoint authority");
    }
    var result = new DatacenterAsyncCheckpointAuthority(
        DatacenterAsyncCheckpointAuthorityProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, result.toBytes())) {
      throw new IOException("Noncanonical checkpoint authority");
    }
    return result;
  }
}
