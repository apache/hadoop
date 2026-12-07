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
import java.io.IOException;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpDatacenterAsyncWriteBlockProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.StorageTypeProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.thirdparty.protobuf.CodedInputStream;
import org.apache.hadoop.thirdparty.protobuf.Message;

/** Bounded packet-write header; DataNode performs authorization and storage admission. */
@InterfaceAudience.Private
public final class DatacenterAsyncWriteRequest {
  public static final int MAX_HEADER_BYTES = 1024 * 1024;
  private final OpDatacenterAsyncWriteBlockProto proto;
  private final DatacenterAsyncPipelineIntent intent;

  public static DatacenterAsyncWriteRequest create(OpWriteBlockProto write,
      DatacenterAsyncPipelineIntent intent, byte[] grant, String receiver) throws IOException {
    if (write == null || intent == null || grant == null || receiver == null) {
      throw new IOException("Missing async packet-write header inputs");
    }
    return new DatacenterAsyncWriteRequest(OpDatacenterAsyncWriteBlockProto.newBuilder()
        .setProtocolVersion(1).setWrite(write)
        .setPipelineIntent(ByteString.copyFrom(intent.toBytes()))
        .setWriteGrant(ByteString.copyFrom(grant)).setReceiverDatanodeUuid(receiver).build());
  }

  public static DatacenterAsyncWriteRequest resume(OpWriteBlockProto write,
      DatacenterAsyncPipelineIntent intent, byte[] grant, String receiver,
      List<byte[]> downstreamGrants) throws IOException {
    if (write == null || intent == null || receiver == null || downstreamGrants == null
        || !isBoundedGrant(grant) || downstreamGrants.size() >= DatacenterAsyncProof.MAX_TARGETS
        || downstreamGrants.stream().anyMatch(bytes -> !isBoundedGrant(bytes))) {
      throw new IOException("Invalid async resume header inputs");
    }
    var builder = OpDatacenterAsyncWriteBlockProto.newBuilder().setProtocolVersion(2)
        .setWrite(write).setPipelineIntent(ByteString.copyFrom(intent.toBytes()))
        .setWriteGrant(ByteString.copyFrom(grant)).setReceiverDatanodeUuid(receiver);
    for (byte[] next : downstreamGrants) {
      builder.addDownstreamResumeGrants(ByteString.copyFrom(next));
    }
    return new DatacenterAsyncWriteRequest(builder.build());
  }

  private static boolean isBoundedGrant(byte[] bytes) {
    return bytes != null && bytes.length != 0 && bytes.length <= DatacenterAsyncProof.MAX_BYTES;
  }

  private DatacenterAsyncWriteRequest(OpDatacenterAsyncWriteBlockProto value) throws IOException {
    noUnknown(value);
    boolean resume = value.getProtocolVersion() == 2;
    if ((!resume && value.getProtocolVersion() != 1)
        || value.getSerializedSize() > MAX_HEADER_BYTES
        || (!resume && value.getDownstreamResumeGrantsCount() != 0)
        || value.getDownstreamResumeGrantsCount() >= DatacenterAsyncProof.MAX_TARGETS
        || value.getPipelineIntent().isEmpty()
        || value.getPipelineIntent().size() > DatacenterAsyncPipelineIntent.MAX_BYTES
        || value.getWriteGrant().isEmpty()
        || value.getWriteGrant().size() > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Unsupported async packet-write version/size");
    }
    text(value.getReceiverDatanodeUuidBytes());
    intent = DatacenterAsyncPipelineIntent.fromBytes(value.getPipelineIntent().toByteArray());
    var claim = DatacenterAsyncProof.fromBytes(value.getWriteGrant().toByteArray()).getClaims();
    if (!resume && (claim.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT
        || !MessageDigest.isEqual(claim.getAuthorityDigest(), intent.digest()))) {
      throw new IOException("Packet write requires a boot/attempt-bound writer capability");
    }
    var write = value.getWrite();
    var client = write.getHeader();
    var base = client.getBaseHeader();
    noUnknown(write, client, base, base.getBlock(), write.getRequestedChecksum(),
        write.getCachingStrategy(), base.getToken(), base.getTraceInfo());
    text(client.getClientNameBytes());
    text(write.getStorageIdBytes());
    verifyStage(write, resume);
    if (write.hasSource() || write.getAllowLazyPersist() || write.getPinning()
        || write.getLatestGenerationStamp() != 0
        || write.getPipelineSize() != intent.getMembers().size()
        || write.getTargetsCount() >= intent.getMembers().size()
        || write.getTargetStorageIdsCount() != write.getTargetsCount()
        || write.getTargetStorageTypesCount() != write.getTargetsCount()
        || (write.getTargetPinningsCount() != 0
            && write.getTargetPinningsCount() != write.getTargetsCount())
        || write.getTargetPinningsList().contains(true)
        || write.getStorageType() == StorageTypeProto.RAM_DISK
        || write.getStorageType() == StorageTypeProto.PROVIDED
        || base.getTraceInfo().getSpanContext().size() > 4096) {
      throw new IOException("Unsupported async pipeline flags/targets");
    }
    var block = PBHelperClient.convert(base.getBlock());
    var capacity = intent.getCapacity();
    if (!capacity.getBlockPoolId().equals(block.getBlockPoolId())
        || capacity.getBlockId() != block.getBlockId()
        || capacity.getGenerationStamp() != block.getGenerationStamp()) {
      throw new IOException("Native packet header changes the intended block version");
    }
    var checksum = DataTransferProtoUtil.fromProto(write.getRequestedChecksum());
    if (checksum.getChecksumType() != intent.getChecksum().getChecksumType()
        || checksum.getBytesPerChecksum() != intent.getChecksum().getBytesPerChecksum()) {
      throw new IOException("Native packet checksum changes its immutable intent");
    }
    int receiver = -1;
    for (int i = 0; i < intent.getMembers().size(); i++) {
      if (intent.getMembers().get(i).getDatanodeUuid().equals(value.getReceiverDatanodeUuid())) {
        receiver = i;
      }
    }
    if (receiver < 0
        || !intent.getMembers().get(receiver).getStorageId().equals(write.getStorageId())
        || write.getTargetsCount() != intent.getMembers().size() - receiver - 1) {
      throw new IOException("Packet receiver/storage/downstream suffix changes its intent");
    }
    for (int i = 0; i < write.getTargetsCount(); i++) {
      var node = write.getTargets(i);
      var target = intent.getMembers().get(receiver + i + 1);
      noUnknown(node, node.getId());
      text(node.getId().getDatanodeUuidBytes());
      text(node.getId().getHostNameBytes());
      text(node.getId().getIpAddrBytes());
      text(write.getTargetStorageIdsBytes(i));
      if (!node.getId().getDatanodeUuid().equals(target.getDatanodeUuid())
          || !write.getTargetStorageIds(i).equals(target.getStorageId())
          || write.getTargetStorageTypes(i) == StorageTypeProto.RAM_DISK
          || write.getTargetStorageTypes(i) == StorageTypeProto.PROVIDED) {
        throw new IOException("Packet downstream target/order differs from intent");
      }
    }
    if (resume) {
      verifyResumeClaims(value, claim, receiver);
    }
    var credential = base.getToken();
    if (!base.hasToken() || !credential.getKindBytes().isValidUtf8()
        || !credential.getServiceBytes().isValidUtf8() || credential.getServiceBytes().size() > 1024
        || !credential.getKind().equals(new BlockTokenIdentifier().getKind().toString())
        || credential.getPassword().isEmpty() || credential.getPassword().size() > 1024) {
      throw new IOException("Invalid async transport credential envelope");
    }
    var id = BlockTokenIdentifier.decodeAsyncTransport(credential.getIdentifier().toByteArray());
    if (!block.getBlockPoolId().equals(id.getBlockPoolId()) || block.getBlockId() != id.getBlockId()
        || !Arrays.asList(id.getStorageIds()).contains(write.getStorageId())) {
      throw new IOException("Transport credential scope differs from packet header");
    }
    proto = value;
  }

  private void verifyStage(OpWriteBlockProto write, boolean resume) throws IOException {
    long offset = write.getMinBytesRcvd();
    var stage = resume
        ? OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_STREAMING_RECOVERY
        : OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_CREATE;
    if (write.getStage() != stage || write.getMaxBytesRcvd() != offset
        || write.getHeader().getBaseHeader().getBlock().getNumBytes() != offset
        || (resume ? offset < 0 || offset > intent.getCapacity().getNumBytes() : offset != 0)) {
      throw new IOException("Async packet stage and starting length disagree");
    }
  }

  private void verifyResumeClaims(OpDatacenterAsyncWriteBlockProto value,
      DatacenterAsyncProof.Claims head, int receiver) throws IOException {
    int count = value.getDownstreamResumeGrantsCount();
    if (count != value.getWrite().getTargetsCount()) {
      throw new IOException("Resume grants must cover the exact downstream suffix");
    }
    verifyResumeClaim(head, receiver);
    for (int i = 0; i < count; i++) {
      ByteString grant = value.getDownstreamResumeGrants(i);
      if (grant.isEmpty() || grant.size() > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid downstream resume grant size");
      }
      var claim = DatacenterAsyncProof.fromBytes(grant.toByteArray()).getClaims();
      verifyResumeClaim(claim, receiver + i + 1);
      if (claim.getSync() != head.getSync()) {
        throw new IOException("Downstream resume changes the sync policy");
      }
    }
  }

  private void verifyResumeClaim(DatacenterAsyncProof.Claims claim, int index) throws IOException {
    var member = intent.getMembers().get(index);
    if (claim.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT
        || !MessageDigest.isEqual(claim.getAuthorityDigest(), intent.digest())
        || claim.getTargets().size() != 1
        || !claim.getTargets().get(0).getDatanodeUuid().equals(member.getDatanodeUuid())
        || !claim.getTargets().get(0).getStorageId().equals(member.getStorageId())) {
      throw new IOException("Resume grant scope differs from its intended pipeline member");
    }
  }

  private static void text(ByteString value) throws IOException {
    if (value.isEmpty() || value.size() > 256 || !value.isValidUtf8()) {
      throw new IOException("Invalid bounded async packet-header text");
    }
  }
  private static void noUnknown(Message... values) throws IOException {
    for (Message value : values) {
      if (!value.getUnknownFields().asMap().isEmpty()) {
        throw new IOException("Unknown fields in async packet-write header");
      }
    }
  }
  public DatacenterAsyncPipelineIntent getIntent() {
    return intent;
  }
  public OpWriteBlockProto getWrite() {
    return proto.getWrite();
  }
  public String getReceiverUuid() {
    return proto.getReceiverDatanodeUuid();
  }
  public byte[] getGrant() {
    return proto.getWriteGrant().toByteArray();
  }
  public List<byte[]> getResumeGrants() throws IOException {
    if (!isResume()) {
      throw new IOException("No resume grants on a fresh writer");
    }
    var grants = new java.util.ArrayList<byte[]>(proto.getDownstreamResumeGrantsCount() + 1);
    grants.add(getGrant());
    for (var next : proto.getDownstreamResumeGrantsList()) {
      grants.add(next.toByteArray());
    }
    return List.copyOf(grants);
  }

  public boolean isResume() {
    return proto.getProtocolVersion() == 2;
  }

  public long getResumeOffset() {
    return proto.getWrite().getMinBytesRcvd();
  }

  public DatacenterAsyncWriteRequest forwardTo(OpWriteBlockProto write, String receiver)
      throws IOException {
    if (proto.getWrite().getTargetsCount() == 0
        || !proto.getWrite().getTargets(0).getId().getDatanodeUuid().equals(receiver)) {
      throw new IOException("Async write must forward to the next member of the pipeline");
    }
    if (!isResume()) {
      return create(write, intent, getGrant(), receiver);
    }
    if (write == null || write.getMinBytesRcvd() != getResumeOffset()) {
      throw new IOException("Forwarded resume changes the starting position");
    }
    var downstream = proto.getDownstreamResumeGrantsList();
    return resume(write, intent, downstream.get(0).toByteArray(), receiver,
        downstream.subList(1, downstream.size()).stream().map(ByteString::toByteArray)
            .collect(java.util.stream.Collectors.toList()));
  }

  public void writeDelimitedTo(OutputStream out) throws IOException {
    proto.writeDelimitedTo(out);
  }
  public static DatacenterAsyncWriteRequest readDelimitedFrom(DataInputStream in)
      throws IOException {
    int first = in.read();
    if (first < 0) {
      throw new IOException("Missing async packet-write frame");
    }
    int length = CodedInputStream.readRawVarint32(first, in);
    if (length <= 0 || length > MAX_HEADER_BYTES) {
      throw new IOException("Async packet-write frame exceeds bounded header");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    var proto = OpDatacenterAsyncWriteBlockProto.parseFrom(bytes);
    if (!Arrays.equals(bytes, proto.toByteArray())) {
      throw new IOException("Noncanonical async packet-write frame");
    }
    return new DatacenterAsyncWriteRequest(proto);
  }
}
