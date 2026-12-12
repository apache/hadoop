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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
    .DatacenterAsyncDeliveryCommandProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/** Canonical bounded dispatch only. Source and receiver independently authenticate authority. */
public final class DatacenterAsyncDeliveryCommand {
  public static final int MAX_BYTES = 256 * 1024;
  private final DatacenterAsyncDeliveryCommandProto proto;
  private final DatacenterAsyncPipelineIntent source;
  private final DatacenterAsyncDeliveryRequest receiver;

  public static DatacenterAsyncDeliveryCommand create(DatacenterAsyncPipelineIntent source,
      byte[] grant, DatanodeInfo target, DatacenterAsyncDeliveryRequest receiver, long deadline)
      throws IOException {
    var encoded = new ByteArrayOutputStream();
    receiver.writeDelimitedTo(encoded);
    return new DatacenterAsyncDeliveryCommand(DatacenterAsyncDeliveryCommandProto.newBuilder()
        .setProtocolVersion(1).setSourceIntent(ByteString.copyFrom(source.toBytes()))
        .setSourceGrant(ByteString.copyFrom(grant)).setTarget(PBHelperClient.convert(target))
        .setReceiverRequest(ByteString.copyFrom(encoded.toByteArray()))
        .setNotAfterMs(deadline).build());
  }

  private DatacenterAsyncDeliveryCommand(DatacenterAsyncDeliveryCommandProto p) throws IOException {
    if (!p.isInitialized() || p.getProtocolVersion() != 1 || p.getSerializedSize() > MAX_BYTES
        || !p.getUnknownFields().asMap().isEmpty() || p.getNotAfterMs() <= 0
        || !p.getTarget().getUnknownFields().asMap().isEmpty()
        || !p.getTarget().getId().getUnknownFields().asMap().isEmpty()
        || p.getDispatchGrant().size() > DatacenterAsyncProof.MAX_BYTES) {
      throw new IOException("Unsupported native delivery command");
    }
    source = DatacenterAsyncPipelineIntent.fromBytes(p.getSourceIntent().toByteArray());
    var input = new DataInputStream(new ByteArrayInputStream(p.getReceiverRequest().toByteArray()));
    receiver = DatacenterAsyncDeliveryRequest.readDelimitedFrom(input);
    var grant = DatacenterAsyncProof.fromBytes(p.getSourceGrant().toByteArray()).getClaims();
    var target = PBHelperClient.convert(p.getTarget());
    var destination = receiver.getIntent();
    var block = destination.getCapacity();
    var original = source.getCapacity();
    var copy = DatacenterAsyncProof.fromBytes(receiver.getGrant()).getClaims();
    if (input.available() != 0
        || (grant.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT
            && grant.getPurpose() != DatacenterAsyncProof.Purpose.IMPORTED_SEALED_SOURCE_GRANT)
        || (grant.getPurpose() == DatacenterAsyncProof.Purpose.IMPORTED_SEALED_SOURCE_GRANT
            && (copy.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
                || original.getNumBytes() != block.getNumBytes()
                || !Arrays.equals(grant.getContentDigest(), copy.getContentDigest())))
        || !Arrays.equals(grant.getAuthorityDigest(), source.digest())
        || (copy.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
            && copy.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT)
        || copy.getEpoch() != grant.getEpoch() || source.getFileId() != destination.getFileId()
        || !original.getBlockPoolId().equals(block.getBlockPoolId())
        || original.getBlockId() != block.getBlockId()
        || original.getGenerationStamp() != block.getGenerationStamp()
        || original.getNumBytes() < block.getNumBytes()
        || !Arrays.equals(source.getContractDigest(), destination.getContractDigest())
        || !Arrays.equals(source.getChecksum().getHeader(), destination.getChecksum().getHeader())
        || !target.getDatanodeUuid().equals(destination.getMembers().get(0).getDatanodeUuid())
        || target.getXferPort() <= 0 || target.getXferPort() > 65535) {
      throw new IOException("Delivery command changes exact sealed source or target");
    }
    proto = p;
  }

  public DatacenterAsyncPipelineIntent getSource() {
    return source;
  }
  public byte[] getSourceGrant() {
    return proto.getSourceGrant().toByteArray();
  }
  public DatanodeInfo getTarget() {
    return PBHelperClient.convert(proto.getTarget());
  }
  public DatacenterAsyncDeliveryRequest getReceiver() {
    return receiver;
  }
  public long getDeadline() {
    return proto.getNotAfterMs();
  }
  public byte[] getDispatchGrant() throws IOException {
    if (!proto.hasDispatchGrant() || proto.getDispatchGrant().isEmpty()) {
      throw new IOException("Native dispatch requires a signed complete command");
    }
    return proto.getDispatchGrant().toByteArray();
  }
  public byte[] dispatchDigest() throws IOException {
    try {
      return java.security.MessageDigest.getInstance("SHA-256").digest(
          proto.toBuilder().clearDispatchGrant().build().toByteArray());
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IOException(impossible);
    }
  }
  public DatacenterAsyncDeliveryCommand withDispatchGrant(byte[] grant) throws IOException {
    return new DatacenterAsyncDeliveryCommand(proto.toBuilder()
        .setDispatchGrant(ByteString.copyFrom(grant)).build());
  }
  public byte[] toBytes() {
    return proto.toByteArray();
  }
  public static DatacenterAsyncDeliveryCommand fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized native delivery command");
    }
    var result = new DatacenterAsyncDeliveryCommand(
        DatacenterAsyncDeliveryCommandProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, result.toBytes())) {
      throw new IOException("Noncanonical native delivery command");
    }
    return result;
  }
}
