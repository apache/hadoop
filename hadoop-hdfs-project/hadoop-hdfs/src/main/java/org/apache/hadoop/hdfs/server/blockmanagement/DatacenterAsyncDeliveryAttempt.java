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

import java.io.IOException;
import java.security.MessageDigest;
import java.util.Arrays;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncDeliveryAttemptProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/** Persistent copy proposal. Decoding/replaying it grants no DN write or publication authority. */
public final class DatacenterAsyncDeliveryAttempt {
  private final DatacenterAsyncDeliveryAttemptProto value;
  private final DatacenterAsyncPrefixRecord prefix;
  private final DatacenterAsyncBlockRecord seal;
  private final DatacenterAsyncPipelineIntent target;

  public static DatacenterAsyncDeliveryAttempt create(DatacenterAsyncPrefixRecord prefix,
      DatacenterAsyncBlockRecord seal, DatacenterAsyncPipelineIntent target) throws IOException {
    if (target == null) {
      throw new IOException("Missing delivery target intent");
    }
    var builder = DatacenterAsyncDeliveryAttemptProto.newBuilder().setFormatVersion(1)
        .setTargetIntent(ByteString.copyFrom(target.toBytes()));
    if (prefix != null) {
      builder.setPrefix(ByteString.copyFrom(prefix.toBytes()));
    }
    if (seal != null) {
      builder.setSeal(ByteString.copyFrom(seal.toBytes()));
    }
    return new DatacenterAsyncDeliveryAttempt(builder.build());
  }

  private DatacenterAsyncDeliveryAttempt(DatacenterAsyncDeliveryAttemptProto proto)
      throws IOException {
    if (!proto.isInitialized() || proto.getFormatVersion() != 1
        || !proto.getUnknownFields().asMap().isEmpty() || proto.hasPrefix() == proto.hasSeal()
        || proto.getSerializedSize() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Unsupported native async delivery attempt");
    }
    prefix = proto.hasPrefix() ? DatacenterAsyncPrefixRecord.fromBytes(proto.getPrefix()
        .toByteArray()) : null;
    seal = proto.hasSeal() ? DatacenterAsyncBlockRecord.fromBytes(proto.getSeal().toByteArray())
        : null;
    target = DatacenterAsyncPipelineIntent.fromBytes(proto.getTargetIntent().toByteArray());
    var allocation = getReservation();
    if (allocation == null || allocation.getPipelineIntent() == null
        || (seal != null && seal.isCancelled()) || target.getMembers().size() != 1
        || target.getFileId() != allocation.getFileId()
        || target.getAuthorityEpoch() < allocation.getAuthorityEpoch()
        || target.getAuthorityEpoch() < (prefix == null ? seal.getAuthorityEpoch()
            : prefix.toProto().getAuthorityEpoch())
        || target.getReplication() != allocation.getReplication()
        || !target.getCapacity().equals(getBlock())
        || target.getCapacity().getNumBytes() != getBlock().getNumBytes()
        || !MessageDigest.isEqual(target.getContractDigest(),
            allocation.getPipelineIntent().getContractDigest())
        || !Arrays.equals(target.getChecksum().getHeader(),
            allocation.getPipelineIntent().getChecksum().getHeader())
        || (!allocation.getContract().getRemoteDatacenters().contains(
            target.getMembers().get(0).getDatacenter())
            && (seal == null || !allocation.getContract().getPrimaryDatacenter().equals(
                target.getMembers().get(0).getDatacenter())))) {
      throw new IOException("Delivery target changes confirmed source scope or allowed copy site");
    }
    for (var member : allocation.getPipelineIntent().getMembers()) {
      if (member.getDatanodeUuid().equals(target.getMembers().get(0).getDatanodeUuid())
          && (seal == null || member.getBootId().equals(target.getMembers().get(0).getBootId()))) {
        throw new IOException(
            "Original member repair requires a sealed block and a new boot");
      }
    }
    value = proto;
  }

  public Reservation getReservation() {
    return prefix == null ? seal.getReservation() : prefix.getReservation();
  }
  public ExtendedBlock getBlock() {
    if (seal != null) {
      return seal.getIdentity().getBlock();
    }
    var block = prefix.getReservation().getAllocatedBlock();
    block.setNumBytes(prefix.toProto().getVisibleLength());
    return block;
  }
  public byte[] getDigest() {
    return seal == null ? prefix.toProto().getVisibleDigest().toByteArray()
        : seal.getIdentity().getChecksumDigest();
  }
  public long getDurableLength() {
    return seal == null ? prefix.toProto().getDurableLength() : seal.getDurablePrefix();
  }
  public long getAuthorityEpoch() {
    return target.getAuthorityEpoch();
  }
  public DatacenterAsyncPipelineIntent getTargetIntent() {
    return target;
  }
  public boolean isSealedSource() {
    return seal != null;
  }

  /** A historical cut may lag a growing source, but may never exceed or change it. */
  public void requireCoveredBy(DatacenterAsyncPrefixRecord currentPrefix,
      DatacenterAsyncBlockRecord currentSeal) throws IOException {
    Reservation current = currentSeal == null ? currentPrefix == null ? null
        : currentPrefix.getReservation() : currentSeal.getReservation();
    if (current == null || (currentSeal != null && currentSeal.isCancelled())
        || !Arrays.equals(getReservation().toBytes(), current.toBytes())) {
      throw new IOException("Delivery lost its exact native source allocation");
    }
    long visible = currentSeal == null ? currentPrefix.toProto().getVisibleLength()
        : currentSeal.getIdentity().getBlock().getNumBytes();
    long durable = currentSeal == null ? currentPrefix.toProto().getDurableLength()
        : currentSeal.getDurablePrefix();
    byte[] hash = currentSeal == null ? currentPrefix.toProto().getVisibleDigest().toByteArray()
        : currentSeal.getIdentity().getChecksumDigest();
    if ((seal != null && (currentSeal == null || !seal.getIdentity().same(
        currentSeal.getIdentity()))) || visible < getBlock().getNumBytes()
        || durable < getDurableLength() || (visible == getBlock().getNumBytes()
            && !MessageDigest.isEqual(hash, getDigest()))) {
      throw new IOException("Delivery changes its confirmed native source cut");
    }
  }

  /** The old attempt is fenced by the native slot update, not silently reused as authority. */
  public void requireReplacementOf(DatacenterAsyncDeliveryAttempt old) throws IOException {
    if (old == null || getAuthorityEpoch() < old.getAuthorityEpoch()
        || !Arrays.equals(getReservation().toBytes(), old.getReservation().toBytes())
        || !target.getMembers().get(0).getDatacenter().equals(
            old.target.getMembers().get(0).getDatacenter())) {
      throw new IOException("Delivery rebase changes original allocation/site or regresses epoch");
    }
    old.requireCoveredBy(prefix, seal);
  }

  public byte[] toBytes() {
    return value.toByteArray();
  }
  public static DatacenterAsyncDeliveryAttempt fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0
        || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized delivery attempt");
    }
    var decoded = new DatacenterAsyncDeliveryAttempt(
        DatacenterAsyncDeliveryAttemptProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, decoded.toBytes())) {
      throw new IOException("Noncanonical delivery attempt");
    }
    return decoded;
  }
}
