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
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatacenterAsyncPipelineIntentProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatacenterAsyncPipelineMemberProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.util.DataChecksum;

/** Immutable pipeline proposal,NOT a MAC-verified capability or proof of native registration. */
@InterfaceAudience.Private
public final class DatacenterAsyncPipelineIntent {
  public static final int MAX_BYTES = 64 * 1024;

  public static final class Member {
    private final DatacenterAsyncPipelineMemberProto proto;
    public Member(String dn, String storage, String boot, String rack, String dc)
        throws IOException {
      this(memberProto(dn, storage, boot, rack, dc));
    }
    private static DatacenterAsyncPipelineMemberProto memberProto(String dn, String storage,
        String boot, String rack, String dc) throws IOException {
      DatacenterAsyncProof.requireText(dn);
      DatacenterAsyncProof.requireText(storage);
      DatacenterAsyncProof.requireText(rack);
      DatacenterAsyncProof.requireText(dc);
      requireUuid(boot);
      return DatacenterAsyncPipelineMemberProto.newBuilder()
          .setDatanodeUuid(dn).setStorageId(storage)
          .setBootId(boot).setRack(rack).setDatacenter(dc).build();
    }
    private Member(DatacenterAsyncPipelineMemberProto value) throws IOException {
      if (!value.getUnknownFields().asMap().isEmpty()
          || !value.getDatanodeUuidBytes().isValidUtf8()
          || !value.getStorageIdBytes().isValidUtf8() || !value.getBootIdBytes().isValidUtf8()
          || !value.getRackBytes().isValidUtf8() || !value.getDatacenterBytes().isValidUtf8()) {
        throw new IOException("Unsupported pipeline member encoding");
      }
      DatacenterAsyncProof.requireText(value.getDatanodeUuid());
      DatacenterAsyncProof.requireText(value.getStorageId());
      DatacenterAsyncProof.requireText(value.getRack());
      DatacenterAsyncProof.requireText(value.getDatacenter());
      requireUuid(value.getBootId());
      String rack = value.getRack();
      if (!rack.startsWith("/") || rack.length() == 1 || rack.endsWith("/")
          || rack.contains("//") || !rack.equals(rack.trim())) {
        throw new IOException("Noncanonical pipeline member rack");
      }
      proto = value;
    }
    public String getDatanodeUuid() {
      return proto.getDatanodeUuid();
    }
    public String getStorageId() {
      return proto.getStorageId();
    }
    public String getBootId() {
      return proto.getBootId();
    }
    public String getRack() {
      return proto.getRack();
    }
    public String getDatacenter() {
      return proto.getDatacenter();
    }
  }

  private final DatacenterAsyncPipelineIntentProto proto;
  private final List<Member> members;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public static DatacenterAsyncPipelineIntent create(long fileId, ExtendedBlock capacity,
      long epoch, String stream, String attempt, byte[] contractDigest, int replication,
      List<Member> members, DataChecksum checksum) throws IOException {
    if (capacity == null || checksum == null || contractDigest == null || members == null) {
      throw new IOException("Missing pipeline intent inputs");
    }
    requireUuid(stream);
    requireUuid(attempt);
    DatacenterAsyncProof.requireText(capacity.getBlockPoolId());
    var builder = DatacenterAsyncPipelineIntentProto.newBuilder().setFormatVersion(1)
        .setFileId(fileId).setCapacity(PBHelperClient.convert(capacity)).setAuthorityEpoch(epoch)
        .setStreamId(stream).setAttemptId(attempt)
        .setContractDigest(ByteString.copyFrom(contractDigest))
        .setReplication(replication).setChecksumType(checksum.getChecksumType().id)
        .setBytesPerChecksum(checksum.getBytesPerChecksum());
    for (Member member : members) {
      if (member == null) {
        throw new IOException("Missing pipeline member");
      }
      builder.addMembers(member.proto);
    }
    return new DatacenterAsyncPipelineIntent(builder.build());
  }

  private DatacenterAsyncPipelineIntent(DatacenterAsyncPipelineIntentProto value)
      throws IOException {
    if (value.getFormatVersion() != 1 || !value.getUnknownFields().asMap().isEmpty()
        || !value.getCapacity().getUnknownFields().asMap().isEmpty()
        || !value.getCapacity().getPoolIdBytes().isValidUtf8()
        || !value.getStreamIdBytes().isValidUtf8() || !value.getAttemptIdBytes().isValidUtf8()
        || value.getFileId() <= 0 || value.getAuthorityEpoch() <= 0
        || value.getCapacity().getBlockId() == 0 || value.getCapacity().getGenerationStamp() <= 0
        || value.getCapacity().getNumBytes() <= 0 || value.getContractDigest().size() != 32
        || value.getMembersCount() == 0
        || value.getMembersCount() > DatacenterAsyncProof.MAX_TARGETS
        || value.getReplication() < value.getMembersCount() || value.getReplication() > 32767
        || (value.getChecksumType() != DataChecksum.Type.CRC32.id
            && value.getChecksumType() != DataChecksum.Type.CRC32C.id)
        || value.getBytesPerChecksum() <= 0 || value.getBytesPerChecksum() > 1024 * 1024
        || value.getSerializedSize() > MAX_BYTES) {
      throw new IOException("Invalid pipeline intent shape/version");
    }
    DatacenterAsyncProof.requireText(value.getCapacity().getPoolId());
    requireUuid(value.getStreamId());
    requireUuid(value.getAttemptId());
    Set<String> nodes = new HashSet<>();
    List<Member> copy = new ArrayList<>();
    for (DatacenterAsyncPipelineMemberProto member : value.getMembersList()) {
      Member next = new Member(member);
      if (!nodes.add(next.getDatanodeUuid())) {
        throw new IOException("Duplicate pipeline participant");
      }
      copy.add(next);
    }
    proto = value;
    members = Collections.unmodifiableList(copy);
  }

  private static void requireUuid(String value) throws IOException {
    try {
      if (value == null || !UUID.fromString(value).toString().equals(value)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Noncanonical pipeline UUID", invalid);
    }
  }

  public long getFileId() {
    return proto.getFileId();
  }
  public ExtendedBlock getCapacity() {
    return PBHelperClient.convert(proto.getCapacity());
  }
  public long getAuthorityEpoch() {
    return proto.getAuthorityEpoch();
  }
  public String getStreamId() {
    return proto.getStreamId();
  }
  public String getAttemptId() {
    return proto.getAttemptId();
  }
  public byte[] getContractDigest() {
    return proto.getContractDigest().toByteArray();
  }
  public int getReplication() {
    return proto.getReplication();
  }
  public List<Member> getMembers() {
    return members;
  }
  public DataChecksum getChecksum() {
    return DataChecksum.newDataChecksum(DataChecksum.Type.valueOf(proto.getChecksumType()),
        proto.getBytesPerChecksum());
  }
  public byte[] toBytes() {
    return proto.toByteArray();
  }
  public byte[] digest() throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(toBytes());
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException("SHA-256 unavailable", impossible);
    }
  }
  public static DatacenterAsyncPipelineIntent fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized pipeline intent");
    }
    DatacenterAsyncPipelineIntent result = new DatacenterAsyncPipelineIntent(
        DatacenterAsyncPipelineIntentProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, result.toBytes())) {
      throw new IOException("Noncanonical pipeline intent frame");
    }
    return result;
  }
}
