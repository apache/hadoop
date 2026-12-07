/*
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto;

/** Durable reclamation barrier only. No DN deletion authority or physical state attestation. */
public final class DatacenterAsyncRetirementReservation {
  private static final int MAGIC = 0x44415252;
  private final DatacenterAsyncBlockRecord source;
  private final long epoch;
  private final String operation;
  private final List<Member> members;

  public DatacenterAsyncRetirementReservation(DatacenterAsyncBlockRecord source, long epoch,
      String operation, List<Member> members) throws IOException {
    if (source == null || source.isCancelled() || source.getReservation() == null
        || source.getReservation().getPipelineIntent() == null
        || epoch <= 0 || epoch < source.getAuthorityEpoch() || members == null
        || members.size() <= source.getReplication()
        || members.size() > DatacenterAsyncProof.MAX_TARGETS) {
      throw new IOException("Invalid retirement reservation scope/member count");
    }
    try {
      if (operation == null || !UUID.fromString(operation).toString().equals(operation)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid retirement operation UUID", invalid);
    }
    var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(source.toBytes());
    var facts = new ArrayList<>(value.getLocalList());
    facts.addAll(value.getDeliveredList());
    var seen = new HashSet<String>();
    for (var member : members) {
      if (member == null || !seen.add(member.getDatanodeUuid()) || facts.stream().noneMatch(f ->
          f.getDatanodeUuid().equals(member.getDatanodeUuid())
              && f.getStorageId().equals(member.getStorageId()))) {
        throw new IOException("Retirement member is duplicate or absent from sealed facts");
      }
    }
    var contract = source.getContract();
    var sites = new java.util.HashMap<String, Integer>();
    var racks = new HashSet<String>();
    var mapping = new java.util.HashMap<String, String>();
    for (int i = 0; i < members.size(); i++) {
      var member = members.get(i);
      String dc = member.getDatacenter();
      String old = mapping.putIfAbsent(member.getRack(), dc);
      if ((old != null && !old.equals(dc)) || (!dc.equals(contract.getPrimaryDatacenter())
          && !contract.getRemoteDatacenters().contains(dc))) {
        throw new IOException("Invalid retirement rack/site snapshot");
      }
      if (i > 0) {
        sites.merge(dc, 1, Integer::sum);
        if (dc.equals(contract.getPrimaryDatacenter())) {
          racks.add(member.getRack());
        }
      }
    }
    if (sites.getOrDefault(contract.getPrimaryDatacenter(), 0) < contract.getLocalMinimum()
        || racks.size() < contract.getLocalRackMinimum()
        || contract.getRemoteDatacenters().stream().anyMatch(dc -> sites.getOrDefault(dc, 0) < 1)) {
      throw new IOException("Retirement survivors violate datacenter/rack minima");
    }
    this.source = source;
    this.epoch = epoch;
    this.operation = operation;
    this.members = Collections.unmodifiableList(new ArrayList<>(members));
  }

  public DatacenterAsyncBlockRecord getSource() {
    return source;
  }

  public long getEpoch() {
    return epoch;
  }

  public String getOperationId() {
    return operation;
  }

  /** Target first, followed by distinct survivors. */
  public List<Member> getMembers() {
    return members;
  }

  public byte[] toBytes() throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(MAGIC);
      out.writeInt(1);
      out.writeLong(epoch);
      out.writeUTF(operation);
      byte[] record = source.toBytes();
      out.writeInt(record.length);
      out.write(record);
      out.writeInt(members.size());
      for (var member : members) {
        out.writeUTF(member.getDatanodeUuid());
        out.writeUTF(member.getStorageId());
        out.writeUTF(member.getBootId());
        out.writeUTF(member.getRack());
        out.writeUTF(member.getDatacenter());
      }
    }
    if (bytes.size() > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized retirement reservation");
    }
    return bytes.toByteArray();
  }

  public static DatacenterAsyncRetirementReservation fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized retirement reservation");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (in.readInt() != MAGIC || in.readInt() != 1) {
        throw new IOException("Unknown retirement reservation format");
      }
      long epoch = in.readLong();
      String operation = in.readUTF();
      int length = in.readInt();
      if (length <= 0 || length > in.available()) {
        throw new IOException("Invalid retirement source length");
      }
      byte[] record = new byte[length];
      in.readFully(record);
      int count = in.readInt();
      if (count < 2 || count > DatacenterAsyncProof.MAX_TARGETS) {
        throw new IOException("Invalid retirement member count");
      }
      var members = new ArrayList<Member>();
      for (int i = 0; i < count; i++) {
        members.add(new Member(in.readUTF(), in.readUTF(), in.readUTF(),
            in.readUTF(), in.readUTF()));
      }
      var result = new DatacenterAsyncRetirementReservation(
          DatacenterAsyncBlockRecord.fromBytes(record), epoch, operation, members);
      if (in.read() != -1 || !Arrays.equals(bytes, result.toBytes())) {
        throw new IOException("Trailing or noncanonical retirement reservation");
      }
      return result;
    }
  }
}
