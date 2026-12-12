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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;

/** Durable pre-publication intent; retains original STATE, never READY/map publication/WRITE. */
public final class DatacenterAsyncWriterPublicationIntent {
  public static final int MAX_BYTES = DatacenterAsyncWriterAdoptionOutcome.MAX_BYTES + 128;
  private final DatacenterAsyncWriterAdoptionOutcome migration;
  private final int member;
  private final byte[] state;
  private final byte[] encoded;
  private DatacenterAsyncWriterPublicationIntent(DatacenterAsyncWriterAdoptionOutcome migration,
      int member, byte[] state) throws IOException {
    if (migration == null || member < 0
        || member >= migration.getTarget().getTarget().getPipelineIntent().getMembers().size()
        || state == null || state.length != 32) {
      throw new IOException("Invalid writer publication intent");
    }
    this.migration = migration;
    this.member = member;
    this.state = state.clone();
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435751);
      out.writeInt(1);
      byte[] value = migration.toBytes();
      out.writeInt(value.length);
      out.write(value);
      out.writeInt(member);
      out.write(state);
    }
    bytes.write(DatacenterAsyncWriterInspection.hash(bytes.toByteArray()));
    encoded = bytes.toByteArray();
  }
  public static DatacenterAsyncWriterPublicationIntent create(
      DatacenterAsyncWriterAdoptionOutcome migration, DatacenterAsyncWriterAdoptedState state)
      throws IOException {
    migration.requireMemberState(state);
    var own = state.getPlan().getMarker().getSource();
    var members = migration.getTarget().getTarget().getPipelineIntent().getMembers();
    for (int n = 0; n < members.size(); n++) {
      if (members.get(n).getDatanodeUuid().equals(own.getDatanodeUuid())
          && members.get(n).getStorageId().equals(own.getStorageId())) {
        return new DatacenterAsyncWriterPublicationIntent(migration, n,
            DatacenterAsyncWriterInspection.hash(state.toBytes()));
      }
    }
    throw new IOException("Publication has no matching accepted storage member");
  }
  public void requireState(DatacenterAsyncWriterAdoptedState value) throws IOException {
    migration.requireMemberState(value);
    var own = migration.getTarget().getTarget().getPipelineIntent().getMembers().get(member);
    if (!own.getDatanodeUuid().equals(value.getPlan().getMarker().getSource().getDatanodeUuid())
        || !own.getStorageId().equals(value.getPlan().getMarker().getSource().getStorageId())
        || !Arrays.equals(state, DatacenterAsyncWriterInspection.hash(value.toBytes()))) {
      throw new IOException("Publication intent changed its retained adopted source");
    }
  }
  /** Validate the saved barrier even if adoption has durably advanced before intent refresh. */
  public void requireStateOrForward(DatacenterAsyncWriterAdoptedState current)
      throws IOException {
    var historicalPlan = new DatacenterAsyncWriterAdoptionPlan(migration.getTarget(),
        current.getPlan().getMarker());
    var historical = new DatacenterAsyncWriterAdoptedState(historicalPlan,
        current.getDataLength(), current.getMetadataLength(), current.getDataHash(),
        current.getMetadataHash());
    requireState(historical);
    historical.requireSuccessor(current);
  }

  public DatacenterAsyncWriterAdoptionOutcome getMigration() {
    return migration;
  }
  public byte[] toBytes() {
    return encoded.clone();
  }
  public static DatacenterAsyncWriterPublicationIntent fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length <= 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Missing or oversized writer publication intent");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!Arrays.equals(DatacenterAsyncWriterInspection.hash(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Writer publication intent checksum mismatch");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != 0x44435751 || in.readInt() != 1) {
        throw new IOException("Unsupported writer publication intent");
      }
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncWriterAdoptionOutcome.MAX_BYTES
          || size > in.available()) {
        throw new IOException("Invalid publication migration length");
      }
      byte[] migration = new byte[size];
      in.readFully(migration);
      int member = in.readInt();
      byte[] state = new byte[32];
      in.readFully(state);
      var value = new DatacenterAsyncWriterPublicationIntent(
          DatacenterAsyncWriterAdoptionOutcome.fromBytes(migration), member, state);
      if (in.read() != -1 || !Arrays.equals(bytes, value.toBytes())) {
        throw new IOException("Noncanonical writer publication intent");
      }
      return value;
    }
  }
}
