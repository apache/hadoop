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
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncPrefixRecordProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.util.DataChecksum;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Boundary/identity controls only; synthetic observations are not physical ACK evidence. */
public class TestDatacenterAsyncPrefixRecord {
  @Test
  public void testPartialDurabilityMonotonicityAndStrictCodec() throws Exception {
    var contract = DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", 2,
        Collections.singletonList("dc2")), 2,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
    var capacity = new ExtendedBlock("BP-prefix", 101, 4096, 7);
    String stream = UUID.randomUUID().toString();
    var members = Arrays.asList(
        new Member("dn1", "s1", UUID.randomUUID().toString(), "/r1", "dc1"),
        new Member("dn2", "s2", UUID.randomUUID().toString(), "/r2", "dc1"));
    var intent = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream,
        UUID.randomUUID().toString(), DatacenterAsyncBlockRecord.digest(contract), 3,
        members, DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    var empty = new ExtendedBlock(capacity);
    empty.setNumBytes(0);
    var allocation = new Reservation(contract, 41, empty, 4096, 3, 3, stream, intent);
    byte[] digest = new byte[32];
    digest[0] = 1;
    var builder = DatacenterAsyncPrefixRecordProto.newBuilder().setFormatVersion(1)
        .setReservation(ByteString.copyFrom(allocation.toBytes())).setAuthorityEpoch(3)
        .setBoundaryId(UUID.randomUUID().toString()).setVisibleLength(513).setDurableLength(0)
        .setVisibleDigest(ByteString.copyFrom(digest))
        .setDurableDigest(ByteString.copyFrom(DatacenterAsyncPrefixRecord.emptyDigest()))
        .setSyncRequired(false);
    for (var member : members) {
      builder.addObservations(DatacenterAsyncPrefixRecordProto.Observation.newBuilder()
          .setDatanodeUuid(member.getDatanodeUuid()).setStorageId(member.getStorageId())
          .setNonce(UUID.randomUUID().toString()).setExpiresAt(1).setSynced(false));
    }
    var visible = DatacenterAsyncPrefixRecord.fromProto(builder.build());
    // Expiry1 proves historical replay does not renew or require live credentials.
    assertArrayEquals(visible.toBytes(), DatacenterAsyncPrefixRecord.fromBytes(
        visible.toBytes()).toBytes());
    var syncedBuilder = builder.clone().setBoundaryId(UUID.randomUUID().toString())
        .setDurableLength(513).setDurableDigest(ByteString.copyFrom(digest)).setSyncRequired(true);
    for (int i = 0; i < 2; i++) {
      syncedBuilder.setObservations(i, syncedBuilder.getObservations(i).toBuilder()
          .setSynced(true));
    }
    var synced = DatacenterAsyncPrefixRecord.fromProto(syncedBuilder.build());
    visible.requireSuccessor(synced);
    var partial = syncedBuilder.clone().setBoundaryId(UUID.randomUUID().toString())
        .setAuthorityEpoch(4).setVisibleLength(1025).setSyncRequired(false)
        .setVisibleDigest(ByteString.copyFrom(new byte[32]));
    var extended = DatacenterAsyncPrefixRecord.fromProto(partial.build());
    synced.requireSuccessor(extended);
    assertEquals(513, extended.toProto().getDurableLength());
    assertEquals(4096, extended.getReservation().getMaximumLength());
    assertThrows(IOException.class, () -> extended.requireSuccessor(synced));
    assertThrows(IOException.class, () -> synced.requireSuccessor(visible));
    assertThrows(IOException.class, () -> visible.requireSuccessor(
        DatacenterAsyncPrefixRecord.fromProto(syncedBuilder.clone()
            .setBoundaryId(visible.toProto().getBoundaryId()).build())));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setDurableLength(514).build()));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setSyncRequired(true).build()));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setVisibleLength(4097).build()));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setObservations(1, builder.getObservations(0)).build()));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setAuthorityEpoch(2).build()));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromProto(
        builder.clone().setDurableDigest(ByteString.copyFrom(digest)).build()));
    byte[] duplicate = Arrays.copyOf(visible.toBytes(), visible.toBytes().length + 2);
    duplicate[duplicate.length - 2] = 8;
    duplicate[duplicate.length - 1] = 1;
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromBytes(duplicate));
    assertThrows(IOException.class, () -> DatacenterAsyncPrefixRecord.fromBytes(
        new byte[DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH + 1]));
  }
}
