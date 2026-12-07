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
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatacenterAsyncPipelineIntentProto;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncReservationProto;
import org.apache.hadoop.util.DataChecksum;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Canonical binding controls; no trusted DN readiness or packet write is injected here. */
public class TestDatacenterAsyncPipelineIntent {
  @Test
  public void testCanonicalIntentBindsOrderedBootsAttemptChecksumAndReservation() throws Exception {
    var contract = DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", 2,
        Collections.singletonList("dc2")), 2,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
    String stream = UUID.randomUUID().toString();
    String attempt = UUID.randomUUID().toString();
    var first = new Member("dn1", "s1", UUID.randomUUID().toString(), "/r1", "dc1");
    var second = new Member("dn2", "s2", UUID.randomUUID().toString(), "/r2", "dc1");
    ExtendedBlock capacity = new ExtendedBlock("BP-intent", 101, 4096, 7);
    byte[] policy = DatacenterAsyncBlockRecord.digest(contract);
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var intent = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream, attempt, policy,
        3, Arrays.asList(first, second), checksum);
    var restored = DatacenterAsyncPipelineIntent.fromBytes(intent.toBytes());
    assertArrayEquals(intent.digest(), restored.digest());
    restored.getCapacity().setNumBytes(1);
    restored.getContractDigest()[0] ^= 1;
    assertEquals(4096, restored.getCapacity().getNumBytes());
    assertArrayEquals(policy, restored.getContractDigest());
    assertThrows(UnsupportedOperationException.class, () -> restored.getMembers().clear());
    var reordered = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream, attempt,
        policy, 3, Arrays.asList(second, first), checksum);
    assertFalse(Arrays.equals(intent.digest(), reordered.digest()));
    var rebooted = new Member("dn1", "s1", UUID.randomUUID().toString(), "/r1", "dc1");
    var newBoot = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream, attempt, policy,
        3, Arrays.asList(rebooted, second), checksum);
    assertFalse(Arrays.equals(intent.digest(), newBoot.digest()));
    var retry = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream,
        UUID.randomUUID().toString(), policy, 3, Arrays.asList(first, second), checksum);
    assertFalse(Arrays.equals(intent.digest(), retry.digest()));
    ExtendedBlock empty = new ExtendedBlock(capacity);
    empty.setNumBytes(0);
    var allocation = new Reservation(contract, 41, empty, 4096, 3, 3, stream, intent);
    assertArrayEquals(intent.toBytes(), Reservation.fromBytes(allocation.toBytes())
        .getPipelineIntent().toBytes());
    var completed = new ExtendedBlock(capacity);
    completed.setNumBytes(1025);
    var identity = new DatacenterAsyncBlockRecord.Identity(41, completed, 3,
        UUID.randomUUID().toString(), policy, new byte[32]);
    var facts = new java.util.ArrayList<DatacenterAsyncBlockRecord.Evidence>();
    for (var member : intent.getMembers()) {
      facts.add(new DatacenterAsyncBlockRecord.Evidence(identity, member.getDatanodeUuid(),
          member.getStorageId(), member.getRack(), member.getDatacenter(), 3, false));
    }
    var sealed = DatacenterAsyncBlockRecord.seal(contract, identity, 3, 1, false, facts)
        .withReservation(allocation).withDurablePrefix(513, new byte[32]);
    var loadedSeal = DatacenterAsyncBlockRecord.fromBytes(sealed.toBytes());
    assertArrayEquals(allocation.toBytes(), loadedSeal.getReservation().toBytes());
    assertArrayEquals(allocation.toBytes(), loadedSeal.advanceAuthority(4).cancel()
        .getReservation().toBytes());
    assertArrayEquals(allocation.toBytes(), loadedSeal.initialSeal().getReservation()
        .toBytes());
    var retryAllocation = new Reservation(contract, 41, empty, 4096, 3, 3, stream, retry);
    assertThrows(IOException.class, () -> loadedSeal.withReservation(retryAllocation));
    var wrongSource = new java.util.ArrayList<>(facts);
    Collections.reverse(wrongSource);
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract, identity,
        3, 1, false, wrongSource).withReservation(allocation));
    var encodedSeal = org.apache.hadoop.hdfs.server.namenode.FsImageProto
        .DatacenterAsyncBlockRecordProto.parseFrom(sealed.toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(encodedSeal
        .toBuilder().setReservation(org.apache.hadoop.thirdparty.protobuf.ByteString
            .copyFrom(retryAllocation.toBytes())).build().toByteArray())
        .withReservation(allocation));
    assertEquals(2, DatacenterAsyncReservationProto.parseFrom(allocation.toBytes())
        .getFormatVersion());
    var legacy = new Reservation(contract, 41, empty, 4096, 3, 3, stream);
    assertEquals(1, DatacenterAsyncReservationProto.parseFrom(legacy.toBytes()).getFormatVersion());
    assertArrayEquals(legacy.toBytes(), Reservation.fromBytes(legacy.toBytes()).toBytes());
    assertThrows(IOException.class, () -> Reservation.fromBytes(DatacenterAsyncReservationProto
        .parseFrom(allocation.toBytes()).toBuilder().setFormatVersion(1).build().toByteArray()));
    assertThrows(IOException.class, () -> new Reservation(contract, 42, empty, 4096, 3, 3,
        stream, intent));
    var remote = new Member("dn2", "s2", second.getBootId(), "/r2", "dc2");
    var wrongDc = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream, attempt,
        policy, 3, Arrays.asList(first, remote), checksum);
    assertThrows(IOException.class, () -> new Reservation(contract, 41, empty, 4096, 3, 3,
        stream, wrongDc));
    var sameRack = new Member("dn2", "s2", second.getBootId(), "/r1", "dc1");
    var wrongRacks = DatacenterAsyncPipelineIntent.create(41, capacity, 3, stream, attempt,
        policy, 3, Arrays.asList(first, sameRack), checksum);
    assertThrows(IOException.class, () -> new Reservation(contract, 41, empty, 4096, 3, 3,
        stream, wrongRacks));
    assertThrows(IOException.class, () -> DatacenterAsyncPipelineIntent.create(41, capacity,
        3, stream, attempt, policy, 3, Arrays.asList(first, first), checksum));
    byte[] encoded = intent.toBytes();
    assertThrows(IOException.class, () -> DatacenterAsyncPipelineIntent.fromBytes(
        Arrays.copyOf(encoded, encoded.length - 1)));
    byte[] duplicate = Arrays.copyOf(encoded, encoded.length + 2);
    duplicate[encoded.length] = 8; // Repeat field1:valid protobuf,noncanonical capability metadata.
    duplicate[encoded.length + 1] = 1;
    assertThrows(IOException.class, () -> DatacenterAsyncPipelineIntent.fromBytes(duplicate));
    assertThrows(IOException.class, () -> DatacenterAsyncPipelineIntent.fromBytes(
        DatacenterAsyncPipelineIntentProto.parseFrom(encoded).toBuilder().setFormatVersion(2)
            .build().toByteArray()));
    assertThrows(IOException.class, () -> new Member("dn", "s", "not-a-boot", "/r", "dc1"));
    assertThrows(IOException.class, () -> DatacenterAsyncPipelineIntent.fromBytes(
        new byte[DatacenterAsyncPipelineIntent.MAX_BYTES + 1]));
  }
}
