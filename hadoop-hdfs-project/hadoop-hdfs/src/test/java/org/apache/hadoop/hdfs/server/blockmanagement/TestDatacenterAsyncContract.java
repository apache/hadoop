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
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract.Strategy;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterFilePolicyProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Preparatory format only. No data writes, async ACK or admission claimed. */
public class TestDatacenterAsyncContract {
  private DatacenterFilePolicy placement(int local, String... remote) throws IOException {
    return DatacenterFilePolicy.synchronous("dc1", local, Arrays.asList(remote));
  }

  @Test
  public void testStrategiesAndIndependentHflushSync() throws Exception {
    for (Strategy strategy : Strategy.values()) {
      for (boolean sync : new boolean[]{false, true}) {
        DatacenterAsyncContract value = DatacenterAsyncContract.create(placement(1, "dc2"),
            1, strategy, strategy == Strategy.ROLLOVER ? 8192 : 0, 0, sync);
        DatacenterAsyncContract decoded = DatacenterAsyncContract.fromBytes(value.toBytes());
        assertEquals(value, decoded);
        assertEquals(value.hashCode(), decoded.hashCode());
        assertArrayEquals(value.toBytes(), decoded.toBytes());
        assertEquals(strategy, decoded.getStrategy());
        assertEquals(sync, decoded.isHflushLocalSync());
        assertThrows(UnsupportedOperationException.class,
            () -> decoded.getRemoteDatacenters().clear());
        assertNotEquals(value, DatacenterAsyncContract.create(placement(1, "dc2"),
            1, strategy, value.getRolloverBytes(), 0, !sync));
      }
    }
    DatacenterAsyncContract timeOnly = DatacenterAsyncContract.create(placement(1, "dc2"),
        1, Strategy.ROLLOVER, 0, 1000, false);
    assertEquals(timeOnly, DatacenterAsyncContract.fromBytes(timeOnly.toBytes()));
  }

  @Test
  public void testReplicationAndConfiguredTopologyWithoutRemoteLiveness() throws Exception {
    Map<String, String> racks = new HashMap<>();
    racks.put("/rack1", "dc1");
    racks.put("/rack2", "dc1");
    racks.put("/rack3", "dc2");
    racks.put("/rack4", "dc3");
    DatacenterAsyncContract three = DatacenterAsyncContract.create(placement(1, "dc2", "dc3"),
        1, Strategy.CONFIRMED_PREFIX, 0, 0, false);
    three.validateReplication(3, 1); // RF3=1+1+1 remains supported.
    three.validateTopology(3, racks); // Configured DCs, not remote DN availability.
    DatacenterAsyncContract stronger = DatacenterAsyncContract.create(placement(2, "dc2", "dc3"),
        2, Strategy.CONFIRMED_PREFIX, 0, 0, false);
    assertThrows(IOException.class, () -> stronger.validateReplication(3, 1));
    stronger.validateReplication(4, 2); // Optional RF4=2+1+1.
    stronger.validateTopology(4, racks);
    DatacenterAsyncContract two = DatacenterAsyncContract.create(placement(2, "dc2"),
        2, Strategy.SEAL_ON_FLUSH, 0, 0, false);
    two.validateReplication(3, 1);
    two.validateTopology(3, racks);
    assertThrows(IOException.class, () -> three.validateReplication(3, 2));
    racks.remove("/rack2");
    assertThrows(IOException.class, () -> stronger.validateTopology(4, racks));
    racks.remove("/rack3");
    assertThrows(IOException.class, () -> three.validateTopology(3, racks));
    assertThrows(IOException.class, () -> three.validateTopology(3,
        Collections.singletonMap("/", "dc1")));
  }

  @Test
  public void testNativeV1GoldenAndClosedAdmission() throws Exception {
    byte[] golden = new byte[]{8, 1, 16, 0, 26, 3, 100, 99, 49, 32, 1,
        42, 3, 100, 99, 50};
    assertArrayEquals(golden, placement(1, "dc2").toBytes());
    assertArrayEquals(golden, DatacenterFilePolicy.fromBytes(golden).toBytes());
    byte[] async = DatacenterAsyncContract.create(placement(1, "dc2"),
        1, Strategy.CONFIRMED_PREFIX, 0, 0, false).toBytes();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(async),
        "Runtime inode/profile consumers must continue rejecting async format");
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(golden));
    byte[] smuggled = DatacenterFilePolicyProto.parseFrom(golden).toBuilder()
        .setHflushLocalSync(false).build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(smuggled),
        "New fields cannot be silently dropped by the synchronous v1 consumer");
  }

  @Test
  public void testRequiredUnknownMalformedAndBoundedFormat() throws Exception {
    byte[] full = DatacenterAsyncContract.create(placement(1, "dc2"),
        1, Strategy.CONFIRMED_PREFIX, 0, 0, false).toBytes();
    DatacenterFilePolicyProto parsed = DatacenterFilePolicyProto.parseFrom(full);
    for (DatacenterFilePolicyProto invalid : new DatacenterFilePolicyProto[]{
        parsed.toBuilder().clearLocalRackMinimum().build(),
        parsed.toBuilder().clearDeliveryStrategy().build(),
        parsed.toBuilder().clearRolloverBytes().build(),
        parsed.toBuilder().clearRolloverMillis().build(),
        parsed.toBuilder().clearHflushLocalSync().build(),
        parsed.toBuilder().setFormatVersion(3).build(),
        parsed.toBuilder().setPrimaryDatacenterBytes(ByteString.copyFrom(
            new byte[]{(byte) 0xff})).build()}) {
      assertThrows(IOException.class,
          () -> DatacenterAsyncContract.fromBytes(invalid.toByteArray()));
    }
    byte[] extra = Arrays.copyOf(full, full.length + 2);
    extra[full.length] = 0x78;
    extra[full.length + 1] = 1;
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(extra));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(null));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(new byte[0]));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(
        Arrays.copyOf(full, full.length - 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.fromBytes(
        new byte[DatacenterFilePolicy.MAX_ENCODED_LENGTH + 1]));
  }

  @Test
  public void testConflictingStrategiesAndLocalRackFloorsRefused() throws Exception {
    DatacenterFilePolicy shape = placement(1, "dc2");
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        2, Strategy.CONFIRMED_PREFIX, 0, 0, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        0, Strategy.CONFIRMED_PREFIX, 0, 0, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        1, null, 0, 0, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        1, Strategy.ROLLOVER, 0, 0, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        1, Strategy.CONFIRMED_PREFIX, 1, 0, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        1, Strategy.SEAL_ON_FLUSH, 0, 1, false));
    assertThrows(IOException.class, () -> DatacenterAsyncContract.create(shape,
        1, Strategy.ROLLOVER, -1, 1, false));
  }
}
