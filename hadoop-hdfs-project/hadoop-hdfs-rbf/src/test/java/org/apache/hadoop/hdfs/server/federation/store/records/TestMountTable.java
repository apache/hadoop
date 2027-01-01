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
package org.apache.hadoop.hdfs.server.federation.store.records;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.federation.protocol.proto.HdfsServerFederationProtos.MountTableRecordProto;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.QuotaUsageProto;
import org.apache.hadoop.hdfs.server.federation.resolver.RemoteLocation;
import org.apache.hadoop.hdfs.server.federation.resolver.order.DestinationOrder;
import org.apache.hadoop.hdfs.server.federation.router.RouterQuotaUsage;
import org.apache.hadoop.hdfs.server.federation.store.driver.StateStoreSerializer;
import org.apache.hadoop.hdfs.server.federation.store.records.impl.pb.MountTablePBImpl;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;

/**
 * Test the Mount Table entry in the State Store.
 */
public class TestMountTable {

  private static final String SRC = "/test";
  private static final String DST_NS_0 = "ns0";
  private static final String DST_NS_1 = "ns1";
  private static final String DST_PATH_0 = "/path1";
  private static final String DST_PATH_1 = "/path/path2";
  private static final List<RemoteLocation> DST = new LinkedList<>();
  static {
    DST.add(new RemoteLocation(DST_NS_0, DST_PATH_0, SRC));
    DST.add(new RemoteLocation(DST_NS_1, DST_PATH_1, SRC));
  }
  private static final Map<String, String> DST_MAP = new LinkedHashMap<>();
  static {
    DST_MAP.put(DST_NS_0, DST_PATH_0);
    DST_MAP.put(DST_NS_1, DST_PATH_1);
  }

  private static final long DATE_CREATED = 100;
  private static final long DATE_MOD = 200;

  private static final long NS_COUNT = 1;
  private static final long NS_QUOTA = 5;
  private static final long SS_COUNT = 10;
  private static final long SS_QUOTA = 100;

  private static final RouterQuotaUsage QUOTA = new RouterQuotaUsage.Builder()
      .fileAndDirectoryCount(NS_COUNT).quota(NS_QUOTA).spaceConsumed(SS_COUNT)
      .spaceQuota(SS_QUOTA).build();

  @Test
  public void testGetterSetter() throws IOException {

    MountTable record = MountTable.newInstance(SRC, DST_MAP);

    validateDestinations(record);
    assertEquals(SRC, record.getSourcePath());
    assertEquals(DST, record.getDestinations());
    assertTrue(DATE_CREATED > 0);
    assertTrue(DATE_MOD > 0);

    RouterQuotaUsage quota = record.getQuota();
    assertEquals(0, quota.getFileAndDirectoryCount());
    assertEquals(HdfsConstants.QUOTA_RESET, quota.getQuota());
    assertEquals(0, quota.getSpaceConsumed());
    assertEquals(HdfsConstants.QUOTA_RESET, quota.getSpaceQuota());

    MountTable record2 =
        MountTable.newInstance(SRC, DST_MAP, DATE_CREATED, DATE_MOD);

    validateDestinations(record2);
    assertEquals(SRC, record2.getSourcePath());
    assertEquals(DST, record2.getDestinations());
    assertEquals(DATE_CREATED, record2.getDateCreated());
    assertEquals(DATE_MOD, record2.getDateModified());
    assertFalse(record.isReadOnly());
    assertEquals(DestinationOrder.HASH, record.getDestOrder());
  }

  @Test
  public void testSerialization() throws IOException {
    testSerialization(DestinationOrder.RANDOM);
    testSerialization(DestinationOrder.HASH);
    testSerialization(DestinationOrder.LOCAL);
  }

  private void testSerialization(final DestinationOrder order)
      throws IOException {

    MountTable record = MountTable.newInstance(
        SRC, DST_MAP, DATE_CREATED, DATE_MOD);
    record.setReadOnly(true);
    record.setDestOrder(order);
    record.setQuota(QUOTA);

    StateStoreSerializer serializer = StateStoreSerializer.getSerializer();
    String serializedString = serializer.serializeString(record);
    MountTable record2 =
        serializer.deserialize(serializedString, MountTable.class);

    validateDestinations(record2);
    assertEquals(SRC, record2.getSourcePath());
    assertEquals(DST, record2.getDestinations());
    assertEquals(DATE_CREATED, record2.getDateCreated());
    assertEquals(DATE_MOD, record2.getDateModified());
    assertTrue(record2.isReadOnly());
    assertEquals(order, record2.getDestOrder());

    RouterQuotaUsage quotaGet = record2.getQuota();
    assertEquals(NS_COUNT, quotaGet.getFileAndDirectoryCount());
    assertEquals(NS_QUOTA, quotaGet.getQuota());
    assertEquals(SS_COUNT, quotaGet.getSpaceConsumed());
    assertEquals(SS_QUOTA, quotaGet.getSpaceQuota());
  }

  @Test
  public void testSerializerFormats() throws IOException {
    MountTablePBImpl record = (MountTablePBImpl) MountTable.newInstance(SRC, DST_MAP);
    StateStoreSerializer serializer = StateStoreSerializer.getSerializer();
    byte[] protoBytes = record.getProto().toByteArray();
    String storedText = Base64.getEncoder().encodeToString(protoBytes);

    assertArrayEquals(storedText.getBytes(StandardCharsets.UTF_8), serializer.serialize(record));
    assertEquals(storedText, serializer.serializeString(record));
    MountTablePBImpl fromText = (MountTablePBImpl) serializer.deserialize(
        storedText, MountTable.class);
    MountTablePBImpl fromProtoBytes = (MountTablePBImpl) serializer.deserialize(
        protoBytes, MountTable.class);
    assertEquals(record.getProto(), fromText.getProto());
    assertEquals(record.getProto(), fromProtoBytes.getProto());
    // These raw bytes are also valid Base64 text; the byte reader parses them as protobuf.
    String owner = "I".repeat(82);
    byte[] ownerOnly = MountTableRecordProto.newBuilder().setOwnerName(owner).build().toByteArray();
    assertEquals(owner, serializer.deserialize(ownerOnly, MountTable.class).getOwnerName());
  }

  @Test
  public void testStorageTypeUsageWithoutQuota() throws IOException {
    MountTable record = MountTable.newInstance(SRC, DST_MAP);
    long[] usage = new long[StorageType.values().length];
    usage[StorageType.DISK.ordinal()] = 7;
    record.setQuota(new RouterQuotaUsage.Builder().typeConsumed(usage).build());
    StateStoreSerializer serializer = StateStoreSerializer.getSerializer();
    RouterQuotaUsage restored = serializer.deserialize(
        serializer.serializeString(record), MountTable.class).getQuota();
    assertEquals(7, restored.getTypeConsumed(StorageType.DISK));
    assertEquals(HdfsConstants.QUOTA_RESET, restored.getTypeQuota(StorageType.DISK));
  }

  @Test
  public void testUnsupportedStorageTypeQuota() throws IOException {
    long[] usage = new long[StorageType.values().length];
    usage[StorageType.DISK.ordinal()] = 7;
    List<RouterQuotaUsage> quotas = List.of(
        new RouterQuotaUsage.Builder().typeQuota(StorageType.RAM_DISK, 100).build(),
        new RouterQuotaUsage.Builder().typeQuota(StorageType.RAM_DISK, 100)
            .typeConsumed(usage).build(),
        new RouterQuotaUsage.Builder().typeQuota(StorageType.RAM_DISK, 100)
            .typeQuota(StorageType.DISK, 50).build());
    StateStoreSerializer serializer = StateStoreSerializer.getSerializer();
    for (RouterQuotaUsage quota : quotas) {
      MountTable record = MountTable.newInstance(SRC, DST_MAP);
      record.setQuota(quota);
      RouterQuotaUsage restored = serializer.deserialize(
          serializer.serializeString(record), MountTable.class).getQuota();
      assertEquals(HdfsConstants.QUOTA_RESET, restored.getTypeQuota(StorageType.RAM_DISK));
      assertEquals(quota.getTypeQuota(StorageType.DISK), restored.getTypeQuota(StorageType.DISK));
      assertEquals(quota.getTypeConsumed(StorageType.DISK),
          restored.getTypeConsumed(StorageType.DISK));
    }
  }

  @Test
  public void testFailedReadKeepsRecord() throws IOException {
    MountTablePBImpl record = (MountTablePBImpl) MountTable.newInstance(SRC, DST_MAP);
    byte[] other = ((MountTablePBImpl) MountTable.newInstance("/other", DST_MAP))
        .getProto().toByteArray();
    byte[] incompleteQuota = MountTableRecordProto.newBuilder().setSrcPath("/other")
        .setQuota(QuotaUsageProto.newBuilder().setQuota(1).buildPartial())
        .buildPartial().toByteArray();
    for (byte[] bytes : List.of(Arrays.copyOf(other, other.length - 1), incompleteQuota)) {
      String text = Base64.getEncoder().encodeToString(bytes);
      assertThrows(IOException.class, () -> record.readInstance(text));
      assertEquals(SRC, record.getSourcePath());
      assertEquals(DST, record.getDestinations());
    }
  }

  @Test
  public void testZeroStorageTypeQuota() throws IOException {
    MountTable record = MountTable.newInstance(SRC, DST_MAP);
    record.setQuota(new RouterQuotaUsage.Builder().typeQuota(StorageType.SSD, 0).build());
    StateStoreSerializer serializer = StateStoreSerializer.getSerializer();
    RouterQuotaUsage restored = serializer.deserialize(
        serializer.serializeString(record), MountTable.class).getQuota();
    assertEquals(0, restored.getTypeQuota(StorageType.SSD));
    assertEquals(HdfsConstants.QUOTA_RESET, restored.getTypeQuota(StorageType.DISK));
  }

  @Test
  public void testReadOnly() throws IOException {

    Map<String, String> dest = new LinkedHashMap<>();
    dest.put(DST_NS_0, DST_PATH_0);
    dest.put(DST_NS_1, DST_PATH_1);
    MountTable record1 = MountTable.newInstance(SRC, dest);
    record1.setReadOnly(true);

    validateDestinations(record1);
    assertEquals(SRC, record1.getSourcePath());
    assertEquals(DST, record1.getDestinations());
    assertTrue(DATE_CREATED > 0);
    assertTrue(DATE_MOD > 0);
    assertTrue(record1.isReadOnly());

    MountTable record2 = MountTable.newInstance(
        SRC, DST_MAP, DATE_CREATED, DATE_MOD);
    record2.setReadOnly(true);

    validateDestinations(record2);
    assertEquals(SRC, record2.getSourcePath());
    assertEquals(DST, record2.getDestinations());
    assertEquals(DATE_CREATED, record2.getDateCreated());
    assertEquals(DATE_MOD, record2.getDateModified());
    assertTrue(record2.isReadOnly());
  }

  @Test
  public void testFaultTolerant() throws IOException {

    Map<String, String> dest = new LinkedHashMap<>();
    dest.put(DST_NS_0, DST_PATH_0);
    dest.put(DST_NS_1, DST_PATH_1);
    MountTable record0 = MountTable.newInstance(SRC, dest);
    assertFalse(record0.isFaultTolerant());

    MountTable record1 = MountTable.newInstance(SRC, dest);
    assertFalse(record1.isFaultTolerant());
    assertEquals(record0, record1);

    record1.setFaultTolerant(true);
    assertTrue(record1.isFaultTolerant());
    assertNotEquals(record0, record1);
  }

  @Test
  public void testOrder() throws IOException {
    testOrder(DestinationOrder.HASH);
    testOrder(DestinationOrder.LOCAL);
    testOrder(DestinationOrder.RANDOM);
  }

  private void testOrder(final DestinationOrder order)
      throws IOException {

    MountTable record = MountTable.newInstance(
        SRC, DST_MAP, DATE_CREATED, DATE_MOD);
    record.setDestOrder(order);

    validateDestinations(record);
    assertEquals(SRC, record.getSourcePath());
    assertEquals(DST, record.getDestinations());
    assertEquals(DATE_CREATED, record.getDateCreated());
    assertEquals(DATE_MOD, record.getDateModified());
    assertEquals(order, record.getDestOrder());
  }

  private void validateDestinations(MountTable record) {

    assertEquals(SRC, record.getSourcePath());
    assertEquals(2, record.getDestinations().size());

    RemoteLocation location1 = record.getDestinations().get(0);
    assertEquals(DST_NS_0, location1.getNameserviceId());
    assertEquals(DST_PATH_0, location1.getDest());

    RemoteLocation location2 = record.getDestinations().get(1);
    assertEquals(DST_NS_1, location2.getNameserviceId());
    assertEquals(DST_PATH_1, location2.getDest());
  }

  @Test
  public void testQuota() throws IOException {
    MountTable record = MountTable.newInstance(SRC, DST_MAP);
    record.setQuota(QUOTA);

    validateDestinations(record);
    assertEquals(SRC, record.getSourcePath());
    assertEquals(DST, record.getDestinations());
    assertTrue(DATE_CREATED > 0);
    assertTrue(DATE_MOD > 0);

    RouterQuotaUsage quotaGet = record.getQuota();
    assertEquals(NS_COUNT, quotaGet.getFileAndDirectoryCount());
    assertEquals(NS_QUOTA, quotaGet.getQuota());
    assertEquals(SS_COUNT, quotaGet.getSpaceConsumed());
    assertEquals(SS_QUOTA, quotaGet.getSpaceQuota());
  }

  @Test
  public void testValidation() throws IOException {
    Map<String, String> destinations = new HashMap<>();
    destinations.put("ns0", "/testValidate-dest");
    try {
      MountTable.newInstance("testValidate", destinations);
      fail("Mount table entry should be created failed.");
    } catch (Exception e) {
      GenericTestUtils.assertExceptionContains(
          MountTable.ERROR_MSG_MUST_START_WITH_BACK_SLASH, e);
    }

    destinations.clear();
    destinations.put("ns0", "testValidate-dest");
    try {
      MountTable.newInstance("/testValidate", destinations);
      fail("Mount table entry should be created failed.");
    } catch (Exception e) {
      GenericTestUtils.assertExceptionContains(
          MountTable.ERROR_MSG_ALL_DEST_MUST_START_WITH_BACK_SLASH, e);
    }

    destinations.clear();
    destinations.put("", "/testValidate-dest");
    try {
      MountTable.newInstance("/testValidate", destinations);
      fail("Mount table entry should be created failed.");
    } catch (Exception e) {
      GenericTestUtils.assertExceptionContains(
          MountTable.ERROR_MSG_INVALID_DEST_NS, e);
    }

    destinations.clear();
    destinations.put("ns0", "/testValidate-dest");
    MountTable record = MountTable.newInstance("/testValidate", destinations);
    assertNotNull(record);

  }
}