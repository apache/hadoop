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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Evidence;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Identity;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Inventory;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Location;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncBlockRecordProto;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncBlockRecordProto.Replica;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One common component fixture; no native journal, socket, DN signatures or ACK claimed. */
public class TestDatacenterAsyncBlockRecord {
  @TempDir
  private Path temporary;
  private final DatacenterAsyncContract contract = contract(false);
  private final Identity identity = identity(contract, 41, 7, 4095, 1);

  private static DatacenterAsyncContract contract(boolean sync) {
    try {
      return DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", 2,
          Collections.singletonList("dc2")), 2,
          DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, sync);
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private static Identity identity(DatacenterAsyncContract policy, long file, long gs,
      long length, long epoch) {
    try {
      byte[] checksum = new byte[32];
      checksum[0] = 17;
      return new Identity(file, new ExtendedBlock("BP-component", 101, length, gs), epoch,
          "a066eb52-bc16-4fe8-86c3-6f33c0e93db4",
          DatacenterAsyncBlockRecord.digest(policy), checksum);
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private Evidence fact(Identity id, String uuid, String rack, String dc, long epoch, boolean sync)
      throws IOException {
    return new Evidence(id, uuid, "storage-" + uuid, rack, dc, epoch, sync);
  }

  private List<Evidence> locals(Identity id, boolean sync) throws IOException {
    return Arrays.asList(fact(id, "local1", "/rack1", "dc1", 1, sync),
        fact(id, "local2", "/rack2", "dc1", 1, sync));
  }

  private DatacenterAsyncBlockRecord seal(boolean sync, boolean requireSync) throws IOException {
    return DatacenterAsyncBlockRecord.seal(contract, identity, 3, 1, requireSync,
        locals(identity, sync));
  }

  private Inventory fresh(boolean remote) {
    return (id, uuid, storage) -> {
      if (uuid.equals("local1") || uuid.equals("local2")) {
        return new Location("dc1", uuid.equals("local1") ? "/rack1" : "/rack2");
      }
      return remote && uuid.equals("remote") ? new Location("dc2", "/rack3") : null;
    };
  }

  @Test
  public void testPartialDurablePrefixSurvivesSealCopiesWithoutChangingLegacyFormat()
      throws Exception {
    var legacy = seal(false, false);
    assertEquals(1, DatacenterAsyncBlockRecordProto.parseFrom(legacy.toBytes()).getFormatVersion());
    assertArrayEquals(legacy.toBytes(), DatacenterAsyncBlockRecord.fromBytes(legacy.toBytes())
        .toBytes());
    byte[] prefixHash = new byte[32];
    prefixHash[0] = 73;
    var partial = legacy.withDurablePrefix(513, prefixHash);
    prefixHash[0] = 0;
    assertEquals(2, DatacenterAsyncBlockRecordProto.parseFrom(partial.toBytes())
        .getFormatVersion());
    var loaded = DatacenterAsyncBlockRecord.fromBytes(partial.toBytes());
    assertEquals(513, loaded.getDurablePrefix());
    assertEquals(73, loaded.getDurableDigest()[0]);
    assertFalse(loaded.isLocalBarrierSynced());
    assertFalse(legacy.sameSeal(loaded));
    var newer = loaded.advanceAuthority(2).delivered(
        fact(identity, "remote", "/rack3", "dc2", 2, true));
    assertEquals(513, newer.getDurablePrefix());
    assertEquals(513, newer.initialSeal().getDurablePrefix());
    assertEquals(513, newer.cancel().getDurablePrefix());
    assertArrayEquals(loaded.getDurableDigest(), newer.getDurableDigest());
    assertThrows(IOException.class, () -> loaded.withDurablePrefix(512, new byte[32]));
    assertThrows(IOException.class, () -> loaded.withDurablePrefix(513, new byte[32]));
    assertThrows(IOException.class, () -> legacy.withDurablePrefix(4096, new byte[32]));
    assertThrows(IOException.class, () -> legacy.withDurablePrefix(4095, new byte[32]));
    assertThrows(IOException.class, () -> seal(true, true).withDurablePrefix(513, new byte[32]));
    var encoded = DatacenterAsyncBlockRecordProto.parseFrom(loaded.toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(
        encoded.toBuilder().setFormatVersion(1).build().toByteArray()));
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(
        encoded.toBuilder().clearDurableDigest().build().toByteArray()));
  }

  @Test
  public void testLocalFloorRacksAndSyncAreOneBarrier() throws Exception {
    DatacenterAsyncBlockRecord visible = seal(false, false);
    assertFalse(visible.isLocalBarrierSynced());
    assertThrows(IOException.class, () -> seal(false, true));
    assertTrue(seal(true, true).isLocalBarrierSynced());
    Identity forceSyncId = identity(contract(true), 41, 7, 4095, 1);
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract(true),
        forceSyncId, 3, 1, false, locals(forceSyncId, false)));
    Evidence first = fact(identity, "local1", "/rack1", "dc1", 1, true);
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract, identity,
        3, 1, false, Collections.singletonList(first)));
    Evidence sameHost = new Evidence(identity, "local1", "second-volume", "/rack1", "dc1", 1, true);
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract, identity,
        3, 1, false, Arrays.asList(first, sameHost)));
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract, identity,
        3, 1, false, Arrays.asList(first, fact(identity, "local2", "/rack1", "dc1", 1, true))));
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.seal(contract, identity,
        3, 1, false, Arrays.asList(first, fact(identity, "local2", "/rack2", "dc2", 1, true))));
  }

  @Test
  public void testDeliveryReplayAuthorityAndCancellationTogether() throws Exception {
    DatacenterAsyncBlockRecord local = seal(true, true);
    assertEquals(4095, local.pendingBytes(fresh(false)));
    Evidence delivered = fact(identity, "remote", "/rack3", "dc2", 1, true);
    DatacenterAsyncBlockRecord done = local.delivered(delivered);
    assertEquals(0, done.pendingBytes(fresh(true)));
    assertArrayEquals(done.toBytes(), done.delivered(delivered).toBytes());
    DatacenterAsyncBlockRecord promoted = done.advanceAuthority(2);
    assertThrows(IOException.class, () -> promoted.delivered(delivered));
    assertThrows(IOException.class, () -> promoted.advanceAuthority(1));
    DatacenterAsyncBlockRecord current = promoted.delivered(
        fact(identity, "remote", "/rack3", "dc2", 2, true));
    assertEquals(0, current.pendingBytes(fresh(true)));
    assertThrows(IOException.class,
        () -> current.delivered(fact(identity, "another", "/rack3", "dc2", 2, false)));
    for (Identity obsolete : Arrays.asList(identity(contract, 42, 7, 4095, 1),
        identity(contract, 41, 8, 4095, 1), identity(contract, 41, 7, 4096, 1))) {
      assertThrows(IOException.class,
          () -> current.delivered(fact(obsolete, "remote", "/rack3", "dc2", 2, true)));
    }
    DatacenterAsyncBlockRecord cancelled = current.cancel();
    assertEquals(0, cancelled.pendingBytes((id, uuid, storage) -> null));
    assertThrows(IOException.class, () -> cancelled.delivered(delivered));
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(cancelled.toBytes())
        .delivered(fact(identity, "remote", "/rack3", "dc2", 2, true)));
  }

  @Test
  public void testSerializedRecoveryNeedsFreshInventoryAndCurrentTopology() throws Exception {
    DatacenterAsyncBlockRecord done = seal(true, true).delivered(
        fact(identity, "remote", "/rack3", "dc2", 1, true));
    Path checkpoint = temporary.resolve("record.pb");
    Files.write(checkpoint, done.toBytes());
    DatacenterAsyncBlockRecord restored = DatacenterAsyncBlockRecord.fromBytes(
        Files.readAllBytes(checkpoint));
    assertArrayEquals(done.toBytes(), restored.toBytes());
    assertEquals(3 * 4095, restored.pendingBytes((id, uuid, storage) -> null),
        "Persisted receipts alone do not establish current block inventory");
    assertEquals(4095, restored.pendingBytes(fresh(false)));
    assertEquals(0, restored.pendingBytes(fresh(true)));
    assertEquals(4095, restored.pendingBytes((id, uuid, storage) ->
        new Location("dc1", "/current-" + uuid)),
        "A moved DN cannot retain credit for its historical remote DC");
    assertThrows(IOException.class, () -> restored.pendingBytes(null));
  }

  @Test
  public void testCodecBoundsUnknownFieldsAndFalseSyncClaimRefused() throws Exception {
    byte[] encoded = seal(false, false).toBytes();
    DatacenterAsyncBlockRecordProto p = DatacenterAsyncBlockRecordProto.parseFrom(encoded);
    for (byte[] bad : new byte[][]{null, new byte[0], Arrays.copyOf(encoded, encoded.length - 1),
        new byte[DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH + 1],
        p.toBuilder().setFormatVersion(2).build().toByteArray(),
        p.toBuilder().setSyncRequired(true).build().toByteArray(),
        p.toBuilder().addLocal(p.getLocal(0)).build().toByteArray(),
        p.toBuilder().setAuthorityEpoch(0).build().toByteArray()}) {
      assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(bad));
    }
    byte[] unknown = Arrays.copyOf(encoded, encoded.length + 3);
    unknown[encoded.length] = (byte) 0xa0;
    unknown[encoded.length + 1] = 1;
    unknown[encoded.length + 2] = 1;
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(unknown));
    byte[] nested = p.getLocal(0).toByteArray();
    byte[] extra = Arrays.copyOf(nested, nested.length + 2);
    extra[nested.length] = 0x78;
    extra[nested.length + 1] = 1;
    assertThrows(IOException.class, () -> DatacenterAsyncBlockRecord.fromBytes(
        p.toBuilder().setLocal(0, Replica.parseFrom(extra)).build().toByteArray()));
  }

  @Test
  public void testDetachedIdentityAndInputCollections() throws Exception {
    ExtendedBlock block = new ExtendedBlock("BP-component", 101, 4095, 7);
    byte[] checksum = new byte[32];
    byte[] contractHash = DatacenterAsyncBlockRecord.digest(contract);
    Identity detached = new Identity(41, block, 1,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", contractHash, checksum);
    List<Evidence> inputs = new ArrayList<>(locals(detached, true));
    DatacenterAsyncBlockRecord record = DatacenterAsyncBlockRecord.seal(contract, detached,
        3, 1, true, inputs);
    byte[] encoded = record.toBytes();
    inputs.clear();
    block.setNumBytes(999);
    checksum[0] = 88;
    contractHash[0] = 55;
    record.getIdentity().getBlock().setGenerationStamp(99);
    record.getIdentity().getChecksumDigest()[0] = 22;
    assertArrayEquals(encoded, record.toBytes());
  }
}
