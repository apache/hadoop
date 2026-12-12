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
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.test.Whitebox;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Checks distinct-index maintenance allowances without changing physical counts. */
public class TestEcMaintenanceReplicaAccounting {
  private final ErasureCodingPolicy ec = StripedFileTestUtil.getDefaultECPolicy();
  private BlockManager manager;
  private BlockInfoStriped block;
  private int nextNode;

  @BeforeEach
  public void setup() throws IOException {
    FSNamesystem namesystem = mock(FSNamesystem.class);
    when(namesystem.hasWriteLock(RwLockMode.GLOBAL)).thenReturn(true);
    manager = new BlockManager(namesystem, false, new HdfsConfiguration());
    block = group(ec.getNumDataUnits());
  }

  @AfterEach
  public void close() {
    manager.close();
  }

  private BlockInfoStriped group(int dataUnits) {
    return new BlockInfoStriped(new Block(Long.MIN_VALUE,
        (long) ec.getCellSize() * dataUnits, 1), ec);
  }

  private DatanodeStorageInfo copy(int index) {
    int id = ++nextNode;
    DatanodeStorageInfo storage = DFSTestUtil.createDatanodeStorageInfo(
        "s" + id, "10.0.0." + id, "/rack" + (id % 3), "host" + id);
    storage.getDatanodeDescriptor().setAlive(true);
    storage.addBlock(block, new Block(block.getBlockId() + index, 0, 1));
    return storage;
  }

  private DatanodeStorageInfo maintenance(int index, boolean readable) {
    DatanodeStorageInfo storage = copy(index);
    if (readable) {
      storage.getDatanodeDescriptor().startMaintenance();
    } else {
      storage.getDatanodeDescriptor().setInMaintenance();
    }
    return storage;
  }

  private NumberReplicas sourceCounts() {
    NumberReplicas counts = new NumberReplicas();
    List<DatanodeDescriptor> containing = new ArrayList<>();
    List<DatanodeStorageInfo> live = new ArrayList<>();
    List<Byte> indices = new ArrayList<>();
    manager.chooseSourceDatanodes(block, containing, live, counts, indices,
        new ArrayList<>(), new ArrayList<>(), LowRedundancyBlocks.QUEUE_HIGHEST_PRIORITY);
    return counts;
  }

  private void assertBothCounts(int live, int physicalMaintenance,
      int maintenanceOnly, int expectedLive) {
    for (NumberReplicas counts : List.of(manager.countNodes(block), sourceCounts())) {
      assertEquals(live, counts.liveReplicas());
      assertEquals(physicalMaintenance, counts.maintenanceReplicas());
      assertEquals(maintenanceOnly, counts.maintenanceOnlyReplicas());
      assertEquals(expectedLive, manager.getExpectedLiveRedundancyNum(block, counts));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testLiveOverlapIsIndependentOfStorageOrder(boolean maintenanceFirst) {
    if (maintenanceFirst) {
      maintenance(0, false);
      maintenance(0, true);
      copy(0);
    } else {
      copy(0);
      maintenance(0, true);
      maintenance(0, false);
    }
    assertBothCounts(1, 2, 0, 9);
  }

  @Test
  public void testRepeatedMaintenanceCopiesEarnOneAllowance() {
    maintenance(7, false);
    maintenance(7, false);
    maintenance(7, true);
    maintenance(8, true);
    assertBothCounts(0, 4, 2, 7);
    NumberReplicas counts = manager.countNodes(block);
    assertEquals(2, counts.maintenanceNotForReadReplicas());
    assertEquals(2, counts.liveEnteringMaintenanceReplicas());
  }

  @Test
  public void testLiveAndMaintenanceDuplicatesCannotHideDepartingIndex() {
    for (int i = 0; i < 6; i++) {
      copy(i);
    }
    maintenance(0, false);
    maintenance(7, false);
    maintenance(7, true);
    maintenance(8, false);
    copy(6).getDatanodeDescriptor().startDecommission();
    assertBothCounts(6, 4, 2, 7);
    NumberReplicas counts = manager.countNodes(block);
    assertEquals(1, counts.decommissioning());
    assertTrue(counts.liveReplicas() < manager.getExpectedLiveRedundancyNum(block, counts));
    assertTrue(manager.isNeededReconstruction(block, counts));
  }

  @Test
  public void testShortenedGroupRetainsRealDataFloor() {
    block = group(2);
    copy(0);
    maintenance(0, false);
    maintenance(1, false);
    maintenance(6, false);
    maintenance(7, false);
    maintenance(7, true);
    maintenance(8, false);
    assertBothCounts(1, 6, 4, 2);
  }

  @Test
  public void testCorruptMaintenanceCopyDoesNotEarnAllowance() {
    DatanodeStorageInfo corrupt = maintenance(7, false);
    CorruptReplicasMap map = (CorruptReplicasMap)
        Whitebox.getInternalState(manager, "corruptReplicas");
    map.addToCorruptReplicasMap(block, corrupt.getDatanodeDescriptor(),
        "test corruption", CorruptReplicasMap.Reason.ANY, true);
    assertBothCounts(0, 0, 0, 9);
    assertEquals(1, manager.countNodes(block).corruptReplicas());
  }

  @Test
  public void testPendingDeletionDoesNotEarnMaintenanceAllowance() {
    DatanodeStorageInfo pending = maintenance(7, false);
    ExcessRedundancyMap map = (ExcessRedundancyMap)
        Whitebox.getInternalState(manager, "excessRedundancyMap");
    map.add(pending.getDatanodeDescriptor(), block);
    assertBothCounts(0, 1, 0, 9);
  }

  @Test
  public void testCorruptLiveCopyDoesNotCancelHealthyMaintenanceAllowance() {
    DatanodeStorageInfo corrupt = copy(7);
    maintenance(7, false);
    CorruptReplicasMap map = (CorruptReplicasMap)
        Whitebox.getInternalState(manager, "corruptReplicas");
    map.addToCorruptReplicasMap(block, corrupt.getDatanodeDescriptor(),
        "test corruption", CorruptReplicasMap.Reason.ANY, true);
    assertBothCounts(0, 1, 1, 8);
    copy(7);
    assertBothCounts(1, 1, 0, 9);
  }

  @Test
  public void testReturningMaintenanceNodeIsRecountedAsLive() {
    DatanodeStorageInfo returning = maintenance(7, false);
    assertBothCounts(0, 1, 1, 8);
    returning.getDatanodeDescriptor().stopMaintenance();
    assertBothCounts(1, 0, 0, 9);
  }

  @Test
  public void testBusyLiveCopyStillCancelsMaintenanceAllowance() {
    DatanodeStorageInfo live = copy(7);
    maintenance(7, false);
    for (int i = 0; i < 100; i++) {
      live.getDatanodeDescriptor().incrementPendingReplicationWithoutTargets();
    }
    assertBothCounts(1, 1, 0, 9);
  }

  @Test
  public void testStartupSafeModeDoesNotGrantMaintenanceAllowance() {
    copy(0);
    maintenance(0, false);
    maintenance(1, false);
    NumberReplicas counts = manager.countNodes(block, true);
    assertEquals(2, counts.liveReplicas());
    assertEquals(1, counts.redundantInternalBlocks());
    assertEquals(0, counts.maintenanceOnlyReplicas());
    assertEquals(0, counts.maintenanceReplicas());
  }

  @Test
  public void testReplicatedBlockStillUsesPhysicalMaintenanceCount() {
    BlockInfoContiguous replicated = new BlockInfoContiguous(new Block(1), (short) 3);
    NumberReplicas counts = new NumberReplicas();
    counts.add(NumberReplicas.StoredReplicaState.LIVE, 1);
    counts.add(NumberReplicas.StoredReplicaState.MAINTENANCE_NOT_FOR_READ, 2);
    assertEquals(0, counts.maintenanceOnlyReplicas());
    assertEquals(Math.max(1, manager.getMinMaintenanceStorageNum(replicated)),
        manager.getExpectedLiveRedundancyNum(replicated, counts));
  }

  @Test
  public void testDerivedAllowanceIsClearedWithCounters() {
    NumberReplicas counts = new NumberReplicas();
    counts.set(NumberReplicas.StoredReplicaState.MAINTENANCE_ONLY_INDICES, 2);
    counts.reset();
    assertEquals(0, counts.maintenanceOnlyReplicas());
  }
}
