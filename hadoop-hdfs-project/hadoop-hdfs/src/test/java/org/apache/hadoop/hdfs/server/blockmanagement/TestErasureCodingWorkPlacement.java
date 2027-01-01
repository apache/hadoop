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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor.BlockTargetPair;
import org.apache.hadoop.net.NetworkTopology;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/** Tests source-index selection independently of target placement. */
public class TestErasureCodingWorkPlacement {
  private final ErasureCodingPolicy ec = StripedFileTestUtil.getDefaultECPolicy();
  private final BlockInfoStriped block = new BlockInfoStriped(new Block(
      Long.MIN_VALUE, (long) ec.getCellSize() * ec.getNumDataUnits(), 1), ec);
  private final List<DatanodeStorageInfo> placement = new ArrayList<>();
  private final List<DatanodeDescriptor> sources = new ArrayList<>();
  private final List<Byte> indices = new ArrayList<>();
  private int nextNode;
  private final List<Integer> copiedIndices = new ArrayList<>();
  private final List<DatanodeStorageInfo> copiedTargets = new ArrayList<>();

  private DatanodeStorageInfo storage(String rack) {
    int id = ++nextNode;
    return DFSTestUtil.createDatanodeStorageInfo("s" + id,
        "10.0.0." + id, rack, "host" + id);
  }

  private void place(String rack, int... blockIndices) {
    for (int index : blockIndices) {
      DatanodeStorageInfo storage = storage(rack);
      storage.addBlock(block, new Block(block.getBlockId() + index, 0, 1));
      placement.add(storage);
      sources.add(storage.getDatanodeDescriptor());
      indices.add((byte) index);
    }
  }

  private ErasureCodingWork work(String... targetRacks) {
    byte[] sourceIndices = new byte[indices.size()];
    for (int i = 0; i < sourceIndices.length; i++) {
      sourceIndices[i] = indices.get(i);
    }
    ErasureCodingWork work = new ErasureCodingWork("bp", block,
        mock(BlockCollection.class), sources.toArray(new DatanodeDescriptor[0]),
        sources, placement, targetRacks.length, 0, sourceIndices,
        new byte[0], new byte[0], false);
    DatanodeStorageInfo[] targets = new DatanodeStorageInfo[targetRacks.length];
    for (int i = 0; i < targets.length; i++) {
      targets[i] = storage(targetRacks[i]);
    }
    work.setTargets(targets);
    work.setNotEnoughRack();
    work.setPlacementStorages(placement);
    return work;
  }

  private List<Integer> scheduledIndices() {
    List<Integer> result = new ArrayList<>();
    for (DatanodeDescriptor source : sources) {
      List<BlockTargetPair> commands = source.getECReplicatedCommand(100);
      if (commands != null) {
        for (BlockTargetPair command : commands) {
          assertEquals(1, command.targets.length);
          result.add((int) (command.block.getBlockId() - block.getBlockId()));
          copiedIndices.add((int) (command.block.getBlockId() - block.getBlockId()));
          copiedTargets.add(command.targets[0]);
        }
      }
    }
    return result;
  }

  private void assertScheduledPlacementSatisfied() {
    List<DatanodeInfo> locations = new ArrayList<>();
    List<Byte> reportedIndices = new ArrayList<>();
    BlockPlacementPolicyErasureCoding policy = new BlockPlacementPolicyErasureCoding();
    policy.clusterMap = new NetworkTopology();
    for (DatanodeStorageInfo storage : placement) {
      locations.add(storage.getDatanodeDescriptor());
      reportedIndices.add(block.getStorageBlockIndex(storage));
      policy.clusterMap.add(storage.getDatanodeDescriptor());
    }
    for (int i = 0; i < copiedIndices.size(); i++) {
      locations.add(copiedTargets.get(i).getDatanodeDescriptor());
      reportedIndices.add(copiedIndices.get(i).byteValue());
      policy.clusterMap.add(copiedTargets.get(i).getDatanodeDescriptor());
    }
    byte[] indicesAfter = new byte[reportedIndices.size()];
    for (int i = 0; i < indicesAfter.length; i++) {
      indicesAfter[i] = reportedIndices.get(i);
    }
    BlockPlacementStatus status = policy.verifyBlockPlacement(
        locations.toArray(new DatanodeInfo[0]), indicesAfter,
        block.getRealTotalBlockNum(), ec);
    assertTrue(status.isPlacementPolicySatisfied(), status.getErrorDescription());
  }

  private void departingSource(String rack, int index) {
    DatanodeStorageInfo storage = storage(rack);
    storage.addBlock(block, new Block(block.getBlockId() + index, 0, 1));
    storage.getDatanodeDescriptor().startDecommission();
    sources.add(storage.getDatanodeDescriptor());
    indices.add((byte) index);
  }

  @Test
  public void testEveryTargetRelievesTheOverBudgetDomain() {
    place("/a", 0, 1);
    place("/b", 2, 3, 4, 5, 6, 7, 8);
    departingSource("/c", 2);
    ErasureCodingWork work = work("/a", "/c", "/c", "/a");
    assertTrue(work.addTaskToDatanode(new NumberReplicas()));
    List<Integer> copied = scheduledIndices();
    assertEquals(4, copied.size());
    assertEquals(4, new HashSet<>(copied).size());
    assertTrue(copied.stream().allMatch(i -> i >= 2 && i <= 8));
    assertEquals(4, work.getTargets().length);
    assertScheduledPlacementSatisfied();
  }

  @Test
  public void testRawReplicaCountDoesNotDetermineSourceRack() {
    place("/a", 0, 1, 0, 1, 0, 1);
    place("/b", 2, 3, 4, 5);
    place("/c", 6, 7, 8);
    ErasureCodingWork work = work("/a", "/c", "/a");
    assertTrue(work.addTaskToDatanode(new NumberReplicas()));
    List<Integer> copied = scheduledIndices();
    assertEquals(1, copied.size());
    assertTrue(copied.get(0) >= 2 && copied.get(0) <= 5);
    assertEquals(1, work.getTargets().length);
    assertScheduledPlacementSatisfied();
  }

  @Test
  public void testCannotRelieveARackByCopyingWithinIt() {
    place("/a", 0, 1, 2, 3);
    place("/b", 4, 5);
    place("/c", 6, 7, 8);
    ErasureCodingWork work = work("/a", "/a");
    assertFalse(work.addTaskToDatanode(new NumberReplicas()));
    assertEquals(0, work.getTargets().length);
    assertTrue(scheduledIndices().isEmpty());
  }

  @Test
  public void testMaintenanceCopiesCountAsTheyDoForThePolicy() {
    place("/a", 0, 1);
    place("/b", 2, 3, 4, 5, 6, 7, 8);
    DatanodeStorageInfo maintenance = storage("/c");
    maintenance.addBlock(block, new Block(block.getBlockId() + 2, 0, 1));
    maintenance.getDatanodeDescriptor().setInMaintenance();
    placement.add(maintenance);
    ErasureCodingWork work = work("/c", "/a", "/c", "/a");
    assertTrue(work.addTaskToDatanode(new NumberReplicas()));
    List<Integer> copied = scheduledIndices();
    assertEquals(3, copied.size());
    assertFalse(copied.contains(2));
    assertEquals(3, work.getTargets().length);
    assertScheduledPlacementSatisfied();
  }

  @Test
  public void testMissingRacksUseReclaimableOriginals() {
    place("/a", 0, 1);
    place("/b", 2, 3);
    place("/c", 4);
    place("/d", 5);
    place("/e", 6);
    place("/f", 7);
    place("/g", 8);
    ErasureCodingWork work = work("/h", "/i");
    assertTrue(work.addTaskToDatanode(new NumberReplicas()));
    Set<String> sourceRacks = new HashSet<>();
    for (int index : scheduledIndices()) {
      sourceRacks.add(placement.get(index).getDatanodeDescriptor()
          .getNetworkLocation());
    }
    assertEquals(Set.of("/a", "/b"), sourceRacks);
  }

  @Test
  public void testUselessTargetsAreTrimmed() {
    place("/a", 0, 1, 2);
    place("/b", 3, 4, 5, 6);
    place("/c", 7, 8);
    ErasureCodingWork work = work("/c", "/c", "/a");
    assertTrue(work.addTaskToDatanode(new NumberReplicas()));
    assertEquals(1, scheduledIndices().size());
    assertEquals(1, work.getTargets().length);
    assertScheduledPlacementSatisfied();
  }
}
