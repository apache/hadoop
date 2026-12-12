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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.INodeFile;
import org.apache.hadoop.hdfs.server.namenode.TestINodeFile;
import org.apache.hadoop.hdfs.server.namenode.ha.HAContext;
import org.apache.hadoop.hdfs.server.namenode.ha.HAState;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.test.Whitebox;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Exercises startup excess processing, including cumulative deletion safety. */
public class TestErasureCodingExcessRedundancy {
  private static final long CAPACITY = 1L << 40;
  private final ErasureCodingPolicy ec = StripedFileTestUtil.getDefaultECPolicy();
  private final Map<Long, INodeFile> files = new HashMap<>();
  private BlockManager bm;
  private int nextNode;
  private long nextId = Long.MIN_VALUE;

  /** Allows malformed policy selections to be exercised through excess handling. */
  public static class InvalidDeletionPolicy extends BlockPlacementPolicyErasureCoding {
    private static List<DatanodeStorageInfo> selection;

    @Override
    public List<DatanodeStorageInfo> chooseReplicasToDelete(
        Collection<DatanodeStorageInfo> availableReplicas,
        Collection<DatanodeStorageInfo> candidates, int expectedReplicas,
        List<StorageType> excessTypes, DatanodeDescriptor addedNode,
        DatanodeDescriptor hint) {
      return selection;
    }
  }

  @BeforeEach
  public void setup() throws IOException {
    HdfsConfiguration conf = new HdfsConfiguration();
    conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    conf.set(DFSConfigKeys.NET_TOPOLOGY_SCRIPT_FILE_NAME_KEY, "dummy-topology");
    FSNamesystem fsn = mock(FSNamesystem.class);
    when(fsn.hasWriteLock(any(RwLockMode.class))).thenReturn(true);
    when(fsn.hasReadLock()).thenReturn(true);
    when(fsn.isRunning()).thenReturn(true);
    HAContext context = mock(HAContext.class);
    HAState state = mock(HAState.class);
    when(context.getState()).thenReturn(state);
    when(state.shouldPopulateReplQueues()).thenReturn(true);
    when(fsn.getHAContext()).thenReturn(context);
    doAnswer(call -> files.get((Long) call.getArgument(0)))
        .when(fsn).getBlockCollection(anyLong());
    bm = new BlockManager(fsn, false, conf);
    bm.setInitializedReplQueues(true);
    storage("/a");
    storage("/b");
    storage("/c");
  }

  private DatanodeStorageInfo storage(String rack) {
    int id = ++nextNode;
    DatanodeStorageInfo storage = DFSTestUtil.createDatanodeStorageInfo(
        "s" + id, "10.0." + (id / 250) + "." + (id % 250 + 1), rack, "h" + id);
    DatanodeDescriptor node = storage.getDatanodeDescriptor();
    node.setAlive(true);
    bm.getDatanodeManager().getNetworkTopology().add(node);
    storage.setUtilizationForTesting(CAPACITY, 0, CAPACITY, 0);
    node.updateHeartbeat(BlockManagerTestUtil.getStorageReportsForDatanode(node),
        0, 0, 0, 0, null);
    bm.getDatanodeManager().checkIfClusterIsNowMultiRack(node);
    storage.setBlockContentsStale(false);
    return storage;
  }

  private BlockInfoStriped group(int realData) {
    return group(ec, realData);
  }

  private BlockInfoStriped group(ErasureCodingPolicy scheme, int realData) {
    long id = nextId;
    nextId += 16;
    BlockInfoStriped block = new BlockInfoStriped(new Block(id,
        (long) realData * scheme.getCellSize(), 1), scheme);
    long inodeId = files.size() + 1001L;
    INodeFile file = TestINodeFile.createINodeFile(inodeId);
    files.put(inodeId, file);
    bm.blocksMap.addBlockCollection(block, file);
    block.setBlockCollectionId(inodeId);
    return block;
  }

  private DatanodeStorageInfo place(BlockInfoStriped block, String rack,
      int... indices) {
    DatanodeStorageInfo last = null;
    for (int index : indices) {
      last = storage(rack);
      last.addBlock(block, new Block(block.getBlockId() + index, 0, 1));
    }
    return last;
  }

  private List<DatanodeStorageInfo> live(BlockInfoStriped block) {
    List<DatanodeStorageInfo> result = new ArrayList<>();
    for (DatanodeStorageInfo storage : bm.blocksMap.getStorages(block)) {
      if (storage.getDatanodeDescriptor().isInService()
          && !bm.isExcess(storage.getDatanodeDescriptor(), block)) {
        result.add(storage);
      }
    }
    return result;
  }

  private Set<Byte> survivors(BlockInfoStriped block,
      List<DatanodeStorageInfo> copies, String lostRack) {
    Set<Byte> result = new HashSet<>();
    for (DatanodeStorageInfo storage : copies) {
      if (!storage.getDatanodeDescriptor().getNetworkLocation().equals(lostRack)) {
        result.add(block.getStorageBlockIndex(storage));
      }
    }
    return result;
  }

  private int reclaimAndVerify(BlockInfoStriped block) {
    List<DatanodeStorageInfo> before = live(block);
    BlockPlacementPolicy policy = bm.getStriptedBlockPlacementPolicy();
    assertTrue(policy.isEcRackFaultToleranceEnabled(block.getErasureCodingPolicy()));
    BlockPlacementStatus beforeStatus = status(block, before);
    bm.processMisReplicatedBlock(block);
    List<DatanodeStorageInfo> after = live(block);
    assertTrue(after.size() <= before.size());
    assertEquals(survivors(block, before, ""), survivors(block, after, ""));
    assertFalse(lessSafe(block, after, before),
        "Reclamation must preserve availability, rack coverage, and every rack-loss deficit");
    if (beforeStatus.isPlacementPolicySatisfied()) {
      assertTrue(status(block, after).isPlacementPolicySatisfied());
    }
    Set<String> racks = new HashSet<>();
    for (DatanodeStorageInfo storage : bm.blocksMap.getStorages(block)) {
      DatanodeDescriptor node = storage.getDatanodeDescriptor();
      racks.add(node.getNetworkLocation());
      if (!node.isInService()) {
        assertFalse(bm.isExcess(node, block), "Leaving-service copies must not be reclaimed");
      }
    }
    for (String rack : racks) {
      int previous = survivors(block, before, rack).size();
      int remaining = survivors(block, after, rack).size();
      assertTrue(remaining >= Math.min(previous, block.getRealDataBlockNum()),
          "deletion lost rack protection on " + rack);
    }
    for (DatanodeStorageInfo copy : after) {
      byte index = block.getStorageBlockIndex(copy);
      long copies = after.stream()
          .filter(storage -> block.getStorageBlockIndex(storage) == index).count();
      if (copies > 1) {
        List<DatanodeStorageInfo> without = new ArrayList<>(after);
        without.remove(copy);
        assertTrue(lessSafe(block, without, after),
            "Every remaining duplicate must protect the group: index " + index);
      }
    }
    bm.processMisReplicatedBlock(block);
    assertEquals(after.size(), live(block).size(), "reclamation must be stable");
    return after.size();
  }

  private BlockPlacementStatus status(BlockInfoStriped block,
      List<DatanodeStorageInfo> copies) {
    return bm.getStriptedBlockPlacementPolicy().verifyBlockPlacement(
        locations(copies), BlockPlacementPolicyErasureCoding.indicesOf(block, copies),
        block.getRealTotalBlockNum(), block.getErasureCodingPolicy());
  }

  private boolean lessSafe(BlockInfoStriped block,
      List<DatanodeStorageInfo> copies, List<DatanodeStorageInfo> other) {
    return bm.getStriptedBlockPlacementPolicy().isPlacementLessSafe(
        locations(copies), BlockPlacementPolicyErasureCoding.indicesOf(block, copies),
        locations(other), BlockPlacementPolicyErasureCoding.indicesOf(block, other),
        block.getRealTotalBlockNum(), block.getParityBlockNum());
  }

  private static DatanodeInfo[] locations(List<DatanodeStorageInfo> copies) {
    return copies.stream().map(DatanodeStorageInfo::getDatanodeDescriptor)
        .toArray(DatanodeInfo[]::new);
  }

  @Test
  public void testProtectiveHintAndMissingIndex() {
    BlockInfoStriped block = group(6);
    DatanodeStorageInfo source = place(block, "/a", 0);
    place(block, "/a", 1, 2);
    place(block, "/b", 3, 4);
    place(block, "/c", 5, 6, 7);
    DatanodeStorageInfo target = place(block, "/b", 0);
    place(block, "/b", 8).getDatanodeDescriptor().startDecommission();
    bm.processExtraRedundancyBlock(block, (short) 9,
        target.getDatanodeDescriptor(), source.getDatanodeDescriptor());
    assertFalse(bm.isExcess(source.getDatanodeDescriptor(), block));
    assertFalse(bm.isExcess(target.getDatanodeDescriptor(), block));
    place(block, "/a", 8);
    bm.processExtraRedundancyBlock(block, (short) 9,
        target.getDatanodeDescriptor(), source.getDatanodeDescriptor());
    assertTrue(bm.isExcess(source.getDatanodeDescriptor(), block));
    assertFalse(bm.isExcess(target.getDatanodeDescriptor(), block));
  }

  @Test
  public void testInvalidPolicySelectionDoesNotDeleteAnyCopy() {
    HdfsConfiguration conf = new HdfsConfiguration();
    conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        InvalidDeletionPolicy.class, BlockPlacementPolicy.class);
    bm.refreshBlockPlacementPolicy(conf);
    for (int scenario = 0; scenario < 3; scenario++) {
      BlockInfoStriped block = group(6);
      DatanodeStorageInfo original = place(block, "/a", 0);
      place(block, "/a", 1, 2);
      place(block, "/b", 3, 4, 5);
      place(block, "/c", 6, 7, 8);
      DatanodeStorageInfo duplicate = place(block, "/a", 0);
      if (scenario == 0) {
        InvalidDeletionPolicy.selection = null;
      } else if (scenario == 1) {
        InvalidDeletionPolicy.selection = List.of(original, duplicate);
      } else {
        InvalidDeletionPolicy.selection = List.of(storage("/b"));
      }
      bm.processMisReplicatedBlock(block);
      assertEquals(10, live(block).size());
      for (DatanodeStorageInfo storage : bm.blocksMap.getStorages(block)) {
        assertFalse(bm.isExcess(storage.getDatanodeDescriptor(), block));
      }
    }
  }

  @Test
  public void testReclaimsOriginalInsteadOfProtectiveRelief() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2, 3);
    place(block, "/b", 4, 5, 6);
    place(block, "/c", 7, 8);
    DatanodeStorageInfo relief = place(block, "/c", 0);
    relief.setUtilizationForTesting(CAPACITY, CAPACITY - 1, 1, 0);
    assertEquals(9, reclaimAndVerify(block));
    assertFalse(bm.isExcess(relief.getDatanodeDescriptor(), block));
  }

  @Test
  public void testReclaimsSameRackDuplicatesWhilePlacementNeedsRepair() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2, 3, 0, 0);
    place(block, "/b", 4, 5, 6);
    place(block, "/c", 7, 8);
    assertEquals(9, reclaimAndVerify(block));
    assertFalse(bm.isPlacementPolicySatisfied(block));
  }

  @Test
  public void testSuccessiveDeletionWithTwoMissingIndices() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 0);
    place(block, "/b", 2, 0);
    place(block, "/c", 3, 4, 5, 6);
    place(block, "/b", 7, 8).getDatanodeDescriptor().startDecommission();
    // Both missing indices must be outside the in-service view.
    for (DatanodeStorageInfo storage : bm.blocksMap.getStorages(block)) {
      if (block.getStorageBlockIndex(storage) >= 7) {
        storage.getDatanodeDescriptor().startDecommission();
      }
    }
    assertEquals(8, reclaimAndVerify(block));
  }

  @Test
  public void testPendingDeletionDoesNotRestoreMissingIndex() {
    BlockInfoStriped block = group(6);
    DatanodeStorageInfo source = place(block, "/a", 0);
    place(block, "/a", 1, 2);
    place(block, "/b", 3, 4);
    DatanodeStorageInfo pendingDeletion = place(block, "/b", 8);
    place(block, "/c", 5, 6, 7);
    DatanodeStorageInfo target = place(block, "/b", 0);
    ExcessRedundancyMap excess = (ExcessRedundancyMap)
        Whitebox.getInternalState(bm, "excessRedundancyMap");
    excess.add(pendingDeletion.getDatanodeDescriptor(), block);
    bm.processExtraRedundancyBlock(block, (short) 9,
        target.getDatanodeDescriptor(), source.getDatanodeDescriptor());
    assertFalse(bm.isExcess(source.getDatanodeDescriptor(), block));
    assertFalse(bm.isExcess(target.getDatanodeDescriptor(), block));
  }

  @Test
  public void testHintProtectsShortenedGroupWithMissingParityIndex() {
    BlockInfoStriped block = group(2);
    DatanodeStorageInfo source = place(block, "/a", 0);
    place(block, "/a", 1);
    place(block, "/b", 6, 7);
    DatanodeStorageInfo target = place(block, "/b", 0);
    place(block, "/b", 8).getDatanodeDescriptor().startDecommission();
    bm.processExtraRedundancyBlock(block, (short) 5,
        target.getDatanodeDescriptor(), source.getDatanodeDescriptor());
    assertFalse(bm.isExcess(source.getDatanodeDescriptor(), block));
    assertTrue(bm.isExcess(target.getDatanodeDescriptor(), block),
        "The target can be reclaimed to undo the unsafe hinted move");
  }

  @Test
  public void testGreedyFallbackKeepsProtectionWithMissingIndex() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2);
    place(block, "/b", 3, 4);
    place(block, "/c", 5, 6, 7);
    for (int i = 0; i < 8; i++) {
      place(block, "/a", 0);
    }
    place(block, "/b", 0);
    place(block, "/b", 8).getDatanodeDescriptor().startDecommission();
    assertEquals(9, reclaimAndVerify(block));
    assertEquals(6, survivors(block, live(block), "/a").size());
    assertEquals(6, survivors(block, live(block), "/b").size());
  }

  @Test
  public void testReclaimsOriginalsWhenReliefCopiesAreOnFullerNodes() {
    checkReliefCopyReclamation(true);
  }

  @Test
  public void testReclaimsOriginalsWhenReliefCopiesAreOnEmptierNodes() {
    checkReliefCopyReclamation(false);
  }

  private void checkReliefCopyReclamation(boolean reliefOnFullerNodes) {
    BlockInfoStriped block = group(6);
    place(block, "/c", 0, 1);
    place(block, "/b", 2, 3, 4, 5, 6, 7, 8);
    List<DatanodeStorageInfo> originals = live(block);
    List<DatanodeStorageInfo> relief = List.of(
        place(block, "/a", 2), place(block, "/a", 3),
        place(block, "/c", 4), place(block, "/c", 5));
    for (DatanodeStorageInfo storage : reliefOnFullerNodes ? relief : originals) {
      storage.setUtilizationForTesting(CAPACITY, CAPACITY - CAPACITY / 100,
          CAPACITY / 100, 0);
    }
    assertEquals(10, reclaimAndVerify(block), "Thirteen copies should reclaim to ten");
    assertFalse(bm.isExcess(relief.get(0).getDatanodeDescriptor(), block));
    assertFalse(bm.isExcess(relief.get(1).getDatanodeDescriptor(), block));
    Map<String, Integer> perRack = new HashMap<>();
    for (DatanodeStorageInfo storage : live(block)) {
      perRack.merge(storage.getDatanodeDescriptor().getNetworkLocation(), 1, Integer::sum);
    }
    assertEquals(Map.of("/a", 2, "/b", 4, "/c", 4), perRack);
    assertTrue(status(block, live(block)).isPlacementPolicySatisfied());
  }

  @Test
  public void testReported363LayoutIsReclaimed() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 6);
    place(block, "/b", 2, 3, 4, 5, 6, 7);
    place(block, "/c", 7, 8, 2);
    assertTrue(status(block, live(block)).isPlacementPolicySatisfied());
    assertTrue(reclaimAndVerify(block) < 12);
  }

  @Test
  public void testSameRackDuplicateReclaimedButNeverTheLastCopy() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2);
    place(block, "/b", 3, 4, 5, 4, 4);
    place(block, "/c", 6, 7, 8);
    assertEquals(9, reclaimAndVerify(block));
  }

  @Test
  public void testFullyProtectiveCopiesAreKeptWhileARackIsMissing() {
    // The topology has three racks, so protection is enabled. The group has
    // not yet reached /c; its existing cross-rack duplicates remain necessary.
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2, 3, 4, 5);
    place(block, "/b", 3, 4, 5, 6, 7, 8);
    assertEquals(12, reclaimAndVerify(block));
  }

  @Test
  public void testDecommissioningCopiesDoNotCountAsProtection() {
    BlockInfoStriped block = group(6);
    place(block, "/a", 0, 1, 2);
    place(block, "/b", 3, 4, 5, 0);
    place(block, "/c", 6, 7, 8);
    place(block, "/c", 0).getDatanodeDescriptor().startDecommission();
    assertEquals(9, reclaimAndVerify(block));
  }

  @Test
  public void testPartialBlockGroup() {
    BlockInfoStriped block = group(1);
    place(block, "/a", 0, 6);
    place(block, "/b", 7, 0);
    place(block, "/c", 8, 6);
    reclaimAndVerify(block);
  }

  @Test
  @Timeout(600)
  public void testRandomizedLayoutsNeverLoseDurability() {
    long seed = Long.getLong("ec.excess.seed", 0x18007L);
    Random random = new Random(seed);
    int trials = Integer.getInteger("ec.excess.trials", 750);
    int reclaimed = 0;
    Map<String, List<DatanodeStorageInfo>> nodes = new HashMap<>();
    Map<String, List<DatanodeStorageInfo>> leaving = new HashMap<>();
    for (int rackCount = 3; rackCount <= 5; rackCount++) {
      List<String> racks = new ArrayList<>();
      for (int r = 0; r < rackCount; r++) {
        String rack = "/" + (char) ('a' + r);
        racks.add(rack);
        if (!nodes.containsKey(rack)) {
          List<DatanodeStorageInfo> liveNodes = new ArrayList<>();
          List<DatanodeStorageInfo> departingNodes = new ArrayList<>();
          for (int i = 0; i < 45; i++) {
            liveNodes.add(storage(rack));
          }
          for (int i = 0; i < 4; i++) {
            DatanodeStorageInfo storage = storage(rack);
            storage.getDatanodeDescriptor().startDecommission();
            departingNodes.add(storage);
          }
          nodes.put(rack, liveNodes);
          leaving.put(rack, departingNodes);
        }
      }
      List<ErasureCodingPolicy> schemes = new ArrayList<>();
      for (ErasureCodingPolicy scheme : SystemErasureCodingPolicies.getPolicies()) {
        if (bm.getStriptedBlockPlacementPolicy().isEcRackFaultToleranceEnabled(scheme)) {
          schemes.add(scheme);
        }
      }
      assertFalse(schemes.isEmpty());
      for (int trial = 0; trial < trials; trial++) {
        ErasureCodingPolicy scheme = schemes.get(random.nextInt(schemes.size()));
        int realData = random.nextInt(4) == 0
            ? 1 + random.nextInt(scheme.getNumDataUnits()) : scheme.getNumDataUnits();
        BlockInfoStriped block = group(scheme, realData);
        String hot = racks.get(random.nextInt(racks.size()));
        double hotBias = random.nextDouble();
        Map<String, List<DatanodeStorageInfo>> free = new HashMap<>();
        Map<String, List<DatanodeStorageInfo>> freeLeaving = new HashMap<>();
        for (String rack : racks) {
          List<DatanodeStorageInfo> pool = new ArrayList<>(nodes.get(rack));
          Collections.shuffle(pool, random);
          free.put(rack, pool);
          List<DatanodeStorageInfo> departing = new ArrayList<>(leaving.get(rack));
          Collections.shuffle(departing, random);
          freeLeaving.put(rack, departing);
          for (DatanodeStorageInfo storage : pool) {
            long remaining = 1 + (long) (random.nextDouble() * (CAPACITY - 1));
            storage.setUtilizationForTesting(CAPACITY, CAPACITY - remaining, remaining, 0);
          }
        }
        for (int index = 0; index < block.getTotalBlockNum(); index++) {
          if (index >= realData && index < scheme.getNumDataUnits()) {
            continue;
          }
          List<DatanodeStorageInfo> departing = freeLeaving.get(hot);
          if (random.nextInt(8) == 0 && !departing.isEmpty()) {
            departing.remove(departing.size() - 1).addBlock(block,
                new Block(block.getBlockId() + index, 0, 1));
            continue;
          }
          int copies = 1 + (random.nextInt(3) == 0 ? random.nextInt(3) : 0);
          for (int c = 0; c < copies; c++) {
            String rack = c == 0 && random.nextDouble() < hotBias
                ? hot : racks.get(random.nextInt(racks.size()));
            List<DatanodeStorageInfo> pool = free.get(rack);
            if (!pool.isEmpty()) {
              pool.remove(pool.size() - 1).addBlock(block,
                  new Block(block.getBlockId() + index, 0, 1));
            }
          }
          if (random.nextInt(10) == 0) {
            departing = freeLeaving.get(racks.get(random.nextInt(racks.size())));
            if (!departing.isEmpty()) {
              departing.remove(departing.size() - 1).addBlock(block,
                  new Block(block.getBlockId() + index, 0, 1));
            }
          }
        }
        int before = live(block).size();
        try {
          if (reclaimAndVerify(block) < before) {
            reclaimed++;
          }
        } catch (AssertionError failure) {
          throw new AssertionError("seed=" + seed + " racks=" + rackCount
              + " trial=" + trial + " scheme=" + scheme.getName()
              + " realData=" + realData, failure);
        }
      }
    }
    assertTrue(reclaimed > 0, "The generator must exercise actual reclamation");
  }

  @Test
  public void testSeededLayoutsPreserveIndicesAndRackSurvivability() {
    Random random = new Random(0x18007);
    for (int trial = 0; trial < 120; trial++) {
      int realData = 1 + random.nextInt(6);
      BlockInfoStriped block = group(realData);
      for (int index = 0; index < 9; index++) {
        if (index >= realData && index < 6) {
          continue;
        }
        int copies = 1 + random.nextInt(3);
        for (int c = 0; c < copies; c++) {
          DatanodeStorageInfo storage = place(block,
              List.of("/a", "/b", "/c").get(random.nextInt(3)), index);
          if (random.nextInt(12) == 0) {
            storage.getDatanodeDescriptor().startDecommission();
          }
        }
      }
      reclaimAndVerify(block);
    }
  }
}
