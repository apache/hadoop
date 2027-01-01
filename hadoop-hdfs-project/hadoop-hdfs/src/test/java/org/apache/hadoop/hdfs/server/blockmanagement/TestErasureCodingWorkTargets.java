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
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor.BlockTargetPair;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.hdfs.server.blockmanagement.NumberReplicas.StoredReplicaState.DECOMMISSIONING;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

/** Tests that pending reconstruction receives only targets assigned a copy. */
public class TestErasureCodingWorkTargets {
  private ErasureCodingWork newWork(boolean leavingSource) {
    ErasureCodingPolicy policy = SystemErasureCodingPolicies.getByID(
        SystemErasureCodingPolicies.RS_6_3_POLICY_ID);
    BlockInfoStriped block = new BlockInfoStriped(new Block(
        Long.MIN_VALUE + 16, (long) policy.getCellSize() * 6, 1), policy);
    block.setBlockCollectionId(1);
    DatanodeDescriptor[] sources = new DatanodeDescriptor[9];
    byte[] indices = new byte[sources.length];
    List<DatanodeStorageInfo> storages = new ArrayList<>();
    for (int i = 0; i < sources.length; i++) {
      DatanodeStorageInfo storage = DFSTestUtil.createDatanodeStorageInfo(
          "source-" + i, "10.0.0." + (i + 1), "/rack1", "source-" + i);
      sources[i] = storage.getDatanodeDescriptor();
      indices[i] = (byte) i;
      storage.addBlock(block, new Block(block.getBlockId() + i, 0, 1));
      storages.add(storage);
    }
    if (leavingSource) {
      sources[0].startDecommission();
    }
    ErasureCodingWork work = new ErasureCodingWork("bp", block,
        mock(BlockCollection.class), sources, Arrays.asList(sources), storages,
        3, 0, indices, new byte[0], new byte[0], false);
    DatanodeStorageInfo[] targets = new DatanodeStorageInfo[3];
    for (int i = 0; i < targets.length; i++) {
      targets[i] = DFSTestUtil.createDatanodeStorageInfo(
          "target-" + i, "10.0.1." + (i + 1), "/rack2", "target-" + i);
    }
    work.setTargets(targets);
    return work;
  }

  @Test
  public void testOnlyLeavingServiceCopiesAreAwaited() {
    ErasureCodingWork work = newWork(true);
    DatanodeStorageInfo target = work.getTargets()[0];
    NumberReplicas replicas = new NumberReplicas();
    replicas.add(DECOMMISSIONING, 1);

    assertTrue(work.addTaskToDatanode(replicas));
    assertArrayEquals(new DatanodeStorageInfo[] {target}, work.getTargets());
    List<BlockTargetPair> tasks = work.getSrcNodes()[0]
        .getECReplicatedCommand(10);
    assertEquals(1, tasks.size());
    assertArrayEquals(work.getTargets(), tasks.get(0).targets);
  }

  @Test
  public void testNoWorkRetainsUnsuccessfulResult() {
    ErasureCodingWork work = newWork(false);
    NumberReplicas replicas = new NumberReplicas();
    replicas.add(DECOMMISSIONING, 1);

    assertFalse(work.addTaskToDatanode(replicas));
    assertEquals(0, work.getTargets().length);
    for (DatanodeDescriptor source : work.getSrcNodes()) {
      assertNull(source.getECReplicatedCommand(10));
    }
  }

  private BlockManager newBlockManager(ErasureCodingWork work)
      throws IOException {
    return newBlockManager(work, false);
  }

  private BlockManager newBlockManager(ErasureCodingWork work, boolean enhanced)
      throws IOException {
    HdfsConfiguration conf = new HdfsConfiguration();
    if (enhanced) {
      conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
          BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    }
    BlockManager manager = new BlockManager(mock(FSNamesystem.class), false,
        conf);
    NetworkTopology topology = manager.getDatanodeManager().getNetworkTopology();
    for (DatanodeDescriptor source : work.getSrcNodes()) {
      topology.add(source);
    }
    for (DatanodeStorageInfo target : work.getTargets()) {
      topology.add(target.getDatanodeDescriptor());
    }
    return manager;
  }

  @Test
  public void testBlockManagerCountsOnlyAssignedTargets() throws IOException {
    ErasureCodingWork work = newWork(true);
    DatanodeStorageInfo[] chosen = work.getTargets().clone();
    BlockManager manager = newBlockManager(work);
    assertEquals(8, manager.countNodes(work.getBlock()).liveReplicas());

    assertTrue(manager.validateReconstructionWork(work));

    assertEquals(Arrays.asList(chosen[0]),
        manager.pendingReconstruction.getTargets(work.getBlock()));
    assertEquals(1, manager.pendingReconstruction.getNumReplicas(work.getBlock()));
    assertEquals(1, chosen[0].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, chosen[1].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, chosen[2].getDatanodeDescriptor().getBlocksScheduled());
  }

  @Test
  public void testRackRepairKeepsOnlyOneTargetAndTask() throws IOException {
    ErasureCodingWork work = newWork(false);
    DatanodeDescriptor[] sources = work.getSrcNodes();
    for (int i = 0; i < sources.length; i++) {
      sources[i].setNetworkLocation(i < 4 ? "/rack1"
          : i < 7 ? "/rack2" : "/rack3");
    }
    DatanodeStorageInfo[] chosen = work.getTargets().clone();
    for (DatanodeStorageInfo target : chosen) {
      target.getDatanodeDescriptor().setNetworkLocation("/rack4");
    }
    work.setNotEnoughRack();
    BlockManager manager = newBlockManager(work);

    assertTrue(manager.validateReconstructionWork(work));

    assertArrayEquals(new DatanodeStorageInfo[]{chosen[0]}, work.getTargets());
    int tasksQueued = 0;
    for (DatanodeDescriptor source : sources) {
      List<BlockTargetPair> tasks = source.getECReplicatedCommand(10);
      if (tasks != null) {
        for (BlockTargetPair task : tasks) {
          tasksQueued++;
          assertArrayEquals(work.getTargets(), task.targets);
        }
      }
      assertEquals(0, source.getNumberOfBlocksToBeErasureCoded());
    }
    assertEquals(1, tasksQueued);
    assertEquals(Arrays.asList(chosen[0]),
        manager.pendingReconstruction.getTargets(work.getBlock()));
    assertEquals(1, manager.pendingReconstruction.getNumReplicas(work.getBlock()));
    assertEquals(1, chosen[0].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, chosen[1].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, chosen[2].getDatanodeDescriptor().getBlocksScheduled());
  }

  @Test
  public void testSkipsSuccessWithoutAssignedTargets() throws IOException {
    for (boolean nullTargets : new boolean[]{false, true}) {
      ErasureCodingWork work = spy(newWork(true));
      DatanodeStorageInfo[] chosen = work.getTargets().clone();
      BlockManager manager = newBlockManager(work);
      assertTrue(manager.neededReconstruction.add(work.getBlock(), 8, 0, 1, 9));
      doAnswer(inv -> {
        work.setTargets(nullTargets ? null : new DatanodeStorageInfo[0]);
        return true;
      }).when(work).addTaskToDatanode(any(NumberReplicas.class));

      GenericTestUtils.LogCapturer logs =
          GenericTestUtils.LogCapturer.captureLogs(BlockManager.LOG);
      try {
        assertFalse(manager.validateReconstructionWork(work));
        assertNull(work.getTargets());
        assertTrue(logs.getOutput().contains(
            "reported success without any targets"));
        assertTrue(logs.getOutput().contains(work.getBlock().toString()));
      } finally {
        logs.stopCapturing();
      }

      assertTrue(manager.neededReconstruction.contains(work.getBlock()));
      assertEquals(0,
          manager.pendingReconstruction.getNumReplicas(work.getBlock()));
      for (DatanodeStorageInfo target : chosen) {
        assertEquals(0, target.getDatanodeDescriptor().getBlocksScheduled());
      }
    }
  }

  @Test
  public void testIndexAwareRepairAwaitsOnlyUsefulTargets() throws IOException {
    ErasureCodingWork work = newWork(false);
    DatanodeDescriptor[] sources = work.getSrcNodes();
    for (int i = 0; i < sources.length; i++) {
      sources[i].setNetworkLocation(i < 4 ? "/rack1"
          : i < 7 ? "/rack2" : "/rack3");
    }
    DatanodeStorageInfo[] targets = work.getTargets().clone();
    for (DatanodeStorageInfo target : targets) {
      target.getDatanodeDescriptor().setNetworkLocation("/rack3");
    }
    BlockManager manager = newBlockManager(work, true);
    assertFalse(manager.isPlacementPolicySatisfied(work.getBlock()));
    assertTrue(manager.validateReconstructionWork(work));
    assertArrayEquals(new DatanodeStorageInfo[]{targets[0]}, work.getTargets());
    assertEquals(Arrays.asList(targets[0]),
        manager.pendingReconstruction.getTargets(work.getBlock()));
    assertEquals(1, targets[0].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, targets[1].getDatanodeDescriptor().getBlocksScheduled());
    assertEquals(0, targets[2].getDatanodeDescriptor().getBlocksScheduled());
  }

  @Test
  public void testUnverifiablePlacementSkipsRepairAndPendingAccounting()
      throws IOException {
    ErasureCodingWork work = newWork(false);
    DatanodeDescriptor[] sources = work.getSrcNodes();
    for (int i = 0; i < sources.length; i++) {
      sources[i].setNetworkLocation(i < 4 ? "/rack1"
          : i < 7 ? "/rack2" : "/rack3");
    }
    BlockManager manager = spy(newBlockManager(work, true));
    DatanodeStorageInfo[] targets = work.getTargets().clone();
    BlockPlacementStatus status = manager.getBlockPlacementStatus(work.getBlock(), targets);
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
    doReturn(status).when(manager).getBlockPlacementStatus(work.getBlock());
    assertFalse(manager.validateReconstructionWork(work));
    assertNull(work.getTargets());
    assertEquals(0, manager.pendingReconstruction.getNumReplicas(work.getBlock()));
    for (DatanodeStorageInfo target : targets) {
      assertEquals(0, target.getDatanodeDescriptor().getBlocksScheduled());
    }
    for (DatanodeDescriptor source : sources) {
      assertNull(source.getECReplicatedCommand(10));
    }
  }
}
