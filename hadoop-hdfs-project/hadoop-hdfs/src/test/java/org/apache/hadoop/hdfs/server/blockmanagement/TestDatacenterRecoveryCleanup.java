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

import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.BlockUCState;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState;
import org.apache.hadoop.hdfs.server.namenode.CacheManager;
import org.apache.hadoop.hdfs.server.namenode.CachedBlock;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.INodeFile;
import org.apache.hadoop.hdfs.server.namenode.ha.HAContext;
import org.apache.hadoop.hdfs.server.namenode.ha.HAState;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.util.LightWeightGSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Generation and deletion-ack boundaries of profiled recovery cleanup. */
public class TestDatacenterRecoveryCleanup {
  private FSNamesystem namesystem;
  private BlockManager manager;
  private DatanodeStorageInfo[] storages;
  private INodeFile owner;
  private BlockInfoContiguous block;
  private final Block old = new Block(42, 511, 1);

  @BeforeEach
  public void start() throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(org.apache.hadoop.hdfs.DFSConfigKeys.
        DFS_NAMENODE_CORRUPT_BLOCK_DELETE_IMMEDIATELY_ENABLED, false);
    namesystem = mock(FSNamesystem.class);
    when(namesystem.hasWriteLock()).thenReturn(true);
    when(namesystem.hasReadLock()).thenReturn(true);
    for (RwLockMode mode : RwLockMode.values()) {
      when(namesystem.hasWriteLock(mode)).thenReturn(true);
      when(namesystem.hasReadLock(mode)).thenReturn(true);
    }
    when(namesystem.isRunning()).thenReturn(true);
    HAContext context = mock(HAContext.class);
    HAState state = mock(HAState.class);
    when(state.shouldPopulateReplQueues()).thenReturn(true);
    when(context.getState()).thenReturn(state);
    when(namesystem.getHAContext()).thenReturn(context);
    CacheManager cache = mock(CacheManager.class);
    when(cache.getCachedBlocks()).thenReturn(new LightWeightGSet<CachedBlock, CachedBlock>(1));
    when(namesystem.getCacheManager()).thenReturn(cache);
    manager = new BlockManager(namesystem, false, conf);
    storages = DFSTestUtil.createDatanodeStorageInfos(new String[]{"/rack1", "/rack2", "/rack3"});
    for (DatanodeStorageInfo storage : storages) {
      DatanodeDescriptor node = storage.getDatanodeDescriptor();
      node.setAlive(true);
      storage.setBlockContentsStale(false);
      manager.getDatanodeManager().getDatanodeMap().put(node.getDatanodeUuid(), node);
      manager.getDatanodeManager().getNetworkTopology().add(node);
    }
    owner = mock(INodeFile.class);
    when(owner.getId()).thenReturn(7L);
    when(owner.hasDatacenterFilePolicy()).thenReturn(true);
    when(owner.getDatacenterFilePolicy()).thenReturn(
        DatacenterFilePolicy.synchronous("dc1", 2, Collections.singletonList("dc2")));
    when(namesystem.getBlockCollection(7)).thenReturn(owner);
    block = new BlockInfoContiguous(old, (short) 3);
    block.setBlockCollectionId(7);
    manager.blocksMap.addBlockCollection(block, owner);
    block.convertToBlockUnderConstruction(BlockUCState.UNDER_RECOVERY, storages);
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2], old, ReplicaState.RWR);
    block.setGenerationStamp(2);
    for (int i = 0; i < 2; i++) {
      storages[i].addBlock(block, block);
    }
  }

  @AfterEach
  public void stop() throws Exception {
    if (manager != null) {
      manager.close();
    }
  }

  private DatanodeStorageInfo[] participants() {
    return new DatanodeStorageInfo[]{storages[0], storages[1]};
  }

  private void deleted(long generation) throws Exception {
    manager.processIncrementalBlockReport(storages[2].getDatanodeDescriptor(),
        new StorageReceivedDeletedBlocks(new DatanodeStorage(storages[2].getStorageID()),
            new ReceivedDeletedBlockInfo[]{new ReceivedDeletedBlockInfo(
                new Block(42, 511, generation),
                ReceivedDeletedBlockInfo.BlockStatus.DELETED_BLOCK, null)}));
  }

  @Test
  public void testReportedStateIsRefreshedOnSameStorage() {
    assertEquals(ReplicaState.RWR, block.getUnderConstructionFeature().getStaleReplicas(2)
        .stream().filter(r -> r.getExpectedStorageLocation() == storages[2])
        .findFirst().orElseThrow().getState());
  }

  @ParameterizedTest
  @EnumSource(value = ReplicaState.class, names = {"RBW", "RWR"})
  public void testOldRecoveryReplicaExcludedUntilDeletionAcknowledged(ReplicaState state)
      throws Exception {
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2], old, state);
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    DatanodeDescriptor node = storages[2].getDatanodeDescriptor();
    assertTrue(manager.corruptReplicas.isReplicaCorrupt(block, node));
    assertNotNull(block.findStorageInfo(node));
    assertEquals(2, manager.countNodes(block).liveReplicas());
    deleted(1);
    assertNull(block.findStorageInfo(node));
    assertFalse(manager.corruptReplicas.isReplicaCorrupt(block, node));
    assertEquals(2, manager.countNodes(block).liveReplicas());
  }

  @ParameterizedTest
  @CsvSource({"RWR,2", "RWR,3", "RBW,2", "RBW,3"})
  public void testCurrentOrNewerRecoveryReplicaNotInvalidated(ReplicaState state, long generation)
      throws Exception {
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2],
        new Block(42, 511, generation), state);
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    assertFalse(manager.corruptReplicas.isReplicaCorrupt(block,
        storages[2].getDatanodeDescriptor()));
    assertNull(block.findStorageInfo(storages[2].getDatanodeDescriptor()));
  }

  @Test
  public void testReportedCurrentFinalizedReplicaSurvivesLostReply() throws Exception {
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2],
        new Block(42, 511, 2), ReplicaState.FINALIZED);
    storages[2].addBlock(block, block);
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    assertFalse(manager.corruptReplicas.isReplicaCorrupt(block,
        storages[2].getDatanodeDescriptor()));
    assertNotNull(block.findStorageInfo(storages[2].getDatanodeDescriptor()));
    assertEquals(3, manager.countNodes(block).liveReplicas());
  }

  @Test
  public void testNonProfiledRetainsNativeImmediateRemoval() throws Exception {
    when(owner.hasDatacenterFilePolicy()).thenReturn(false);
    when(owner.getDatacenterFilePolicy()).thenReturn(null);
    assertFalse(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    storages[2].addBlock(block, old);
    manager.markBlockReplicasAsCorrupt(old, block, 1, 511, participants());
    assertNull(block.findStorageInfo(storages[2].getDatanodeDescriptor()));
  }

  @Test
  public void testLateOldDeletionDoesNotRemoveCurrentHealthyLocation() throws Exception {
    storages[2].addBlock(block, block);
    deleted(1);
    assertNotNull(block.findStorageInfo(storages[2].getDatanodeDescriptor()));
    deleted(2);
    assertNull(block.findStorageInfo(storages[2].getDatanodeDescriptor()));
  }
  @ParameterizedTest
  @EnumSource(value = ReplicaState.class, names = {"RBW", "RWR"})
  public void testReplayRetainsOldReplicaAndRequeuesExactGenerationAfterQueueClear(
      ReplicaState state)
      throws Exception {
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2], old, state);
    when(namesystem.getFSDirectory()).thenReturn(
        mock(org.apache.hadoop.hdfs.server.namenode.FSDirectory.class));
    for (int i = 0; i < 2; i++) {
      block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[i],
          new Block(block), ReplicaState.FINALIZED);
    }
    manager.forceCompleteBlock(block);
    DatanodeDescriptor remote = storages[2].getDatanodeDescriptor();
    assertTrue(block.isComplete());
    assertNotNull(block.findStorageInfo(remote));
    assertTrue(manager.corruptReplicas.isReplicaCorrupt(block, remote));
    assertEquals(2, manager.countNodes(block).liveReplicas());
    manager.clearQueues();
    assertFalse(manager.containsInvalidateBlock(remote, old));
    manager.setInitializedReplQueues(true);
    assertEquals(1, manager.processMisReplicatedBlocks(Collections.singletonList(block)));
    assertTrue(manager.containsInvalidateBlock(remote, old));
    assertFalse(manager.containsInvalidateBlock(remote, block),
        "Requeued deletion must use the observed old generation, never current GS");
    deleted(old.getGenerationStamp());
    manager.clearQueues();
    manager.processMisReplicatedBlocks(Collections.singletonList(block));
    assertFalse(manager.containsInvalidateBlock(remote, old));
    assertNull(block.findStorageInfo(remote));
  }

  @Test
  public void testCurrentReportCancelsRequeuedOldGenerationExclusion() throws Exception {
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    manager.setInitializedReplQueues(true);
    block.convertToCompleteBlock();
    DatanodeDescriptor remote = storages[2].getDatanodeDescriptor();
    manager.processIncrementalBlockReport(remote,
        new StorageReceivedDeletedBlocks(new DatanodeStorage(storages[2].getStorageID()),
            new ReceivedDeletedBlockInfo[]{new ReceivedDeletedBlockInfo(new Block(block),
                ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK, null)}));
    assertFalse(manager.corruptReplicas.isReplicaCorrupt(block, remote));
    assertEquals(3, manager.countNodes(block).liveReplicas());
    manager.clearQueues();
    manager.processMisReplicatedBlocks(Collections.singletonList(block));
    assertFalse(manager.containsInvalidateBlock(remote, old));
    assertFalse(manager.containsInvalidateBlock(remote, block));
    deleted(1);
    assertNotNull(block.findStorageInfo(remote));
  }

  @Test
  public void testStaleReportsPostponeRequeuedDeletionUntilFresh() throws Exception {
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    block.convertToCompleteBlock();
    manager.setInitializedReplQueues(true);
    manager.clearQueues();
    DatanodeDescriptor remote = storages[2].getDatanodeDescriptor();
    storages[0].setBlockContentsStale(true);
    manager.processMisReplicatedBlocks(Collections.singletonList(block));
    assertFalse(manager.containsInvalidateBlock(remote, old));
    assertNotNull(block.findStorageInfo(remote));
    storages[0].setBlockContentsStale(false);
    manager.processMisReplicatedBlocks(Collections.singletonList(block));
    assertTrue(manager.containsInvalidateBlock(remote, old));
    assertFalse(manager.containsInvalidateBlock(remote, block));
  }

  @Test
  public void testOlderRecoveryPassCannotDowngradePerDatanodeGeneration() throws Exception {
    block.setGenerationStamp(3);
    Block reported = new Block(42, 511, 2);
    block.getUnderConstructionFeature().addReplicaIfNotPresent(storages[2],
        reported, ReplicaState.RWR);
    // The RWR pass knows GS2, while the following legacy pass still carries old GS1.
    assertTrue(manager.markDatacenterRecoveryReplicasAsCorrupt(old, block, participants()));
    block.convertToCompleteBlock();
    manager.setInitializedReplQueues(true);
    manager.clearQueues();
    manager.processMisReplicatedBlocks(Collections.singletonList(block));
    DatanodeDescriptor remote = storages[2].getDatanodeDescriptor();
    assertTrue(manager.containsInvalidateBlock(remote, reported));
    assertFalse(manager.containsInvalidateBlock(remote, old));
    assertFalse(manager.containsInvalidateBlock(remote, block));
  }

}
