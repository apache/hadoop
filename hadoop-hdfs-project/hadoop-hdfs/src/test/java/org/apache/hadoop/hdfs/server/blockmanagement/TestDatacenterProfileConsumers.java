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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.server.protocol.BlocksWithLocations.BlockWithLocations;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.net.StaticMapping;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(150)
public class TestDatacenterProfileConsumers {
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private String removedUuid;

  @BeforeEach
  public void start() throws Exception {
    StaticMapping.resetMap();
    Configuration c = TestBlockPlacementPolicyDatacenter.configuration(2, false);
    c.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    c.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 1024);
    c.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
    c.setInt(DFSConfigKeys.DFS_CLIENT_BLOCK_WRITE_RETRIES_KEY, 0);
    c.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(6)
        .racks(new String[]{"/rack1", "/rack1", "/rack2", "/rack2", "/rack3", "/rack4"})
        .hosts(new String[]{"profile-dn0", "profile-dn1", "profile-dn2", "profile-dn3",
            "profile-dn4", "profile-dn5"}).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (fs != null) {
        fs.close();
      }
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
      StaticMapping.resetMap();
    }
  }

  private void create(String path, long seed) throws Exception {
    DFSTestUtil.createFile(fs, new Path(path), 1024, (short) 3, seed);
    cluster.triggerBlockReports();
  }

  private void reversePrimary(boolean record) throws Exception {
    Configuration c = cluster.getConfiguration(0);
    c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc1");
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, record);
    restart();
  }

  private void restart() throws Exception {
    fs.close();
    cluster.restartNameNode();
    fs = cluster.getFileSystem();
    cluster.triggerBlockReports();
  }

  private List<LocatedBlock> blocks(String path) throws IOException {
    return fs.getClient().getLocatedBlocks(path, 0).getLocatedBlocks();
  }

  private long oldPrimaryCopies(LocatedBlock block) {
    return Arrays.stream(block.getLocations())
        .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count();
  }

  private void assertSavedPlacement(String path) throws Exception {
    BlockManager bm = cluster.getNamesystem().getBlockManager();
    for (LocatedBlock block : blocks(path)) {
      assertTrue(oldPrimaryCopies(block) >= 2, path + " " + block);
      cluster.getNamesystem().readLock(RwLockMode.BM);
      try {
        BlockInfo stored = bm.getStoredBlock(block.getBlock().getLocalBlock());
        assertTrue(bm.getBlockPlacementStatus(stored).isPlacementPolicySatisfied());
      } finally {
        cluster.getNamesystem().readUnlock(RwLockMode.BM, "testSavedBlockProfile");
      }
    }
  }

  @Test
  public void testNewBlocksAfterRenameAndGlobalChangeRetainSavedRequirements() throws Exception {
    create("/old", 31);
    assertTrue(fs.rename(new Path("/old"), new Path("/renamed")));
    reversePrimary(true);
    byte[] extra = new byte[1024];
    Arrays.fill(extra, (byte) 7);
    try (FSDataOutputStream out = fs.append(new Path("/renamed"))) {
      out.write(extra);
    }
    cluster.triggerBlockReports();
    assertEquals(2, blocks("/renamed").size());
    assertSavedPlacement("/renamed");
    byte[] expected = Arrays.copyOf(DFSTestUtil.calculateFileContentsFromSeed(31, 1024), 2048);
    System.arraycopy(extra, 0, expected, 1024, extra.length);
    assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, new Path("/renamed")));
    create("/old", 41); // Same old path now belongs to a new inode/profile.
    assertEquals(1, oldPrimaryCopies(blocks("/old").get(0)));
    BlockPlacementPolicy global =
        cluster.getNamesystem().getBlockManager().getBlockPlacementPolicy();
    assertFalse(global.verifyBlockPlacement(blocks("/renamed").get(0).getLocations(), 3)
        .isPlacementPolicySatisfied()); // A global-only consumer would now be wrong.
  }

  @Test
  public void testPipelineReplacementUsesSavedProfileThroughNameNodeRpc() throws Exception {
    DFSTestUtil.createFile(fs, new Path("/pipeline"), 512, (short) 3, 45);
    reversePrimary(true);
    try (FSDataOutputStream out = fs.append(new Path("/pipeline"))) {
      LocatedBlock original = blocks("/pipeline").get(0);
      int removed = -1;
      for (int i = 0; i < original.getLocations().length; i++) {
        if (original.getLocations()[i].getNetworkLocation().matches("/rack[12]")) {
          removed = i;
          break;
        }
      }
      assertTrue(removed >= 0);
      List<DatanodeInfo> remaining = new ArrayList<>();
      List<String> storageIds = new ArrayList<>();
      for (int i = 0; i < original.getLocations().length; i++) {
        if (i != removed) {
          remaining.add(original.getLocations()[i]);
          storageIds.add(original.getStorageIDs()[i]);
        }
      }
      String removedNodeUuid = original.getLocations()[removed].getDatanodeUuid();
      LocatedBlock replacement = cluster.getNameNodeRpc().getAdditionalDatanode(
          "/pipeline", fs.getClient().getFileInfo("/pipeline").getFileId(),
          original.getBlock(), remaining.toArray(DatanodeInfo.EMPTY_ARRAY),
          storageIds.toArray(new String[0]),
          new DatanodeInfo[]{original.getLocations()[removed]}, 1,
          fs.getClient().getClientName());
      assertEquals(3, replacement.getLocations().length);
      assertEquals(2, oldPrimaryCopies(replacement));
      assertTrue(Arrays.stream(replacement.getLocations()).noneMatch(dn ->
          dn.getDatanodeUuid().equals(removedNodeUuid)));
      out.write(17);
    }
    byte[] expected = Arrays.copyOf(DFSTestUtil.calculateFileContentsFromSeed(45, 512), 513);
    expected[512] = 17;
    assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, new Path("/pipeline")));
  }

  @Test
  public void testTruncateRecoveryRetainsSavedProfileAfterGlobalChange() throws Exception {
    DFSTestUtil.createFile(fs, new Path("/truncate"), 2048, (short) 3, 47);
    reversePrimary(true);
    fs.truncate(new Path("/truncate"), 1536);
    GenericTestUtils.waitFor(() -> {
      try {
        return fs.isFileClosed(new Path("/truncate"));
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 25000);
    cluster.triggerBlockReports();
    assertSavedPlacement("/truncate");
    assertArrayEquals(Arrays.copyOf(DFSTestUtil.calculateFileContentsFromSeed(47, 2048), 1536),
        DFSTestUtil.readFileBuffer(fs, new Path("/truncate")));
  }

  @Test
  public void testReconstructionAndExcessDeletionKeepSavedPrimaryAfterGlobalChange()
      throws Exception {
    create("/repair", 51);
    reversePrimary(true);
    DatanodeInfo lost = Arrays.stream(blocks("/repair").get(0).getLocations())
        .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).findFirst().orElseThrow();
    int index = -1;
    for (int i = 0; i < cluster.getDataNodes().size(); i++) {
      if (cluster.getDataNodes().get(i).getDatanodeUuid().equals(lost.getDatanodeUuid())) {
        index = i;
      }
    }
    assertTrue(index >= 0);
    removedUuid = lost.getDatanodeUuid();
    cluster.stopDataNode(index);
    BlockManagerTestUtil.noticeDeadDatanode(cluster.getNameNode(), lost.getXferAddr());
    awaitReplicas("/repair", 3);
    assertSavedPlacement("/repair");
    assertTrue(fs.setReplication(new Path("/repair"), (short) 4));
    awaitReplicas("/repair", 4);
    assertTrue(fs.setReplication(new Path("/repair"), (short) 3));
    awaitReplicas("/repair", 3);
    assertSavedPlacement("/repair");
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(51, 1024),
        DFSTestUtil.readFileBuffer(fs, new Path("/repair")));
  }

  private void awaitReplicas(String path, int expected) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        BlockManagerTestUtil.computeAllPendingWork(cluster.getNamesystem().getBlockManager());
        cluster.triggerHeartbeats();
        List<LocatedBlock> blocks = blocks(path);
        return blocks.stream().allMatch(b -> b.getLocations().length == expected
            && oldPrimaryCopies(b) >= 2
            && Arrays.stream(b.getLocations()).noneMatch(dn ->
            dn.getDatanodeUuid().equals(removedUuid)));
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 25000);
  }

  @Test
  public void testSnapshotOnlyBlocksRetainOriginalProfile() throws Exception {
    fs.mkdirs(new Path("/d"));
    create("/d/file", 61);
    fs.allowSnapshot(new Path("/d"));
    fs.createSnapshot(new Path("/d"), "original");
    reversePrimary(true);
    create("/d/file", 71);
    assertEquals(1, oldPrimaryCopies(blocks("/d/file").get(0)));
    assertSavedPlacement("/d/.snapshot/original/file");
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(61, 1024),
        DFSTestUtil.readFileBuffer(fs, new Path("/d/.snapshot/original/file")));
  }

  @Test
  public void testReplicationFloorAndConcatDoNotReinterpretProfiles() throws Exception {
    create("/target", 81);
    create("/same", 82);
    assertThrows(IOException.class, () -> fs.setReplication(new Path("/target"), (short) 2));
    assertEquals(3, fs.getFileStatus(new Path("/target")).getReplication());
    fs.concat(new Path("/target"), new Path[]{new Path("/same")});
    assertEquals(2048, fs.getFileStatus(new Path("/target")).getLen());
    reversePrimary(true);
    create("/different", 83);
    IOException rejected = assertThrows(IOException.class,
        () -> fs.concat(new Path("/target"), new Path[]{new Path("/different")}));
    assertTrue(rejected.getMessage().contains("identical recorded datacenter profiles"));
    assertTrue(fs.exists(new Path("/different")));
    assertEquals(2048, fs.getFileStatus(new Path("/target")).getLen());
  }

  @Test
  public void testLegacyMovementEnumerationSkipsProfiledBlocksOnly() throws Exception {
    create("/profiled", 91);
    List<LocatedBlock> protectedBlocks = blocks("/profiled");
    Set<Long> protectedIds = new HashSet<>();
    protectedBlocks.forEach(b -> protectedIds.add(b.getBlock().getBlockId()));
    reversePrimary(false);
    create("/ordinary", 92);
    List<DatanodeInfo> datanodes = new ArrayList<>();
    protectedBlocks.forEach(b -> datanodes.addAll(Arrays.asList(b.getLocations())));
    blocks("/ordinary").forEach(b -> datanodes.addAll(Arrays.asList(b.getLocations())));
    Set<String> seen = new HashSet<>();
    int offered = 0;
    for (DatanodeInfo dn : datanodes) {
      if (!seen.add(dn.getDatanodeUuid())) {
        continue;
      }
      for (BlockWithLocations b : cluster.getNameNodeRpc().getBlocks(dn, Long.MAX_VALUE, 0, 0, null)
          .getBlocks()) {
        assertFalse(protectedIds.contains(b.getBlock().getBlockId()));
        offered++;
      }
    }
    assertTrue(offered > 0, "Ordinary blocks must remain available to legacy movement clients");
  }

  @Test
  public void testDisablingEngineCannotSilentlyDowngradeRecordedFileWrites() throws Exception {
    create("/protected", 101);
    Configuration c = cluster.getConfiguration(0);
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    restart();
    IOException failure = assertThrows(IOException.class, () -> fs.append(new Path("/protected")));
    assertTrue(failure.getMessage().contains("disabled for a recorded"), failure.toString());
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(101, 1024),
        DFSTestUtil.readFileBuffer(fs, new Path("/protected")));
  }
}
