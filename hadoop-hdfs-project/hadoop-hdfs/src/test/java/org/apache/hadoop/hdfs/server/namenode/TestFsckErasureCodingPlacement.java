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

package org.apache.hadoop.hdfs.server.namenode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo.AdminStates;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.protocol.LocatedStripedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfoStriped;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManager;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyErasureCoding;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyRackFaultTolerant;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeStorageInfo;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.io.erasurecode.CodecUtil;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawErasureCoderFactory;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/** Exercises the placement warning in the operator-facing fsck report. */
@Tag("slow")
@Timeout(90)
public class TestFsckErasureCodingPlacement {

  @Test
  public void testReportsRackUnsafePlacement(@TempDir java.nio.file.Path baseDir)
      throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 1);
  }

  @Test
  public void testDefaultPolicyRetainsLegacyFsckResult(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 0,
        null, null);
  }

  @Test
  public void testCustomPolicyRetainsLegacyFsckResult(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 0,
        null, CustomEcPlacementPolicy.class);
  }

  public static class CustomEcPlacementPolicy
      extends BlockPlacementPolicyRackFaultTolerant {
  }

  @Test
  public void testUndersizedTopologyRetainsLegacyFsckResult(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r2"};
    checkPlacement(baseDir, racks, Map.of("/r1", 5, "/r2", 4), 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMissingEcGroupDoesNotDependOnPlacementPolicy(boolean enhanced,
      @TempDir java.nio.file.Path baseDir) throws Exception {
    HdfsConfiguration conf = new HdfsConfiguration();
    if (enhanced) {
      conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
          BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    }
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);
    ErasureCodingPolicy policy = StripedFileTestUtil.getDefaultECPolicy();
    String[] racks = {"/a", "/a", "/a", "/a", "/a", "/b", "/b", "/b", "/b"};
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(racks.length).racks(racks).build()) {
      cluster.waitActive();
      BlockManager manager = cluster.getNamesystem().getBlockManager();
      BlockManagerTestUtil.stopRedundancyThread(manager);
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        fs.enableErasureCodingPolicy(policy.getName());
        fs.setErasureCodingPolicy(new Path("/"), policy.getName());
        Path file = new Path("/unrecoverable");
        DFSTestUtil.createFile(fs, file,
            (long) policy.getCellSize() * policy.getNumDataUnits(), (short) 1, 0L);
        LocatedStripedBlock located = (LocatedStripedBlock)
            fs.getClient().getLocatedBlocks(file.toString(), 0).get(0);
        BlockInfoStriped stored = (BlockInfoStriped)
            manager.getStoredBlock(located.getBlock().getLocalBlock());
        for (int i = 0; i <= policy.getNumParityUnits(); i++) {
          DatanodeID id = cluster.getDataNodes().get(0).getDatanodeId();
          cluster.stopDataNode(id.getXferAddr());
          cluster.setDataNodeDead(id);
        }
        GenericTestUtils.waitFor(() -> {
          cluster.getNamesystem().readLock(RwLockMode.BM);
          try {
            return manager.countNodes(stored).liveReplicas()
                == policy.getNumDataUnits() - 1;
          } finally {
            cluster.getNamesystem().readUnlock(RwLockMode.BM, "waitForMissingEcGroup");
          }
        }, 100, 10000);
        String output = DFSTestUtil.runFsck(conf, 1, true,
            file.toString(), "-files", "-blocks");
        assertTrue(output.contains("Live_repl=" + (policy.getNumDataUnits() - 1)),
            output);
        assertTrue(output.contains("Under-erasure-coded block groups:\t0"), output);
      }
    }
  }

  @Test
  public void testAcceptsRackSafePlacement(@TempDir java.nio.file.Path baseDir)
      throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 3, "/r2", 3, "/r3", 3), 0);
  }

  private static void checkPlacement(java.nio.file.Path baseDir, String[] racks,
      Map<String, Integer> expectedRackCounts, int expectedWarnings) throws Exception {
    checkPlacement(baseDir, racks, expectedRackCounts, expectedWarnings, null);
  }

  @Test
  public void testIgnoresDecommissioningReliefCopy(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 1,
        AdminStates.DECOMMISSION_INPROGRESS);
  }

  @Test
  public void testCountsMaintenanceReliefCopy(@TempDir java.nio.file.Path baseDir)
      throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 0,
        AdminStates.IN_MAINTENANCE);
  }

  private static void checkPlacement(java.nio.file.Path baseDir, String[] racks,
      Map<String, Integer> expectedRackCounts, int expectedWarnings,
      AdminStates reliefState) throws Exception {
    checkPlacement(baseDir, racks, expectedRackCounts, expectedWarnings,
        reliefState, BlockPlacementPolicyErasureCoding.class);
  }

  private static void checkPlacement(java.nio.file.Path baseDir, String[] racks,
      Map<String, Integer> expectedRackCounts, int expectedWarnings,
      AdminStates reliefState, Class<? extends BlockPlacementPolicy> placementPolicy)
      throws Exception {
    HdfsConfiguration conf = new HdfsConfiguration();
    if (placementPolicy != null) {
      conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
          placementPolicy, BlockPlacementPolicy.class);
    }
    ErasureCodingPolicy policy = StripedFileTestUtil.getDefaultECPolicy();
    long length = (long) policy.getCellSize() * policy.getNumDataUnits();
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 2L * policy.getCellSize());
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);

    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(racks.length).racks(racks).build()) {
      cluster.waitActive();
      // Keep the placement stable until fsck has inspected it.
      BlockManagerTestUtil.stopRedundancyThread(cluster.getNamesystem().getBlockManager());
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        Path dir = new Path("/ec");
        Path file = new Path(dir, "one-stripe");
        fs.mkdirs(dir);
        fs.enableErasureCodingPolicy(policy.getName());
        fs.setErasureCodingPolicy(dir, policy.getName());
        DFSTestUtil.createFile(fs, file, length, (short) 1, 0L);

        LocatedBlocks groups = fs.getClient().getLocatedBlocks(file.toString(), 0);
        assertEquals(1, groups.locatedBlockCount());
        LocatedStripedBlock group = (LocatedStripedBlock) groups.get(0);
        Map<String, Integer> actualRackCounts = new HashMap<>();
        for (DatanodeInfo location : group.getLocations()) {
          actualRackCounts.merge(location.getNetworkLocation(), 1, Integer::sum);
        }
        assertEquals(expectedRackCounts, actualRackCounts);
        Set<Byte> indices = new HashSet<>();
        for (byte index : group.getBlockIndices()) {
          indices.add(index);
        }
        assertEquals(racks.length, indices.size());

        if (reliefState != null) {
          addReliefCopy(cluster, conf, group, reliefState);
        }
        BlockManager manager = NameNodeAdapterMockitoUtil.spyOnBlockManager(
            cluster.getNameNode());
        BlockInfoStriped stored = (BlockInfoStriped)
            manager.getStoredBlock(group.getBlock().getLocalBlock());
        String output = DFSTestUtil.runFsck(conf, 0, true, file.toString(), "-files", "-blocks");
        assertTrue(output.contains("Unsatisfactory placement block groups:\t" + expectedWarnings),
            output);
        assertEquals(expectedWarnings > 0,
            output.contains("Replica placement policy is violated"), output);
        if (manager.isEcRackFaultToleranceEnabled(stored)) {
          verify(manager).getBlockPlacementStatus(stored);
        } else {
          verify(manager, never()).getBlockPlacementStatus(stored);
        }
      }
    }
  }

  private static void addReliefCopy(MiniDFSCluster cluster, HdfsConfiguration conf,
      LocatedStripedBlock group, AdminStates state) throws Exception {
    cluster.startDataNodes(conf, 1, true, null, new String[]{"/r3"}, null, null);
    cluster.waitActive();
    FSNamesystem namesystem = cluster.getNamesystem();
    BlockManager manager = namesystem.getBlockManager();
    namesystem.writeLock(RwLockMode.GLOBAL);
    try {
      BlockInfoStriped stored = (BlockInfoStriped)
          manager.getStoredBlock(group.getBlock().getLocalBlock());
      int sourceIndex = -1;
      for (DatanodeStorageInfo storage : manager.getStorages(stored)) {
        if (storage.getDatanodeDescriptor().getNetworkLocation().equals("/r1")) {
          sourceIndex = stored.getStorageBlockIndex(storage);
          break;
        }
      }
      assertTrue(sourceIndex >= 0);
      DatanodeDescriptor target = manager.getDatanodeManager().getDatanode(
          cluster.getDataNodes().get(cluster.getDataNodes().size() - 1)
              .getDatanodeId());
      target.getStorageInfos()[0].addBlock(stored, new Block(
          stored.getBlockId() + sourceIndex, 0, stored.getGenerationStamp()));
      if (state == AdminStates.IN_MAINTENANCE) {
        target.setInMaintenance();
      } else {
        target.startDecommission();
      }
      assertTrue(manager.getStorages(stored).length > group.getLocations().length);
    } finally {
      namesystem.writeUnlock(RwLockMode.GLOBAL, "addReliefCopy");
    }
  }
}
