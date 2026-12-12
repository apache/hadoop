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
import java.io.UncheckedIOException;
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
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.INodeFile;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.io.erasurecode.CodecUtil;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawErasureCoderFactory;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies real copies, excess deletion, fsck, and restart as one repair path. */
@Tag("slow")
@Timeout(180)
public class TestErasureCodingPlacementEndToEnd {
  @Test
  public void testRepairConvergesAndSurvivesRestart(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    runRepair(baseDir, false, false);
  }

  @Test
  public void testRuntimeOptInRechecksExistingGroups(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    runRepair(baseDir, true, false);
  }

  @Test
  public void testRackThresholdRechecksExistingGroups(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    runRepair(baseDir, false, true);
  }

  private static void runRepair(java.nio.file.Path baseDir, boolean activateLater,
      boolean growToThreshold) throws Exception {
    HdfsConfiguration conf = new HdfsConfiguration();
    ErasureCodingPolicy ec = StripedFileTestUtil.getDefaultECPolicy();
    if (!activateLater) {
      conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
          BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    }
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 2L * ec.getCellSize());
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_CONSIDERLOAD_KEY, false);
    String[] racks = growToThreshold
        ? new String[]{"/a", "/a", "/a", "/a", "/a", "/b", "/b", "/b", "/b"}
        : new String[]{"/a", "/a", "/a", "/a", "/b", "/b", "/b", "/c", "/c"};
    Path file = new Path("/striped");
    byte[] expected = StripedFileTestUtil.generateBytes(
        ec.getCellSize() * ec.getNumDataUnits());
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(racks.length).racks(racks).build()) {
      cluster.waitActive();
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        fs.enableErasureCodingPolicy(ec.getName());
        fs.setErasureCodingPolicy(new Path("/"), ec.getName());
        DFSTestUtil.writeFile(fs, file, expected);
        BlockInfoStriped block = block(cluster, file);
        BlockManager bm = cluster.getNamesystem().getBlockManager();
        boolean initiallyEnhanced = !activateLater && !growToThreshold;
        assertEquals(!initiallyEnhanced,
            bm.getBlockPlacementStatus(block).isPlacementPolicySatisfied());
        String before = DFSTestUtil.runFsck(conf, 0, true, file.toString(),
            "-files", "-blocks");
        assertTrue(before.contains("Unsatisfactory placement block groups:\t"
            + (initiallyEnhanced ? 1 : 0)), before);

        // A free node in the underfilled rack makes a one-copy repair feasible.
        String[] addedRacks = growToThreshold
            ? new String[]{"/c", "/c", "/c"} : new String[]{"/c"};
        cluster.startDataNodes(conf, addedRacks.length, true, null,
            addedRacks, null, null);
        cluster.waitActive();
        if (activateLater) {
          // Refresh the same BlockManager policy instance used by NameNode
          // reconfiguration; unchanged block reports must not be required.
          conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
              BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
          bm.refreshBlockPlacementPolicy(conf);
        }
        GenericTestUtils.waitFor(() -> settled(cluster, file), 100, 60000);
        assertArrayEquals(expected, DFSTestUtil.readFileAsBytes(fs, file));
        assertRackSurvivors(cluster, file);
        String after = DFSTestUtil.runFsck(conf, 0, true, file.toString(),
            "-files", "-blocks");
        assertTrue(after.contains("Unsatisfactory placement block groups:\t0"),
            after);

        // Repeated startup-style scans must not undo the repair or enqueue work.
        for (int pass = 0; pass < 5; pass++) {
          FSNamesystem ns = cluster.getNamesystem();
          ns.writeLock(RwLockMode.GLOBAL);
          try {
            ns.getBlockManager().processMisReplicatedBlock(block);
            assertEquals(0, ns.getBlockManager().pendingReconstruction
                .getNumReplicas(block));
            assertTrue(ns.getBlockManager().isPlacementPolicySatisfied(block));
          } finally {
            ns.writeUnlock(RwLockMode.GLOBAL, "verifyStableRepair");
          }
        }
      }
      cluster.restartNameNode(true);
      cluster.waitActive();
      GenericTestUtils.waitFor(() -> settled(cluster, file), 100, 60000);
      assertRackSurvivors(cluster, file);
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        assertArrayEquals(expected, DFSTestUtil.readFileAsBytes(fs, file));
      }
    }
  }

  private static BlockInfoStriped block(MiniDFSCluster cluster, Path file) {
    try {
      INodeFile inode = cluster.getNamesystem().getFSDirectory()
          .getINode(file.toString()).asFile();
      return (BlockInfoStriped) inode.getBlocks()[0];
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static boolean settled(MiniDFSCluster cluster, Path file) {
    FSNamesystem ns = cluster.getNamesystem();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      BlockInfoStriped block = block(cluster, file);
      BlockManager bm = ns.getBlockManager();
      return bm.blocksMap.numNodes(block) == block.getRealTotalBlockNum()
          && bm.countNodes(block).excessReplicas() == 0
          && bm.pendingReconstruction.getNumReplicas(block) == 0
          && bm.isPlacementPolicySatisfied(block);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkRepairSettled");
    }
  }

  private static void assertRackSurvivors(MiniDFSCluster cluster, Path file) {
    FSNamesystem ns = cluster.getNamesystem();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      BlockInfoStriped block = block(cluster, file);
      Map<Byte, Set<String>> copies = new HashMap<>();
      for (DatanodeStorageInfo storage : ns.getBlockManager().getStorages(block)) {
        copies.computeIfAbsent(block.getStorageBlockIndex(storage),
            k -> new HashSet<>()).add(storage.getDatanodeDescriptor()
                .getNetworkLocation());
      }
      for (String lostRack : Set.of("/a", "/b", "/c")) {
        long survivors = copies.values().stream()
            .filter(racks -> racks.stream().anyMatch(r -> !r.equals(lostRack)))
            .count();
        assertTrue(survivors >= block.getRealDataBlockNum(), lostRack);
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkRackSurvivors");
    }
  }
}
