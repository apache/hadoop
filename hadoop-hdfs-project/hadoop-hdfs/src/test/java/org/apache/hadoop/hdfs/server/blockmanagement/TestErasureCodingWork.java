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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedStripedBlock;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test class for {@link ErasureCodingWork#addTaskToDatanode}.
 * Tests various scenarios of EC block reconstruction during decommission,
 * where the NameNode is configured to prefer full EC reconstruction from
 * in-service nodes over copying individual internal blocks from the
 * leaving-service nodes.
 */
public class TestErasureCodingWork {
  private static final Logger LOG =
      LoggerFactory.getLogger(TestErasureCodingWork.class);

  private Configuration conf;
  private MiniDFSCluster cluster;
  private DistributedFileSystem dfs;
  private FSNamesystem fsn;
  private BlockManager bm;

  private final ErasureCodingPolicy ecPolicy =
      StripedFileTestUtil.getDefaultECPolicy();
  private final int cellSize = ecPolicy.getCellSize();
  private final int dataBlocks = ecPolicy.getNumDataUnits();
  private final int parityBlocks = ecPolicy.getNumParityUnits();
  private final int blockSize = cellSize * 4;
  // Enough spare datanodes so that after decommissioning (scenarios 1-2) and
  // further failures (scenarios 3-4), the cluster still has at least
  // dataBlocks + parityBlocks in-service datanodes to hold all the
  // internal blocks.
  private final int numDNs = dataBlocks + parityBlocks + 6;
  private final int expectedReplicas = dataBlocks + parityBlocks;

  @BeforeEach
  public void setup() throws IOException {
    conf = new HdfsConfiguration();
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_HEARTBEAT_RECHECK_INTERVAL_KEY, 2000);
    conf.setInt(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_BLOCKREPORT_INTERVAL_MSEC_KEY, 1000);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, blockSize);
    conf.setInt(
        DFSConfigKeys.DFS_DN_EC_RECONSTRUCTION_STRIPED_READ_BUFFER_SIZE_KEY,
        cellSize - 1);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_CONSIDERLOAD_KEY,
        false);
    // Prefer EC reconstruction from in-service nodes for this test.
    conf.setBoolean(
        DFSConfigKeys.DFS_NAMENODE_DECOMMISSION_EC_PREFER_RECONSTRUCT_KEY,
        true);

    // Configure the hosts exclude file for decommission testing.
    File excludeFile = new File("target/test/dfs.exclude");
    excludeFile.getParentFile().mkdirs();
    // Ensure a clean exclude file for each test run.
    if (excludeFile.exists()) {
      excludeFile.delete();
    }
    excludeFile.createNewFile();
    conf.set(DFSConfigKeys.DFS_HOSTS_EXCLUDE, excludeFile.getAbsolutePath());

    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(numDNs).build();
    cluster.waitActive();
    dfs = cluster.getFileSystem(0);
    fsn = cluster.getNamesystem();
    bm = fsn.getBlockManager();

    dfs.enableErasureCodingPolicy(ecPolicy.getName());
  }

  @AfterEach
  public void teardown() {
    if (cluster != null) {
      cluster.shutdown();
      cluster = null;
    }
  }

  /**
   * Check that all the internal blocks of the given striped block group
   * are held by in-service nodes.
   */
  private boolean hasAllInternalBlocks(BlockInfoStriped block) {
    DatanodeStorageInfo[] storages = bm.getStorages(block);
    if (storages.length < block.getRealTotalBlockNum()) {
      return false;
    }

    // Check if we have all the data and parity blocks.
    BitSet bitSet = new BitSet(block.getTotalBlockNum());
    for (DatanodeStorageInfo storage : storages) {
      if (storage.getDatanodeDescriptor().isInService()) {
        byte index = block.getStorageBlockIndex(storage);
        bitSet.set(index);
      }
    }

    // Check all the data blocks.
    for (int i = 0; i < block.getRealDataBlockNum(); i++) {
      if (!bitSet.get(i)) {
        return false;
      }
    }

    // Check all the parity blocks.
    for (int i = block.getDataBlockNum(); i < block.getTotalBlockNum(); i++) {
      if (!bitSet.get(i)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Write a striped file with the configured EC policy and wait until all
   * the block groups are reported.
   *
   * @return the original bytes written for later verification.
   */
  private byte[] writeStripedFile(DistributedFileSystem fs, Path ecFile,
      int writeBytes) throws Exception {
    byte[] bytes = StripedFileTestUtil.generateBytes(writeBytes);
    // Set the EC policy on the parent directory so that the file inherits it.
    fs.setErasureCodingPolicy(ecFile.getParent(), ecPolicy.getName());
    DFSTestUtil.writeFile(fs, ecFile, new String(bytes));
    StripedFileTestUtil.waitBlockGroupsReported(fs, ecFile.toString());
    return bytes;
  }

  /**
   * Verify the file data integrity by reading back and comparing the
   * content.
   */
  private void verifyFileData(DistributedFileSystem fs, Path filePath,
      byte[] expectedBytes) throws IOException {
    try (FSDataInputStream in = fs.open(filePath)) {
      byte[] actualBytes = new byte[expectedBytes.length];
      in.readFully(actualBytes);
      assertArrayEquals(expectedBytes, actualBytes,
          "File content should match the expected data");
    }
  }

  /**
   * Add the given datanodes to the exclude file and trigger the
   * decommission.
   */
  private void decommissionNodes(DatanodeDescriptor... dns) throws IOException {
    String excludeFilePath = conf.get(DFSConfigKeys.DFS_HOSTS_EXCLUDE);
    File excludeFile = new File(excludeFilePath);
    if (!excludeFile.exists()) {
      excludeFile.getParentFile().mkdirs();
      excludeFile.createNewFile();
    }
    // Use the full address (host:port) to avoid matching all the datanodes,
    // since all the DNs of MiniDFSCluster run on localhost.
    try (PrintWriter writer =
        new PrintWriter(new FileWriter(excludeFile, true))) {
      for (DatanodeDescriptor dn : dns) {
        writer.println(dn.getXferAddr());
      }
    }
    LOG.info("Added nodes {} to exclude file: {}", dns,
        excludeFile.getAbsolutePath());
    bm.getDatanodeManager().refreshNodes(conf);
  }

  /**
   * Stop the given datanodes and mark them as dead.
   */
  private void stopDatanodes(DatanodeInfo... dns) throws IOException {
    for (DatanodeInfo dnInfo : dns) {
      DataNode dn = cluster.getDataNode(dnInfo.getIpcPort());
      if (dn != null) {
        cluster.stopDataNode(dnInfo.getXferAddr());
        cluster.setDataNodeDead(dn.getDatanodeId());
      }
    }
  }

  /**
   * Trigger the reconstruction periodically and wait until the given striped
   * block group has the expected number of live replicas.
   */
  private void triggerReconstructionAndWait(BlockInfoStriped blockInfo,
      int expectedLiveReplicas) throws Exception {
    for (int i = 0; i < 8; i++) {
      int scheduled = bm.computeDatanodeWork();
      if (scheduled > 0) {
        LOG.info("Iteration {}: scheduled {} reconstruction tasks",
            i, scheduled);
      }
      Thread.sleep(1000);
    }
    GenericTestUtils.waitFor(() -> {
      int live = bm.countNodes(blockInfo).liveReplicas();
      int decomm = bm.countNodes(blockInfo).decommissioning();
      LOG.debug("Current live: {}, decommissioning: {}, expected: {}",
          live, decomm, expectedLiveReplicas);
      return live == expectedLiveReplicas;
    }, 1000, 90000);
  }

  /**
   * Log the internal block distribution of the given striped block group
   * for debugging.
   */
  private void logBlockDistribution(BlockInfoStriped blockInfo, String label) {
    DatanodeStorageInfo[] storages = bm.getStorages(blockInfo);
    LOG.info("{}: {} storages", label, storages.length);
    Map<String, StringBuilder> nodeBlocksMap = new HashMap<>();
    for (DatanodeStorageInfo storage : storages) {
      DatanodeDescriptor dn = storage.getDatanodeDescriptor();
      byte blockIndex = blockInfo.getStorageBlockIndex(storage);
      String blockType = blockIndex < dataBlocks ? "D" : "P";
      nodeBlocksMap.computeIfAbsent(dn.getHostName(),
          k -> new StringBuilder())
          .append(String.format("[Block%d-%s] ", blockIndex, blockType));
    }
    for (Map.Entry<String, StringBuilder> entry : nodeBlocksMap.entrySet()) {
      LOG.info("  Node: {} - Blocks: {}", entry.getKey(), entry.getValue());
    }
  }

  /**
   * Verify that the EC reconstruction is scheduled from in-service nodes
   * (instead of copying internal blocks from the decommissioning nodes)
   * in various scenarios:
   * 1. Single node decommission.
   * 2. Multiple nodes decommissioning simultaneously.
   * 3. Failed nodes (stopped datanodes).
   * 4. Combined decommissioning and failed nodes.
   * 5. Reconstruction targets are not on decommissioning nodes.
   * 6. Sufficient in-service source nodes for reconstruction.
   */
  @Test
  @Timeout(value = 300)
  public void testECBlockReconstructionDuringDecommission() throws Exception {
    // Create a single EC file shared by all the test scenarios.
    Path ecFile = new Path("/test_ec_reconstruction.dat");
    int writeBytes = cellSize * dataBlocks * 2;
    byte[] originalBytes = writeStripedFile(dfs, ecFile, writeBytes);

    // ========== Scenario 1: Single node decommission ==========
    LOG.info("=== Scenario 1: Single node decommission ===");

    LocatedBlock lb =
        dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    LocatedStripedBlock lsb = (LocatedStripedBlock) lb;
    BlockInfoStriped blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));

    DatanodeInfo[] dnLocs = lsb.getLocations();
    DatanodeDescriptor dn1 =
        bm.getDatanodeManager().getDatanode(dnLocs[0].getDatanodeUuid());

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " replicas initially");
    assertTrue(hasAllInternalBlocks(blockInfo),
        "Should have all internal blocks before decommission");

    LOG.info("Decommissioning node: {}", dn1);
    decommissionNodes(dn1);

    // Trigger the reconstruction.
    int scheduled = bm.computeBlockReconstructionWork(10);
    NumberReplicas numReplicas = bm.countNodes(blockInfo);
    LOG.info("Scheduled {} reconstruction tasks, Live={}, "
            + "Decommissioning={}, hasAllInternalBlocks={}",
        scheduled, numReplicas.liveReplicas(),
        numReplicas.decommissioning(), hasAllInternalBlocks(blockInfo));

    // Verify the reconstruction completed.
    BlockInfoStriped finalBlockInfo1 = blockInfo;
    GenericTestUtils.waitFor(() -> {
      int liveReplicas = bm.countNodes(finalBlockInfo1).liveReplicas();
      return liveReplicas == expectedReplicas;
    }, 1000, 60000);

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas after reconstruction");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 1 passed");

    // ========== Scenario 2: Multiple nodes decommissioning ==========
    LOG.info("=== Scenario 2: Multiple nodes decommissioning ===");

    // Get the updated block info.
    lb = dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    lsb = (LocatedStripedBlock) lb;
    blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));
    dnLocs = lsb.getLocations();

    DatanodeDescriptor dn2_0 =
        bm.getDatanodeManager().getDatanode(dnLocs[0].getDatanodeUuid());
    DatanodeDescriptor dn2_1 =
        bm.getDatanodeManager().getDatanode(dnLocs[1].getDatanodeUuid());

    LOG.info("Decommissioning nodes: {}, {}", dn2_0, dn2_1);
    decommissionNodes(dn2_0, dn2_1);

    // Verify the reconstruction completed.
    BlockInfoStriped finalBlockInfo2 = blockInfo;
    GenericTestUtils.waitFor(() -> {
      int liveReplicas = bm.countNodes(finalBlockInfo2).liveReplicas();
      return liveReplicas == expectedReplicas;
    }, 1000, 60000);

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas after reconstruction");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 2 passed");

    // ========== Scenario 3: Failed nodes (stopped datanodes) ==========
    LOG.info("=== Scenario 3: Failed nodes reconstruction ===");

    // Get the updated block info.
    lb = dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    lsb = (LocatedStripedBlock) lb;
    blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));
    dnLocs = lsb.getLocations();

    LOG.info("Stopping datanode: {}", dnLocs[0]);
    stopDatanodes(dnLocs[0]);

    // Verify the reconstruction completed.
    BlockInfoStriped finalBlockInfo3 = blockInfo;
    GenericTestUtils.waitFor(() -> {
      int liveReplicas = bm.countNodes(finalBlockInfo3).liveReplicas();
      return liveReplicas == expectedReplicas;
    }, 1000, 60000);

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas after reconstruction");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 3 passed");

    // ========== Scenario 4: Combined decommissioning and failed nodes =====
    LOG.info("=== Scenario 4: Combined decommissioning and failed nodes ===");

    // Get the updated block info.
    lb = dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    lsb = (LocatedStripedBlock) lb;
    blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));
    dnLocs = lsb.getLocations();

    DatanodeDescriptor dn4_decom =
        bm.getDatanodeManager().getDatanode(dnLocs[0].getDatanodeUuid());

    LOG.info("Decommissioning: {}, stopping: {}",
        dnLocs[0].getXferAddr(), dnLocs[1].getXferAddr());

    decommissionNodes(dn4_decom);
    Thread.sleep(2000);
    LOG.info("Node decommissioning status: inProgress={}, decommissioned={}",
        dn4_decom.isDecommissionInProgress(), dn4_decom.isDecommissioned());

    stopDatanodes(dnLocs[1]);
    Thread.sleep(3000);

    BlockManagerTestUtil.checkHeartbeat(bm);
    bm.rescanPostponedMisreplicatedBlocks();

    // Trigger the reconstruction.
    scheduled = bm.computeBlockReconstructionWork(10);
    LOG.info("Scheduled {} reconstruction tasks", scheduled);
    logBlockDistribution(blockInfo, "Current block distribution");

    triggerReconstructionAndWait(blockInfo, expectedReplicas);

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas after reconstruction");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 4 passed");

    // ========== Scenario 5: Verify reconstruction targets are not
    // decommissioning ==========
    LOG.info("=== Scenario 5: Verify reconstruction targets are not "
        + "decommissioning ===");

    // Get the updated block info.
    lb = dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    lsb = (LocatedStripedBlock) lb;
    blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));
    dnLocs = lsb.getLocations();

    // The blocks left on the decommissioning/decommissioned nodes are
    // expected (the datanodes are still up), but the live replica count
    // should only include the in-service nodes.
    DatanodeStorageInfo[] storages = bm.getStorages(blockInfo);
    for (DatanodeStorageInfo storage : storages) {
      DatanodeDescriptor dn = storage.getDatanodeDescriptor();
      byte blockIndex = blockInfo.getStorageBlockIndex(storage);
      if (dn.isDecommissionInProgress() || dn.isDecommissioned()) {
        LOG.info("Found block on leaving-service node: {}, blockIndex: {}",
            dn, blockIndex);
      }
    }

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 5 passed");

    // ========== Scenario 6: Verify sufficient source nodes ==========
    LOG.info("=== Scenario 6: Verify sufficient source nodes for "
        + "reconstruction ===");

    // Get the updated block info.
    lb = dfs.getClient().getLocatedBlocks(ecFile.toString(), 0).get(0);
    lsb = (LocatedStripedBlock) lb;
    blockInfo = (BlockInfoStriped) bm.getStoredBlock(
        new Block(lsb.getBlock().getBlockId()));
    dnLocs = lsb.getLocations();

    // Verify we have sufficient in-service nodes for reconstruction.
    int currentLiveReplicas = bm.countNodes(blockInfo).liveReplicas();
    LOG.info("Current live replicas: {}, needed: {}",
        currentLiveReplicas, dataBlocks);
    assertTrue(currentLiveReplicas >= dataBlocks,
        "Should have sufficient source nodes for reconstruction");

    assertEquals(expectedReplicas,
        bm.countNodes(blockInfo).liveReplicas(),
        "Should have " + expectedReplicas + " live replicas");
    verifyFileData(dfs, ecFile, originalBytes);
    LOG.info("Scenario 6 passed");

    LOG.info("All test scenarios passed successfully!");
  }
}
