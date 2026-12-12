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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.INodeFile;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.io.erasurecode.CodecUtil;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawErasureCoderFactory;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises batch relief and reclaim, decommission, restart, and real rack outages. */
@Tag("slow")
public class TestErasureCodingPlacementLifecycle {
  private static final long STALE_INTERVAL_MS = 3000;
  private final ErasureCodingPolicy ec = StripedFileTestUtil.getDefaultECPolicy();
  private MiniDFSCluster cluster;

  @AfterEach
  public void closeCluster() {
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  private BlockManager manager() {
    return cluster.getNamesystem().getBlockManager();
  }

  private List<BlockInfoStriped> groups(Path file) {
    try {
      INodeFile inode = cluster.getNamesystem().getFSDirectory()
          .getINode(file.toString()).asFile();
      List<BlockInfoStriped> result = new ArrayList<>();
      for (BlockInfo block : inode.getBlocks()) {
        result.add((BlockInfoStriped) manager().getStoredBlock(block));
      }
      return result;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private List<DatanodeStorageInfo> copies(BlockInfoStriped block, boolean inServiceOnly) {
    List<DatanodeStorageInfo> result = new ArrayList<>();
    for (DatanodeStorageInfo storage : manager().getStorages(block)) {
      DatanodeDescriptor node = storage.getDatanodeDescriptor();
      if (node.isAlive() && !manager().isReplicaCorrupt(block, node)
          && !manager().isExcess(node, block)
          && (inServiceOnly ? node.isInService() : !node.isDecommissioned())) {
        result.add(storage);
      }
    }
    return result;
  }

  private boolean survivesEachRack(BlockInfoStriped block,
      List<DatanodeStorageInfo> copies) {
    Set<String> racks = new HashSet<>();
    for (DatanodeStorageInfo storage : copies) {
      racks.add(storage.getDatanodeDescriptor().getNetworkLocation());
    }
    for (String lost : racks) {
      Set<Byte> survivors = new HashSet<>();
      for (DatanodeStorageInfo storage : copies) {
        if (!storage.getDatanodeDescriptor().getNetworkLocation().equals(lost)) {
          survivors.add(block.getStorageBlockIndex(storage));
        }
      }
      if (survivors.size() < block.getRealDataBlockNum()) {
        return false;
      }
    }
    return true;
  }

  private static DatanodeInfo[] locations(List<DatanodeStorageInfo> storages) {
    return storages.stream().map(DatanodeStorageInfo::getDatanodeDescriptor)
        .toArray(DatanodeInfo[]::new);
  }

  private String unsettled(BlockInfoStriped block) {
    List<DatanodeStorageInfo> copies = copies(block, true);
    Set<Byte> indices = new HashSet<>();
    for (DatanodeStorageInfo storage : copies) {
      indices.add(block.getStorageBlockIndex(storage));
    }
    if (indices.size() != block.getRealTotalBlockNum()) {
      return "missing in-service indices: " + indices;
    }
    if (manager().countNodes(block).excessReplicas() > 0
        || manager().pendingReconstruction.getNumReplicas(block) > 0) {
      return "copies are pending or awaiting deletion";
    }
    BlockPlacementStatus status = manager().getBlockPlacementStatus(block);
    if (!status.isPlacementPolicySatisfied()) {
      return status.getErrorDescription();
    }
    for (DatanodeStorageInfo storage : copies) {
      byte index = block.getStorageBlockIndex(storage);
      if (copies.stream().filter(s -> block.getStorageBlockIndex(s) == index).count() < 2) {
        continue;
      }
      List<DatanodeStorageInfo> without = new ArrayList<>(copies);
      without.remove(storage);
      if (!manager().getStriptedBlockPlacementPolicy().isPlacementLessSafe(
          locations(without), BlockPlacementPolicyErasureCoding.indicesOf(block, without),
          locations(copies), BlockPlacementPolicyErasureCoding.indicesOf(block, copies),
          block.getRealTotalBlockNum(), block.getParityBlockNum())) {
        return "reclaimable copy of index " + index + " on " + storage;
      }
    }
    return survivesEachRack(block, copies) ? null : "rack loss is not survivable";
  }

  private void waitUntilSettled(Path file, String phase) throws Exception {
    AtomicReference<String> last = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        FSNamesystem ns = cluster.getNamesystem();
        ns.readLock(RwLockMode.GLOBAL);
        try {
          for (BlockInfoStriped block : groups(file)) {
            String reason = unsettled(block);
            if (reason != null) {
              last.set(block + ": " + reason);
              return false;
            }
          }
          return true;
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "waitForPlacementLifecycle");
        }
      }, 500, 180000);
    } catch (Exception failure) {
      throw new AssertionError(phase + " did not settle: " + last.get(), failure);
    }
  }

  private void setContentsStale(Path file, boolean stale) {
    FSNamesystem ns = cluster.getNamesystem();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      for (BlockInfoStriped block : groups(file)) {
        for (DatanodeStorageInfo storage : manager().getStorages(block)) {
          storage.setBlockContentsStale(stale);
        }
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "setLifecycleStorageStaleness");
    }
  }

  private final class NoLossMonitor extends Thread implements AutoCloseable {
    private final Path file;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final CountDownLatch firstSample = new CountDownLatch(1);
    private volatile boolean protectRacks;
    private int samples;

    NoLossMonitor(Path file) {
      this.file = file;
      setDaemon(true);
      start();
    }

    @Override
    public void run() {
      try {
        while (!stopped.get()) {
          FSNamesystem ns = cluster.getNamesystem();
          ns.readLock(RwLockMode.GLOBAL);
          try {
            for (BlockInfoStriped block : groups(file)) {
              Set<Byte> physical = new HashSet<>();
              for (DatanodeStorageInfo storage : manager().getStorages(block)) {
                DatanodeDescriptor node = storage.getDatanodeDescriptor();
                if (node.isAlive() && !manager().isReplicaCorrupt(block, node)) {
                  physical.add(block.getStorageBlockIndex(storage));
                }
              }
              assertEquals(block.getRealTotalBlockNum(), physical.size(),
                  "Every internal index must retain a physical copy");
              if (protectRacks) {
                assertTrue(survivesEachRack(block, copies(block, false)),
                    "Reclaim or decommission weakened rack-loss protection for " + block);
              }
            }
            samples++;
            firstSample.countDown();
          } finally {
            ns.readUnlock(RwLockMode.GLOBAL, "samplePlacementLifecycle");
          }
          Thread.sleep(50);
        }
      } catch (Throwable t) {
        failure.compareAndSet(null, t);
      } finally {
        firstSample.countDown();
      }
    }

    @Override
    public void close() throws InterruptedException {
      try {
        assertTrue(firstSample.await(30, TimeUnit.SECONDS),
            "The durability monitor must start before it can be closed");
      } finally {
        stopped.set(true);
        join();
      }
      if (failure.get() != null) {
        throw new AssertionError("Placement lifecycle lost durability", failure.get());
      }
      assertTrue(samples > 0, "The durability monitor must sample the file");
    }
  }

  private void assertSurvivesEachRackOutage(Path file, byte[] expected) throws Exception {
    for (String rack : List.of("/a", "/b", "/c")) {
      List<MiniDFSCluster.DataNodeProperties> stopped = new ArrayList<>();
      List<DatanodeDescriptor> offline = new ArrayList<>();
      try {
        for (DataNode node : new ArrayList<>(cluster.getDataNodes())) {
          DatanodeDescriptor descriptor = manager().getDatanodeManager()
              .getDatanode(node.getDatanodeId());
          if (descriptor.getNetworkLocation().equals(rack)) {
            offline.add(descriptor);
            stopped.add(cluster.stopDataNode(node.getDatanodeId().getXferAddr()));
          }
        }
        GenericTestUtils.waitFor(() -> offline.stream()
            .allMatch(node -> node.isStale(STALE_INTERVAL_MS)), 200, 60000);
        try (DistributedFileSystem fs = cluster.getFileSystem()) {
          assertArrayEquals(expected, DFSTestUtil.readFileAsBytes(fs, file),
              "Read with " + rack + " offline");
        }
      } finally {
        for (MiniDFSCluster.DataNodeProperties node : stopped) {
          cluster.restartDataNode(node, true);
        }
        cluster.waitActive();
      }
    }
  }

  @Test
  @Timeout(900)
  public void testUnsafeWriteRelievedReclaimedDecommissionedAndRestarted(
      @TempDir java.nio.file.Path baseDir) throws Exception {
    HdfsConfiguration conf = new HdfsConfiguration();
    conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 2L * ec.getCellSize());
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_CONSIDERLOAD_KEY, false);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_DECOMMISSION_INTERVAL_KEY, 1);
    conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_RECONSTRUCTION_PENDING_TIMEOUT_SEC_KEY, 10);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REPLICATION_MAX_STREAMS_KEY, 20);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REPLICATION_STREAMS_HARD_LIMIT_KEY, 40);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AVOID_STALE_DATANODE_FOR_READ_KEY, true);
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_STALE_DATANODE_INTERVAL_KEY, STALE_INTERVAL_MS);
    String[] racks = {"/a", "/b", "/b", "/b", "/b", "/b", "/b", "/b", "/c", "/c"};
    cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(racks.length).racks(racks).build();
    cluster.waitActive();
    Path file = new Path("/placement-lifecycle");
    byte[] expected = StripedFileTestUtil.generateBytes(
        ec.getCellSize() * ec.getNumDataUnits() * 2 * 4 + ec.getCellSize() * 3 + 123);
    try (DistributedFileSystem fs = cluster.getFileSystem()) {
      fs.enableErasureCodingPolicy(ec.getName());
      fs.setErasureCodingPolicy(new Path("/"), ec.getName());
      DFSTestUtil.writeFile(fs, file, expected);
      assertArrayEquals(expected, DFSTestUtil.readFileAsBytes(fs, file));
    }
    assertEquals(5, groups(file).size());
    assertTrue(groups(file).stream().anyMatch(block ->
        block.getRealDataBlockNum() < ec.getNumDataUnits()));
    assertTrue(groups(file).stream().anyMatch(block ->
        !manager().getBlockPlacementStatus(block).isPlacementPolicySatisfied()));

    try (NoLossMonitor monitor = new NoLossMonitor(file)) {
      setContentsStale(file, true);
      cluster.startDataNodes(conf, 6, true, null,
          new String[]{"/a", "/a", "/a", "/c", "/c", "/c"}, null, null);
      cluster.waitActive();
      GenericTestUtils.waitFor(() -> {
        FSNamesystem ns = cluster.getNamesystem();
        ns.readLock(RwLockMode.GLOBAL);
        try {
          return groups(file).stream().allMatch(block ->
              manager().pendingReconstruction.getNumReplicas(block) == 0
                  && manager().getBlockPlacementStatus(block).isPlacementPolicySatisfied());
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "waitForBatchRelief");
        }
      }, 500, 180000);
      Map<Long, Integer> beforeReclaim = new HashMap<>();
      boolean severalDuplicates = false;
      FSNamesystem ns = cluster.getNamesystem();
      ns.readLock(RwLockMode.GLOBAL);
      try {
        for (BlockInfoStriped block : groups(file)) {
          beforeReclaim.put(block.getBlockId(), manager().getStorages(block).length);
          Map<Byte, Integer> perIndex = new HashMap<>();
          for (DatanodeStorageInfo storage : copies(block, true)) {
            perIndex.merge(block.getStorageBlockIndex(storage), 1, Integer::sum);
          }
          severalDuplicates |= perIndex.values().stream().filter(count -> count > 1).count() > 1;
        }
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "inspectBatchRelief");
      }
      assertTrue(severalDuplicates, "Exercise deletion with several duplicated indices at once");
      monitor.protectRacks = true;
      setContentsStale(file, false);
      waitUntilSettled(file, "batch reclamation");
      assertTrue(groups(file).stream().anyMatch(block ->
          manager().getStorages(block).length < beforeReclaim.get(block.getBlockId())));

      DatanodeDescriptor departing = manager().getDatanodeManager()
          .getDatanode(cluster.getDataNodes().get(0).getDatanodeId());
      assertNotNull(departing);
      ns.writeLock(RwLockMode.GLOBAL);
      try {
        manager().getDatanodeManager().getDatanodeAdminManager().startDecommission(departing);
      } finally {
        ns.writeUnlock(RwLockMode.GLOBAL, "decommissionLifecycleNode");
      }
      GenericTestUtils.waitFor(departing::isDecommissioned, 500, 180000);
      waitUntilSettled(file, "decommission");
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        assertArrayEquals(expected, DFSTestUtil.readFileAsBytes(fs, file));
      }
    }
    cluster.restartNameNode(true);
    cluster.waitActive();
    try (NoLossMonitor monitor = new NoLossMonitor(file)) {
      monitor.protectRacks = true;
      waitUntilSettled(file, "restart");
    }
    assertSurvivesEachRackOutage(file, expected);
    assertFalse(cluster.getNamesystem().isInSafeMode());
  }
}
