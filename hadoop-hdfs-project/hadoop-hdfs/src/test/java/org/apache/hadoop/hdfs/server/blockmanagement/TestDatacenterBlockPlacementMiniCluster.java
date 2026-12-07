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
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.net.StaticMapping;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(120)
public class TestDatacenterBlockPlacementMiniCluster {
  private MiniDFSCluster cluster;

  @AfterEach
  public void stop() {
    if (cluster != null) {
      cluster.shutdown();
    }
    StaticMapping.resetMap();
  }

  @Test
  public void testOrdinaryDefaultPolicyWithoutGeographicConfiguration() throws Exception {
    Configuration c = new Configuration();
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(3).build();
    cluster.waitActive();
    try (DistributedFileSystem fs = cluster.getFileSystem()) {
      Path file = new Path("/ordinary-default-policy");
      DFSTestUtil.createFile(fs, file, 1024, (short) 3, 71);
      assertEquals(BlockPlacementPolicyDefault.class,
          cluster.getNamesystem().getBlockManager().getBlockPlacementPolicy().getClass());
      assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(71, 1024),
          DFSTestUtil.readFileBuffer(fs, file));
    }
  }

  @Test
  public void testReconstructsLostRemoteReplicaOnAnotherDNInSameSite() throws Exception {
    StaticMapping.resetMap();
    Configuration c = TestBlockPlacementPolicyDatacenter.configuration(1, true);
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 1024);
    c.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
    c.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(5)
        .racks(new String[]{"/rack1", "/rack2", "/rack3", "/rack4", "/rack4"})
        .hosts(new String[]{"dc-repair-dn0", "dc-repair-dn1", "dc-repair-dn2",
            "dc-repair-dn3", "dc-repair-dn4"}).build();
    cluster.waitActive();
    try (DistributedFileSystem fs = cluster.getFileSystem()) {
      Path file = new Path("/remote-reconstruction");
      DFSTestUtil.createFile(fs, file, 1024, (short) 3, 81);
      cluster.triggerBlockReports();
      LocatedBlock before = fs.getClient().getLocatedBlocks(file.toString(), 0)
          .getLocatedBlocks().get(0);
      String lostUuid = Arrays.stream(before.getLocations())
          .filter(dn -> dn.getNetworkLocation().equals("/rack4"))
          .findFirst().orElseThrow().getDatanodeUuid();
      String lostAddress = Arrays.stream(before.getLocations())
          .filter(dn -> dn.getDatanodeUuid().equals(lostUuid))
          .findFirst().orElseThrow().getXferAddr();
      int lostIndex = -1;
      for (int i = 0; i < cluster.getDataNodes().size(); i++) {
        if (cluster.getDataNodes().get(i).getDatanodeUuid().equals(lostUuid)) {
          lostIndex = i;
        }
      }
      assertTrue(lostIndex >= 0);
      cluster.stopDataNode(lostIndex);
      // Controlled failure detection, not a production heartbeat-timeout/RTO test.
      BlockManagerTestUtil.noticeDeadDatanode(cluster.getNameNode(), lostAddress);
      BlockManager bm = cluster.getNamesystem().getBlockManager();
      GenericTestUtils.waitFor(() -> {
        try {
          BlockManagerTestUtil.computeAllPendingWork(bm);
          cluster.triggerHeartbeats();
          LocatedBlock current = fs.getClient().getLocatedBlocks(file.toString(), 0)
              .getLocatedBlocks().get(0);
          return current.getLocations().length == 3
              && Arrays.stream(current.getLocations())
                  .noneMatch(dn -> dn.getDatanodeUuid().equals(lostUuid))
              && bm.getBlockPlacementPolicy().verifyBlockPlacement(current.getLocations(), 3)
                  .isPlacementPolicySatisfied();
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(81, 1024),
          DFSTestUtil.readFileBuffer(fs, file));
    }
  }

  @ParameterizedTest(name = "sites={0}, RF={1}, primaryMin={2}")
  @CsvSource({"2,3,2", "3,3,1", "3,4,2"})
  public void testRealBlockBytesAndGeographicReplicas(int sites, short rf, int local)
      throws Exception {
    StaticMapping.resetMap();
    Configuration c = TestBlockPlacementPolicyDatacenter.configuration(local, sites == 3);
    boolean recordProfile = sites == 3 && local == 1;
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, recordProfile);
    c.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, recordProfile);
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 1024);
    c.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
    c.setInt(DFSConfigKeys.DFS_CLIENT_BLOCK_WRITE_RETRIES_KEY, 0);
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(4)
        .racks(new String[]{"/rack1", "/rack2", "/rack3", "/rack4"})
        .hosts(new String[]{"dc-policy-dn0", "dc-policy-dn1", "dc-policy-dn2", "dc-policy-dn3"})
        .build();
    cluster.waitActive();
    try (DistributedFileSystem fs = cluster.getFileSystem()) {
      Path file = new Path("/geographic-blocks");
      DFSTestUtil.createFile(fs, file, 3072, rf, 991);
      cluster.triggerBlockReports();
      if (recordProfile) {
        cluster.getNamesystem().readLock(RwLockMode.FS);
        try {
          byte[] encoded = cluster.getNamesystem().getFSDirectory().getINode(file.toString())
              .getXAttrFeature().getXAttr(DatacenterFilePolicy.XATTR_NAME).getValue();
          assertEquals("dc1", DatacenterFilePolicy.fromBytes(encoded).getPrimaryDatacenter());
        } finally {
          cluster.getNamesystem().readUnlock(RwLockMode.FS, "testRecordedProfileBytes");
        }
      }
      assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(991, 3072),
          DFSTestUtil.readFileBuffer(fs, file));
      BlockPlacementPolicy policy = cluster.getNamesystem().getBlockManager()
          .getBlockPlacementPolicy();
      assertInstanceOf(BlockPlacementPolicyDatacenter.class, policy);
      for (LocatedBlock block : fs.getClient().getLocatedBlocks(file.toString(), 0)
          .getLocatedBlocks()) {
        assertEquals(rf, block.getLocations().length);
        assertTrue(policy.verifyBlockPlacement(block.getLocations(), rf)
            .isPlacementPolicySatisfied());
        assertTrue(Arrays.stream(block.getLocations()).filter(dn ->
            dn.getNetworkLocation().matches("/rack[12]")).count() >= local);
      }
      if (sites == 3 && local == 2) {
        assertThrows(IOException.class,
            () -> DFSTestUtil.createFile(fs, new Path("/invalid-rf3"), 1024, (short) 3, 17));
      }
    }
  }
}
