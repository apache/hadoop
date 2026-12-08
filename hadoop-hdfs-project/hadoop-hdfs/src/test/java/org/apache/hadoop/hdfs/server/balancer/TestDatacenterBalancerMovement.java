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
package org.apache.hadoop.hdfs.server.balancer;

import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferTestCase;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.protocol.BlocksWithLocations.BlockWithLocations;
import org.apache.hadoop.net.StaticMapping;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(150)
public class TestDatacenterBalancerMovement {
  @Test
  public void testWireEnumerationAndRealTransferPreserveSavedPrimary() throws Exception {
    assertWireEnumerationAndRealTransfer(new HdfsConfiguration());
  }

  private static final class SecureBalancerConfig extends SaslDataTransferTestCase {
    Configuration create() throws Exception {
      var result = createSecureConfig("privacy");
      result.set("hadoop.rpc.protection", "privacy");
      return result;
    }
  }

  @Test
  public void testSecureBalancerTransferPreservesSavedPrimary() throws Exception {
    try {
      SaslDataTransferTestCase.initKdc();
      Configuration conf = new SecureBalancerConfig().create();
      UserGroupInformation.setConfiguration(conf);
      UserGroupInformation.loginUserFromKeytab(SaslDataTransferTestCase.getHdfsPrincipal(),
          SaslDataTransferTestCase.getHdfsKeytab());
      assertTrue(UserGroupInformation.isSecurityEnabled());
      assertWireEnumerationAndRealTransfer(conf);
    } finally {
      UserGroupInformation.reset();
      SaslDataTransferTestCase.shutdownKdc();
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertWireEnumerationAndRealTransfer(Configuration c) throws Exception {
    StaticMapping.resetMap();
    c.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    c.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY, 2);
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY,
        "/rack1=dc1,/rack2=dc1,/rack3=dc2,/rack4=dc2");
    c.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    c.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    c.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 1024);
    c.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_GETBLOCKS_CHECK_OPERATION_KEY, true);
    MiniDFSCluster cluster = null;
    try {
      cluster = new MiniDFSCluster.Builder(c).numDataNodes(6)
          .racks(new String[]{"/rack1", "/rack1", "/rack2", "/rack2", "/rack3", "/rack4"})
          .hosts(new String[]{"move-dn0", "move-dn1", "move-dn2", "move-dn3", "move-dn4",
              "move-dn5"})
          .build();
      cluster.waitActive();
      DistributedFileSystem fs = cluster.getFileSystem();
      DFSTestUtil.createFile(fs, new Path("/profiled"), 1024, (short) 3, 91);
      fs.close();
      Configuration changed = cluster.getConfiguration(0);
      changed.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
      changed.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc1");
      cluster.restartNameNode();
      cluster.triggerBlockReports();
      fs = cluster.getFileSystem();
      final DistributedFileSystem readingFs = fs;
      final MiniDFSCluster restarted = cluster;
      // Full reports/reconstruction may temporarily expose extra replicas after restart.
      GenericTestUtils.waitFor(() -> {
        try {
          restarted.triggerHeartbeats();
          restarted.triggerBlockReports();
          LocatedBlock b = readingFs.getClient().getLocatedBlocks("/profiled", 0)
              .getLocatedBlocks().get(0);
          return b.getLocations().length == 3 && Arrays.stream(b.getLocations())
              .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count() == 2;
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 25000);
      LocatedBlock original = fs.getClient().getLocatedBlocks("/profiled",
          0).getLocatedBlocks().get(0);
      DatanodeInfo source = Arrays.stream(original.getLocations())
          .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).findFirst().orElseThrow();
      Set<String> existing = Arrays.stream(original.getLocations())
          .map(DatanodeInfo::getDatanodeUuid).collect(Collectors.toSet());
      DatanodeInfo[] all = fs.getDataNodeStats(DatanodeReportType.LIVE);
      BlockPlacementPolicy nativePolicy =
          cluster.getNamesystem().getBlockManager().getBlockPlacementPolicy();
      DatanodeInfo local = Arrays.stream(all).filter(dn -> !existing.contains(dn.getDatanodeUuid())
          && dn.getNetworkLocation().matches("/rack[12]")).filter(dn -> {
            java.util.List<DatanodeInfo> withTarget =
                new java.util.ArrayList<>(Arrays.asList(original.getLocations()));
            withTarget.add(dn);
            return nativePolicy.isMovableWithSourceRackConstraint(withTarget, source, dn);
          }).findFirst().orElseThrow(() -> new AssertionError("No safe primary target: "
              + Arrays.toString(all)));
      DatanodeInfo remote = Arrays.stream(all).filter(dn -> !existing.contains(dn.getDatanodeUuid())
          && dn.getNetworkLocation().matches("/rack[34]")).findFirst()
          .orElseThrow(() -> new AssertionError("No spare remote target; block=" + original
              + "; nodes=" + Arrays.toString(all)));
      Configuration clientConf = new Configuration(changed);
      clientConf.setBoolean("fs.hdfs.impl.disable.cache", true);
      try (NameNodeConnector connector = new NameNodeConnector("profile-move", fs.getUri(), null,
          new Path("/test-profile-balancer.id"), Collections.emptyList(), clientConf, 5)) {
        assertEquals(0, connector.getBlocks(source, Long.MAX_VALUE, 0, 0, null).getBlocks().length);
        clientConf.setBoolean(NameNodeConnector.PROFILE_MOVEMENT_ENABLED_KEY, true);
        BlockWithLocations[] offered = connector.getBlocks(source, Long.MAX_VALUE, 0, 0,
            null).getBlocks();
        assertEquals(1, offered.length);
        BlockWithLocations offeredBlock = offered[0];
        assertNotNull(offeredBlock.getMovementConstraint());
        assertEquals(source.getDatanodeUuid(),
            offeredBlock.getMovementConstraint().getSourceUuid());
        assertEquals(Set.of("/rack1", "/rack2"),
            offeredBlock.getMovementConstraint().getDestinationRacks());
        DatanodeInfo remoteSource = Arrays.stream(original.getLocations())
            .filter(dn -> dn.getNetworkLocation().matches("/rack[34]")).findFirst().orElseThrow();
        assertEquals(Set.of("/rack3", "/rack4"), connector.getBlocks(remoteSource,
            Long.MAX_VALUE, 0, 0,
            null).getBlocks()[0].getMovementConstraint().getDestinationRacks());
        Dispatcher dispatcher = new Dispatcher(connector, Collections.emptySet(),
            Collections.emptySet(),
            1000, 1, 0, 1, 1, clientConf);
        try {
          Dispatcher.Source from = dispatcher.newDatanode(source).addSource(StorageType.DISK, 1024,
              dispatcher);
          Dispatcher.DDatanode.StorageGroup target =
              dispatcher.newDatanode(local).addTarget(StorageType.DISK, 1024);
          Dispatcher.DDatanode.StorageGroup rejected =
              dispatcher.newDatanode(remote).addTarget(StorageType.DISK, 1024);
          Dispatcher.DBlock block = new Dispatcher.DBlock(offeredBlock.getBlock());
          block.setMovementConstraint(offeredBlock.getMovementConstraint());
          for (DatanodeInfo dn : original.getLocations()) {
            block.addLocation(dn.equals(source) ? from
                : dispatcher.newDatanode(dn).addTarget(StorageType.DISK, 1024));
          }
          assertFalse(dispatcher.isGoodBlockCandidate(from, rejected, StorageType.DISK, block));
          assertTrue(dispatcher.isGoodBlockCandidate(from, target, StorageType.DISK, block));
          dispatcher.add(from, target);
          Dispatcher.PendingMove move = from.addPendingMove(block, target);
          assertNotNull(move);
          dispatcher.executePendingMove(move);
          final MiniDFSCluster running = cluster;
          GenericTestUtils.waitFor(() -> {
            try {
              running.triggerHeartbeats();
              running.triggerBlockReports();
              LocatedBlock current = readingFs.getClient().getLocatedBlocks("/profiled",
                  0).getLocatedBlocks().get(0);
              Set<String> uuids =
                  Arrays.stream(current.getLocations()).map(DatanodeInfo::getDatanodeUuid)
                  .collect(Collectors.toSet());
              return uuids.size() == 3 && uuids.contains(local.getDatanodeUuid())
                  && !uuids.contains(source.getDatanodeUuid());
            } catch (Exception failure) {
              throw new RuntimeException(failure);
            }
          }, 100, 25000);
          assertEquals(1024, connector.getBytesMoved().get());
          LocatedBlock moved = fs.getClient().getLocatedBlocks("/profiled",
              0).getLocatedBlocks().get(0);
          assertEquals(2, Arrays.stream(moved.getLocations())
              .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count());
          assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(91, 1024),
              DFSTestUtil.readFileBuffer(fs, new Path("/profiled")));
        } finally {
          dispatcher.reset(clientConf);
          dispatcher.shutdownNow();
        }
        changed.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
        changed.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
        fs.close();
        cluster.restartNameNode();
        cluster.waitActive();
        cluster.triggerBlockReports();
        assertEquals(0, connector.getBlocks(local, Long.MAX_VALUE, 0, 0, null).getBlocks().length,
            "Disabling the engine must not expose recorded blocks without constraints");
        try (var reopened = cluster.getFileSystem()) {
          assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(91, 1024),
              DFSTestUtil.readFileBuffer(reopened, new Path("/profiled")));
        }
      }
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
      StaticMapping.resetMap();
    }
  }
}
