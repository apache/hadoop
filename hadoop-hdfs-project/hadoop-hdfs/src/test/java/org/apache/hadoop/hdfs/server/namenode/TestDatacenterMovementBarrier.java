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

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocolPB.PBHelper;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.security.AccessControlException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(120)
public class TestDatacenterMovementBarrier {
  private Configuration configuration(boolean guard) {
    Configuration conf = new HdfsConfiguration();
    conf.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/default-rack=dc1,/remote=dc2");
    conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, guard);
    return conf;
  }

  @Test
  public void testUnpreparedDatanodeRejectsBeforeOverwriteAndMkdir() throws Exception {
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(configuration(false))
        .numDataNodes(1).build()) {
      cluster.waitActive();
      DistributedFileSystem fs = cluster.getFileSystem();
      fs.create(new Path("/keep")).close();
      long original = fs.getClient().getFileInfo("/keep").getFileId();
      cluster.getConfiguration(0).setBoolean(
          BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
      cluster.restartNameNode();
      IOException failure = assertThrows(IOException.class,
          () -> fs.create(new Path("/keep"), true, 4096, (short) 3, 1048576).close());
      assertTrue(failure.getMessage().contains("movement guard"), failure.toString());
      assertEquals(original, fs.getClient().getFileInfo("/keep").getFileId());
      assertThrows(IOException.class, () -> fs.create(new Path("/absent/child"), true, 4096,
          (short) 3, 1048576).close());
      assertFalse(fs.exists(new Path("/absent")));
      assertFalse(cluster.getNamesystem().getBlockManager().isDatacenterMovementGuardActive());
    }
  }

  @Test
  public void testSealSurvivesCheckpointAndDisabledRecordingRejectsOldRegistration()
      throws Exception {
    Configuration conf = configuration(true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build()) {
      cluster.waitActive();
      DistributedFileSystem fs = cluster.getFileSystem();
      fs.create(new Path("/profile"), true, 4096, (short) 3, 1048576).close();
      assertTrue(cluster.getNamesystem().getBlockManager().isDatacenterMovementGuardActive());
      assertFalse(fs.listXAttrs(new Path("/")).contains(DatacenterMovementBarrier.XATTR_NAME));
      assertThrows(AccessControlException.class,
          () -> fs.removeXAttr(new Path("/"), DatacenterMovementBarrier.XATTR_NAME));
      fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      cluster.getConfiguration(0).setBoolean(
          BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
      cluster.restartNameNode();
      assertTrue(cluster.getNamesystem().getBlockManager().isDatacenterMovementGuardActive());
      DatanodeRegistration actual = cluster.getDataNodes().get(0)
          .getDNRegistrationForBP(cluster.getNamesystem().getBlockPoolId());
      DatanodeRegistration old = new DatanodeRegistration(actual.getDatanodeUuid(), actual);
      old.setDatacenterMovementGuardEnabled(false);
      assertThrows(IOException.class, () -> cluster.getNameNodeRpc().registerDatanode(old));
      assertThrows(IOException.class,
          () -> cluster.getNamesystem().getBlockManager().getDatanodeManager().getDatanode(old));
      fs.create(new Path("/ordinary")).close();
    }
  }

  @Test
  public void testReadableStandbyCannotAuthorizeMovementAndSafemodeDenies() throws Exception {
    Configuration conf = configuration(true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf)
        .nnTopology(org.apache.hadoop.hdfs.MiniDFSNNTopology.simpleHATopology())
        .numDataNodes(1).build()) {
      cluster.transitionToActive(0);
      cluster.waitActive();
      DistributedFileSystem fs = cluster.getFileSystem(0);
      Path file = new Path("/ordinary");
      org.apache.hadoop.hdfs.DFSTestUtil.createFile(fs, file, 1024, (short) 1, 71);
      org.apache.hadoop.hdfs.protocol.ExtendedBlock block =
          org.apache.hadoop.hdfs.DFSTestUtil.getFirstBlock(fs, file);
      DatanodeRegistration target = cluster.getDataNodes().get(0)
          .getDNRegistrationForBP(cluster.getNamesystem(0).getBlockPoolId());
      assertTrue(cluster.getNameNodeRpc(0).checkDatacenterBlockMovement(target, block,
          target.getDatanodeUuid(), org.apache.hadoop.fs.StorageType.DISK));
      assertThrows(org.apache.hadoop.ipc.StandbyException.class,
          () -> cluster.getNameNodeRpc(1).checkDatacenterBlockMovement(target, block,
              target.getDatanodeUuid(), org.apache.hadoop.fs.StorageType.DISK));
      fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      assertThrows(IOException.class,
          () -> cluster.getNameNodeRpc(0).checkDatacenterBlockMovement(target, block,
              target.getDatanodeUuid(), org.apache.hadoop.fs.StorageType.DISK));
    }
  }

  @Test
  public void testSnapshotOnlyUnsealedPrototypeIsRejected() throws Exception {
    Configuration conf = configuration(true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf).numDataNodes(0).build()) {
      DistributedFileSystem fs = cluster.getFileSystem();
      Path file = new Path("/snapdir/file");
      fs.create(file, true, 4096, (short) 3, 1048576).close();
      fs.allowSnapshot(new Path("/snapdir"));
      fs.createSnapshot(new Path("/snapdir"), "recorded");
      Configuration ordinary = new Configuration(conf);
      ordinary.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
      FSNamesystem ns = cluster.getNamesystem();
      ns.writeLock(org.apache.hadoop.hdfs.util.RwLockMode.BM);
      try {
        ns.getBlockManager().refreshBlockPlacementPolicy(ordinary);
      } finally {
        ns.writeUnlock(org.apache.hadoop.hdfs.util.RwLockMode.BM, "testPrototypeSnapshot");
      }
      fs.create(file, true, 4096, (short) 3, 1048576).close();
      assertFalse(ns.getFSDirectory().getINode(file.toString()).asFile().hasDatacenterFilePolicy());
      // Construct an invalid prototype image deliberately, bypassing the protected API.
      ns.writeLock(org.apache.hadoop.hdfs.util.RwLockMode.FS);
      ns.getFSDirectory().writeLock();
      try {
        XAttrStorage.updateINodeXAttrs(ns.getFSDirectory().rootDir,
            java.util.Collections.emptyList(),
            org.apache.hadoop.hdfs.server.namenode.snapshot.Snapshot.CURRENT_STATE_ID);
      } finally {
        ns.getFSDirectory().writeUnlock();
        ns.writeUnlock(org.apache.hadoop.hdfs.util.RwLockMode.FS, "testPrototypeRootMutation");
      }
      fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.close();
      cluster.shutdownNameNode(0);
      org.apache.hadoop.test.GenericTestUtils.LogCapturer capture =
          org.apache.hadoop.test.GenericTestUtils.LogCapturer.captureLogs(
              org.slf4j.LoggerFactory.getLogger(FSImage.class));
      try {
        assertThrows(Exception.class, () -> cluster.restartNameNode(0));
        assertTrue(capture.getOutput().contains("Unsealed datacenter prototype"),
            capture.getOutput());
      } finally {
        capture.stopCapturing();
      }
    }
  }

  @Test
  public void testRegistrationCapabilityRoundTripAndAbsentField() throws Exception {
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(configuration(true))
        .numDataNodes(1).build()) {
      cluster.waitActive();
      DatanodeRegistration actual = cluster.getDataNodes().get(0)
          .getDNRegistrationForBP(cluster.getNamesystem().getBlockPoolId());
      assertTrue(actual.isDatacenterMovementGuardEnabled());
      assertTrue(PBHelper.convert(PBHelper.convert(actual)).isDatacenterMovementGuardEnabled());
      assertFalse(PBHelper.convert(PBHelper.convert(actual).toBuilder()
          .clearDatacenterMovementGuardEnabled().build()).isDatacenterMovementGuardEnabled());
    }
  }
}
