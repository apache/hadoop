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

import java.nio.file.Files;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.LegacyDatacenterProcess;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.datanode.LegacyDatacenterDatanodeProbe;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(120)
public class TestDatacenterLegacyDatanode {
  @TempDir
  private java.nio.file.Path temporary;

  private Configuration configuration(boolean record) {
    Configuration conf = new HdfsConfiguration();
    if (record) {
      conf.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
          BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
      conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
      conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
      conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
      conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
      conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/default-rack=dc1,/remote=dc2");
    }
    return conf;
  }

  private String oldDatanode(MiniDFSCluster cluster, String mode) throws Exception {
    Configuration conf = new Configuration(cluster.getConfiguration(0));
    conf.set(DFSConfigKeys.DFS_DATANODE_DATA_DIR_KEY,
        temporary.resolve("old-dn-data").toUri().toString());
    conf.set(DFSConfigKeys.DFS_DATANODE_ADDRESS_KEY, "127.0.0.1:0");
    conf.set(DFSConfigKeys.DFS_DATANODE_IPC_ADDRESS_KEY, "127.0.0.1:0");
    conf.set(DFSConfigKeys.DFS_DATANODE_HTTP_ADDRESS_KEY, "127.0.0.1:0");
    conf.set(DFSConfigKeys.DFS_DATANODE_HTTPS_ADDRESS_KEY, "127.0.0.1:0");
    conf.set("dfs.datanode.hostname", "localhost");
    conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    // An old binary must not become admitted merely because its config contains the new flag.
    conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    java.nio.file.Path file = temporary.resolve("old-dn.xml");
    try (java.io.OutputStream out = Files.newOutputStream(file)) {
      conf.writeXml(out);
    }
    return LegacyDatacenterProcess.run(LegacyDatacenterDatanodeProbe.class, temporary,
        Arrays.asList(mode, file.toString(), cluster.getNamesystem(0).getBlockPoolId()), 60);
  }

  @Test
  public void testActualOldDatanodeCanServeOrdinaryNamespace() throws Exception {
    LegacyDatacenterProcess.baseline();
    try (MiniDFSCluster cluster =
        new MiniDFSCluster.Builder(configuration(false)).numDataNodes(0).build()) {
      String output = oldDatanode(cluster, "accept");
      assertTrue(output.contains("OLD_DATANODE_ACCEPTED_AND_BYTES_VERIFIED=4096"), output);
      assertEquals(4096, cluster.getFileSystem(0).getFileStatus(new Path("/old-datanode-positive"))
          .getLen());
      assertFalse(cluster.getNamesystem(0).getBlockManager().isDatacenterMovementGuardActive());
    }
  }

  @Test
  public void testActualOldDatanodeRejectedBySealedNamespace() throws Exception {
    assertRejected(false);
  }

  @Test
  public void testActualOldDatanodeRejectedAfterCheckpointAndRecordingDisabled() throws Exception {
    assertRejected(true);
  }

  private void assertRejected(boolean restart) throws Exception {
    LegacyDatacenterProcess.baseline();
    try (MiniDFSCluster cluster =
        new MiniDFSCluster.Builder(configuration(true)).numDataNodes(0).build()) {
      DistributedFileSystem fs = cluster.getFileSystem(0);
      fs.create(new Path("/profile"), true, 4096, (short) 3, 1048576).close();
      if (restart) {
        fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
        fs.saveNamespace();
        fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
        cluster.getConfiguration(0)
            .setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, false);
        cluster.restartNameNode(0);
      }
      assertTrue(cluster.getNamesystem(0).getBlockManager().isDatacenterMovementGuardActive());
      String output = oldDatanode(cluster, "reject");
      assertTrue(output.contains("OLD_DATANODE_REJECTED_BY_MOVEMENT_GUARD"), output);
      assertEquals(0, cluster.getFileSystem(0)
          .getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length);
    }
  }
}
