/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.hdfs.XAttrHelper;
import java.util.Collections;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.security.AccessControlException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(120)
public class TestDatacenterFilePolicyPersistence {
  private MiniDFSCluster cluster;
  private MiniQJMHACluster qjm;
  private DistributedFileSystem fs;

  private Configuration configuration(boolean record) {
    Configuration c = new HdfsConfiguration();
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    c.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, record);
    c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2,dc3");
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY,
        "/rack1=dc1,/rack2=dc2,/rack3=dc3");
    c.setBoolean("fs.hdfs.impl.disable.cache", true);
    return c;
  }

  private void start(Configuration c) throws Exception {
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(0).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
  }

  private void emptyFile(String path, short rf) throws IOException {
    fs.create(new Path(path), true, 4096, rf, 1024 * 1024).close();
  }

  private byte[] profile(int nn, String path) throws IOException {
    FSNamesystem namesystem = cluster.getNamesystem(nn);
    namesystem.readLock(RwLockMode.FS);
    try {
      INode inode = namesystem.getFSDirectory().getINode(path);
      assertNotNull(inode, path);
      XAttrFeature feature = inode.getXAttrFeature();
      XAttr value = feature == null ? null : feature.getXAttr(DatacenterFilePolicy.XATTR_NAME);
      return value == null ? null : value.getValue().clone();
    } finally {
      namesystem.readUnlock(RwLockMode.FS, "testDatacenterProfile");
    }
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (fs != null) {
        fs.close();
      }
    } finally {
      if (qjm != null) {
        qjm.shutdown();
      } else if (cluster != null) {
        cluster.shutdown();
      }
    }
  }

  @Test
  public void testEditReplayRetainsRecordedProfileWhenRecordingDisabled() throws Exception {
    start(configuration(true));
    emptyFile("/recorded", (short) 3);
    byte[] original = profile(0, "/recorded");
    assertEquals("dc1", DatacenterFilePolicy.fromBytes(original).getPrimaryDatacenter());
    cluster.getConfiguration(0).setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY,
        false);
    cluster.restartNameNode();
    assertArrayEquals(original, profile(0, "/recorded"));
    emptyFile("/not-recorded", (short) 3);
    assertNull(profile(0, "/not-recorded"));
  }

  @Test
  public void testCheckpointAndFsimageRoundTrip() throws Exception {
    start(configuration(true));
    emptyFile("/checkpointed", (short) 3);
    byte[] original = profile(0, "/checkpointed");
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    cluster.restartNameNode();
    assertArrayEquals(original, profile(0, "/checkpointed"));
  }

  @Test
  public void testSnapshotRenameAndOverwriteKeepDistinctDescriptors() throws Exception {
    start(configuration(true));
    fs.mkdirs(new Path("/d"));
    emptyFile("/d/file", (short) 3);
    byte[] original = profile(0, "/d/file");
    fs.allowSnapshot(new Path("/d"));
    fs.createSnapshot(new Path("/d"), "before");
    assertTrue(fs.rename(new Path("/d/file"), new Path("/d/renamed")));
    assertArrayEquals(original, profile(0, "/d/renamed"));
    cluster.getConfiguration(0).set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
    cluster.getConfiguration(0).set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc1,dc3");
    cluster.restartNameNode();
    emptyFile("/d/renamed", (short) 3);
    byte[] replacement = profile(0, "/d/renamed");
    assertEquals("dc2", DatacenterFilePolicy.fromBytes(replacement).getPrimaryDatacenter());
    assertFalse(Arrays.equals(original, replacement));
    assertArrayEquals(original, profile(0, "/d/.snapshot/before/file"));
    cluster.restartNameNode();
    assertArrayEquals(original, profile(0, "/d/.snapshot/before/file"));
    assertArrayEquals(replacement, profile(0, "/d/renamed"));
  }

  @Test
  public void testSystemProfileHiddenAndNotWritableThroughApiIncludingRawPath() throws Exception {
    start(configuration(true));
    emptyFile("/protected", (short) 3);
    byte[] original = profile(0, "/protected");
    for (String path : new String[]{"/protected", "/.reserved/raw/protected"}) {
      Path p = new Path(path);
      assertFalse(fs.getXAttrs(p).containsKey(DatacenterFilePolicy.XATTR_NAME));
      assertFalse(fs.listXAttrs(p).contains(DatacenterFilePolicy.XATTR_NAME));
      assertThrows(AccessControlException.class, () -> fs.getXAttr(p,
          DatacenterFilePolicy.XATTR_NAME));
      assertThrows(AccessControlException.class,
          () -> fs.setXAttr(p, DatacenterFilePolicy.XATTR_NAME, new byte[]{1}));
      assertThrows(AccessControlException.class,
          () -> fs.removeXAttr(p, DatacenterFilePolicy.XATTR_NAME));
    }
    fs.setXAttr(new Path("/protected"), "user.hdfs.multidc.file.policy", new byte[]{1});
    assertArrayEquals(original, profile(0, "/protected"));
  }

  @Test
  public void testSizeFailureBeforeOverwritePreservesOriginalInode() throws Exception {
    start(configuration(true));
    emptyFile("/original", (short) 3);
    byte[] original = profile(0, "/original");
    long id = fs.getClient().getFileInfo("/original").getFileId();
    cluster.getConfiguration(0).setInt(DFSConfigKeys.DFS_NAMENODE_MAX_XATTR_SIZE_KEY, 32);
    cluster.restartNameNode();
    Exception failure = assertThrows(Exception.class, () -> emptyFile("/original", (short) 3));
    assertTrue(failure.getMessage().contains("XAttr is too big"), failure.toString());
    assertEquals(id, fs.getClient().getFileInfo("/original").getFileId());
    assertArrayEquals(original, profile(0, "/original"));
  }

  @Test
  public void testDisabledXattrsAndInvalidRFDoNotCreateInode() throws Exception {
    Configuration c = configuration(true);
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_XATTRS_ENABLED_KEY, false);
    start(c);
    IOException disabled = assertThrows(IOException.class, () -> emptyFile("/disabled", (short) 3));
    assertTrue(disabled.getMessage().contains("Support for XAttrs has been disabled"));
    assertFalse(fs.exists(new Path("/disabled")));
    cluster.getConfiguration(0).setBoolean(DFSConfigKeys.DFS_NAMENODE_XATTRS_ENABLED_KEY, true);
    cluster.restartNameNode();
    assertThrows(IOException.class, () -> emptyFile("/invalid-rf1", (short) 1));
    assertFalse(fs.exists(new Path("/invalid-rf1")));
  }

  @Test
  public void testDefaultOffDoesNotRequireXattrs() throws Exception {
    Configuration c = configuration(false);
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_XATTRS_ENABLED_KEY, false);
    start(c);
    emptyFile("/default-off", (short) 3);
    assertNull(profile(0, "/default-off"));
  }

  @Test
  public void testUnknownRecordedProfileCannotFallBackDuringMutation() throws Exception {
    start(configuration(true));
    emptyFile("/unknown-profile", (short) 3);
    byte[] original = profile(0, "/unknown-profile");
    replaceInternalProfile("/unknown-profile", new byte[]{1});
    try {
      assertThrows(IOException.class, () -> fs.append(new Path("/unknown-profile")));
      assertThrows(IOException.class,
          () -> fs.setReplication(new Path("/unknown-profile"), (short) 4));
      assertThrows(IOException.class, () -> fs.truncate(new Path("/unknown-profile"), 0));
    } finally {
      replaceInternalProfile("/unknown-profile", original);
    }
    assertEquals(3, fs.getFileStatus(new Path("/unknown-profile")).getReplication());
  }

  private void replaceInternalProfile(String path, byte[] value) throws Exception {
    FSNamesystem namesystem = cluster.getNamesystem();
    namesystem.writeLock(RwLockMode.GLOBAL);
    FSDirectory directory = namesystem.getFSDirectory();
    directory.writeLock();
    try {
      INodesInPath iip = directory.getINodesInPath(path, FSDirectory.DirOp.WRITE);
      XAttr attr = XAttrHelper.buildXAttr(DatacenterFilePolicy.XATTR_NAME, value);
      // Deliberately forge persisted metadata: the validated internal setter now
      // rejects unsupported async profiles before any effect, as intended.
      java.util.List<XAttr> forged = new java.util.ArrayList<>(
          XAttrStorage.readINodeXAttrs(iip.getLastINode()));
      forged.removeIf(existing -> DatacenterFilePolicy.XATTR_NAME.equals(
          XAttrHelper.getPrefixedName(existing)));
      forged.add(attr);
      XAttrStorage.updateINodeXAttrs(iip.getLastINode(), forged, iip.getLatestSnapshotId());
      directory.getEditLog().logSetXAttrs(path, Collections.singletonList(attr), false);
    } finally {
      directory.writeUnlock();
      namesystem.writeUnlock(RwLockMode.GLOBAL, "replaceInternalProfileForTest");
    }
    namesystem.getEditLog().logSync();
  }

  @Test
  public void testAsyncContractRejectedFromCurrentLayoutEditReplay() throws Exception {
    assertAsyncContractRejectedOnColdLoad(false);
  }

  @Test
  public void testAsyncContractRejectedFromCurrentLayoutImage() throws Exception {
    assertAsyncContractRejectedOnColdLoad(true);
  }

  private void assertAsyncContractRejectedOnColdLoad(boolean checkpoint) throws Exception {
    start(configuration(true));
    emptyFile("/future-contract", (short) 3);
    DatacenterFilePolicy current = DatacenterFilePolicy.fromBytes(profile(0, "/future-contract"));
    byte[] async = DatacenterAsyncContract.create(current, 1,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false).toBytes();
    // Deliberately bypass public admission to model future/corrupt stored metadata.
    // The normal runtime API must not create this preparatory contract.
    replaceInternalProfile("/future-contract", async);
    if (checkpoint) {
      fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
    }
    fs.close();
    fs = null;
    cluster.shutdownNameNode(0);
    org.apache.hadoop.test.GenericTestUtils.LogCapturer capture =
        org.apache.hadoop.test.GenericTestUtils.LogCapturer.captureLogs(
            org.slf4j.LoggerFactory.getLogger(FSImage.class));
    try {
      Exception refused = assertThrows(Exception.class, () -> cluster.restartNameNode());
      StringBuilder detail = new StringBuilder(capture.getOutput());
      for (Throwable cause = refused; cause != null; cause = cause.getCause()) {
        detail.append(cause).append(' ');
      }
      assertTrue(detail.toString().contains("Unsupported datacenter file profile"),
          detail.toString());
    } finally {
      capture.stopCapturing();
    }
  }

  @Test
  public void testQJMReplayAndManualFailover() throws Exception {
    Configuration c = configuration(true);
    c.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    c.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    qjm = new MiniQJMHACluster.Builder(c).setNumNameNodes(3).build();
    cluster = qjm.getDfsCluster();
    cluster.transitionToActive(0);
    fs = cluster.getFileSystem(0);
    emptyFile("/qjm-profile", (short) 3);
    byte[] original = profile(0, "/qjm-profile");
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertArrayEquals(original, profile(1, "/qjm-profile"));
    assertArrayEquals(original, profile(2, "/qjm-profile"));
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    assertArrayEquals(original, profile(1, "/qjm-profile"));
    cluster.restartNameNode(0);
    cluster.getNamesystem(0).getEditLogTailer().doTailEdits();
    assertArrayEquals(original, profile(0, "/qjm-profile"));
  }
}
