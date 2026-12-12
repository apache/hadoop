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
package org.apache.hadoop.hdfs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.EnumSet;
import java.util.concurrent.TimeoutException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FsShell;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.SafeModeAction;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
public class TestErasureCodingPolicyWithSnapshot {
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private Configuration conf;

  private final static int SUCCESS = 0;
  private ErasureCodingPolicy ecPolicy;
  private short groupSize;

  public ErasureCodingPolicy getEcPolicy() {
    return StripedFileTestUtil.getDefaultECPolicy();
  }

  @BeforeEach
  public void setupCluster() throws IOException {
    ecPolicy = getEcPolicy();
    groupSize = (short) (ecPolicy.getNumDataUnits()
        + ecPolicy.getNumParityUnits());
    conf = new HdfsConfiguration();
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(groupSize).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    fs.enableErasureCodingPolicy(ecPolicy.getName());
  }

  @AfterEach
  public void shutdownCluster() throws IOException {
    if (cluster != null) {
      cluster.shutdown();
      cluster = null;
    }
  }

  /**
   * Test correctness of successive snapshot creation and deletion with erasure
   * coding policies. Create snapshot of ecDir's parent directory.
   */
  @Test
  public void testSnapshotsOnErasureCodingDirsParentDir() throws Exception {
    final int len = 1024;
    final Path ecDirParent = new Path("/parent");
    final Path ecDir = new Path(ecDirParent, "ecdir");
    final Path ecFile = new Path(ecDir, "ecfile");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDirParent);
    // set erasure coding policy
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    DFSTestUtil.createFile(fs, ecFile, len, (short) 1, 0xFEED);
    String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path snap1 = fs.createSnapshot(ecDirParent, "snap1");
    final Path snap1ECDir = new Path(snap1, ecDir.getName());
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap1ECDir),
        "Got unexpected erasure coding policy");

    // Now delete the dir which has erasure coding policy. Re-create the dir again, and
    // take another snapshot
    fs.delete(ecDir, true);
    fs.mkdir(ecDir, FsPermission.getDirDefault());
    final Path snap2 = fs.createSnapshot(ecDirParent, "snap2");
    final Path snap2ECDir = new Path(snap2, ecDir.getName());
    assertNull(fs.getErasureCodingPolicy(snap2ECDir),
        "Expected null erasure coding policy");

    // Make dir again with system default ec policy
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    final Path snap3 = fs.createSnapshot(ecDirParent, "snap3");
    final Path snap3ECDir = new Path(snap3, ecDir.getName());
    // Check that snap3's ECPolicy has the correct settings
    ErasureCodingPolicy ezSnap3 = fs.getErasureCodingPolicy(snap3ECDir);
    assertEquals(ecPolicy, ezSnap3, "Got unexpected erasure coding policy");

    // Check that older snapshots still have the old ECPolicy settings
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap1ECDir),
        "Got unexpected erasure coding policy");
    assertNull(fs.getErasureCodingPolicy(snap2ECDir),
        "Expected null erasure coding policy");

    // Verify contents of the snapshotted file
    final Path snapshottedECFile = new Path(snap1.toString() + "/"
        + ecDir.getName() + "/" + ecFile.getName());
    assertEquals(contents, DFSTestUtil.readFile(fs, snapshottedECFile),
        "Contents of snapshotted file have changed unexpectedly");

    // Now delete the snapshots out of order and verify the EC policy
    // correctness
    fs.deleteSnapshot(ecDirParent, snap2.getName());
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap1ECDir),
        "Got unexpected erasure coding policy");
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap3ECDir),
        "Got unexpected erasure coding policy");
    fs.deleteSnapshot(ecDirParent, snap1.getName());
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap3ECDir),
        "Got unexpected erasure coding policy");
  }

  /**
   * Test creation of snapshot on directory has erasure coding policy.
   */
  @Test
  public void testSnapshotsOnErasureCodingDir() throws Exception {
    final Path ecDir = new Path("/ecdir");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDir);

    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap1),
        "Got unexpected erasure coding policy");
  }

  /**
   * Test verify erasure coding policy is present after restarting the NameNode.
   */
  @Test
  public void testSnapshotsOnErasureCodingDirAfterNNRestart() throws Exception {
    final Path ecDir = new Path("/ecdir");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDir);

    // set erasure coding policy
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    ErasureCodingPolicy ecSnap = fs.getErasureCodingPolicy(snap1);
    assertEquals(ecPolicy, ecSnap, "Got unexpected erasure coding policy");

    // save namespace, restart namenode, and check ec policy correctness.
    fs.setSafeMode(SafeModeAction.ENTER);
    fs.saveNamespace();
    fs.setSafeMode(SafeModeAction.LEAVE);
    cluster.restartNameNode(true);

    ErasureCodingPolicy ecSnap1 = fs.getErasureCodingPolicy(snap1);
    assertEquals(ecPolicy, ecSnap1, "Got unexpected erasure coding policy");
    assertEquals(ecSnap.getSchema(), ecSnap1.getSchema(), "Got unexpected ecSchema");
  }

  /**
   * Test copy a snapshot will not preserve its erasure coding policy info.
   */
  @Test
  public void testCopySnapshotWillNotPreserveErasureCodingPolicy()
      throws Exception {
    final int len = 1024;
    final Path ecDir = new Path("/ecdir");
    final Path ecFile = new Path(ecDir, "ecFile");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDir);

    // set erasure coding policy
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    DFSTestUtil.createFile(fs, ecFile, len, (short) 1, 0xFEED);
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");

    Path snap1Copy = new Path(ecDir.toString() + "-copy");
    final Path snap1CopyECDir = new Path("/ecdir-copy");
    String[] argv = new String[] { "-cp", "-px", snap1.toUri().toString(),
        snap1Copy.toUri().toString() };
    int ret = ToolRunner.run(new FsShell(conf), argv);
    assertEquals(SUCCESS, ret, "cp -px is not working on a snapshot");

    assertNull(fs.getErasureCodingPolicy(snap1CopyECDir),
        "Got unexpected erasure coding policy");
    assertEquals(ecPolicy, fs.getErasureCodingPolicy(snap1),
        "Got unexpected erasure coding policy");
  }

  @Test
  @Timeout(value = 300)
  public void testFileStatusAcrossNNRestart() throws IOException {
    final int len = 1024;
    final Path normalFile = new Path("/", "normalFile");
    DFSTestUtil.createFile(fs, normalFile, len, (short) 1, 0xFEED);

    final Path ecDir = new Path("/ecdir");
    final Path ecFile = new Path(ecDir, "ecFile");
    fs.mkdirs(ecDir);

    // Set erasure coding policy
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    DFSTestUtil.createFile(fs, ecFile, len, (short) 1, 0xFEED);

    // Verify FileStatus for normal and EC files
    ContractTestUtils.assertNotErasureCoded(fs, normalFile);
    ContractTestUtils.assertErasureCoded(fs, ecFile);

    cluster.restartNameNode(true);

    // Verify FileStatus for normal and EC files
    ContractTestUtils.assertNotErasureCoded(fs, normalFile);
    ContractTestUtils.assertErasureCoded(fs, ecFile);
  }

  @Test
  public void testErasureCodingPolicyOnDotSnapshotDir() throws IOException {
    final Path ecDir = new Path("/ecdir");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDir);

    // set erasure coding policy and create snapshot
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    final Path snap = fs.createSnapshot(ecDir, "snap1");

    // verify the EC policy correctness
    ErasureCodingPolicy ecSnap = fs.getErasureCodingPolicy(snap);
    assertEquals(ecPolicy, ecSnap, "Got unexpected erasure coding policy");

    // verify the EC policy is null, not an exception
    final Path ecDotSnapshotDir = new Path(ecDir, ".snapshot");
    ErasureCodingPolicy ecSnap1 = fs.getErasureCodingPolicy(ecDotSnapshotDir);
    assertNull(ecSnap1, "Got unexpected erasure coding policy");
  }

  /**
   * Test creation of snapshot on directory which changes its
   * erasure coding policy.
   */
  @Test
  public void testSnapshotsOnErasureCodingDirAfterECPolicyChanges()
          throws Exception {
    final Path ecDir = new Path("/ecdir");
    fs.mkdirs(ecDir);
    fs.allowSnapshot(ecDir);

    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    assertNull(fs.getErasureCodingPolicy(snap1), "Expected null erasure coding policy");

    // Set erasure coding policy
    final ErasureCodingPolicy ec63Policy = SystemErasureCodingPolicies
        .getByID(SystemErasureCodingPolicies.RS_6_3_POLICY_ID);
    fs.setErasureCodingPolicy(ecDir, ec63Policy.getName());
    final Path snap2 = fs.createSnapshot(ecDir, "snap2");
    assertEquals(ec63Policy, fs.getErasureCodingPolicy(snap2),
        "Got unexpected erasure coding policy");

    // Verify the EC policy correctness after the unset operation
    fs.unsetErasureCodingPolicy(ecDir);
    final Path snap3 = fs.createSnapshot(ecDir, "snap3");
    assertNull(fs.getErasureCodingPolicy(snap3), "Expected null erasure coding policy");

    // Change the erasure coding policy and take another snapshot
    final ErasureCodingPolicy ec32Policy = SystemErasureCodingPolicies
        .getByID(SystemErasureCodingPolicies.RS_3_2_POLICY_ID);
    fs.enableErasureCodingPolicy(ec32Policy.getName());
    fs.setErasureCodingPolicy(ecDir, ec32Policy.getName());
    final Path snap4 = fs.createSnapshot(ecDir, "snap4");
    assertEquals(ec32Policy, fs.getErasureCodingPolicy(snap4),
        "Got unexpected erasure coding policy");

    // Check that older snapshot still have the old ECPolicy settings
    assertNull(fs.getErasureCodingPolicy(snap1), "Expected null erasure coding policy");
    assertEquals(ec63Policy, fs.getErasureCodingPolicy(snap2),
        "Got unexpected erasure coding policy");
    assertNull(fs.getErasureCodingPolicy(snap3), "Expected null erasure coding policy");
  }

  /**
   * Length of a test file: two full stripes, so one block group per file.
   */
  private int stripedFileLength() {
    return ecPolicy.getCellSize() * ecPolicy.getNumDataUnits() * 2;
  }

  /**
   * Block removal is asynchronous (HDFS-16043), so wait until the
   * NameNode has processed pending removals before checking the number of
   * blocks.
   */
  private static void assertBlocksTotal(FSNamesystem namesystem,
      long expected, String message) throws Exception {
    BlockManagerTestUtil.waitForMarkedDeleteQueueIsEmpty(
        namesystem.getBlockManager());
    try {
      GenericTestUtils.waitFor(
          () -> namesystem.getBlocksTotal() == expected, 100, 30000);
    } catch (TimeoutException e) {
      // Fall through to the assertion below for a clear failure message.
    }
    assertEquals(expected, namesystem.getBlocksTotal(), message);
  }

  private void assertBlocksTotal(long expected, String message)
      throws Exception {
    assertBlocksTotal(cluster.getNamesystem(), expected, message);
  }

  /**
   * HDFS-17604. Renaming an erasure coded file that is in a snapshot stores
   * its block list in the snapshot diff (HDFS-15246). Deleting the renamed
   * file afterwards must not fail, neither when the operation runs nor when
   * the edit log or fsimage is loaded again, and the blocks must stay until
   * the snapshot is deleted.
   */
  @Test
  @Timeout(value = 300)
  public void testDeleteRenamedErasureCodedFileInSnapshot() throws Exception {
    final Path ecDir = new Path("/ecdir");
    final Path trashDir = new Path("/trash");
    final Path ecFile = new Path(ecDir, "ecfile");
    final Path movedFile = new Path(trashDir, "ecfile");
    fs.mkdirs(ecDir);
    fs.mkdirs(trashDir);
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    fs.allowSnapshot(ecDir);
    DFSTestUtil.createFile(fs, ecFile, stripedFileLength(), (short) 1, 0xFEED);
    final String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    final Path snapFile = new Path(snap1, ecFile.getName());
    final long blocksBefore = cluster.getNamesystem().getBlocksTotal();

    // Same sequence as "hdfs dfs -rm" (move to Trash) followed by a Trash
    // clean-up.
    assertTrue(fs.rename(ecFile, movedFile));
    assertTrue(fs.delete(movedFile, false));
    assertEquals(contents, DFSTestUtil.readFile(fs, snapFile));
    assertBlocksTotal(blocksBefore,
        "Blocks of the snapshotted file must be retained");

    // Replay the edit log.
    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertEquals(contents, DFSTestUtil.readFile(fs, snapFile));

    // Load the namespace from the fsimage.
    fs.setSafeMode(SafeModeAction.ENTER);
    fs.saveNamespace();
    fs.setSafeMode(SafeModeAction.LEAVE);
    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertEquals(contents, DFSTestUtil.readFile(fs, snapFile));
    assertBlocksTotal(blocksBefore,
        "Blocks of the snapshotted file must be retained after restart");

    fs.deleteSnapshot(ecDir, snap1.getName());
    assertBlocksTotal(0,
        "Blocks must be removed once the last snapshot is deleted");
  }

  /**
   * HDFS-17604. Deleting a snapshot must not fail when an earlier snapshot
   * diff of an erasure coded file holds the block list from a rename.
   */
  @Test
  public void testDeleteSnapshotAfterErasureCodedFileRenamedAndDeleted()
      throws Exception {
    final Path ecDir = new Path("/ecdir");
    final Path ecFile = new Path(ecDir, "ecfile");
    final Path renamedFile = new Path(ecDir, "ecfile.renamed");
    fs.mkdirs(ecDir);
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    fs.allowSnapshot(ecDir);
    DFSTestUtil.createFile(fs, ecFile, stripedFileLength(), (short) 1, 0xFEED);
    final String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    assertTrue(fs.rename(ecFile, renamedFile));
    final Path snap2 = fs.createSnapshot(ecDir, "snap2");
    assertTrue(fs.delete(renamedFile, false));

    fs.deleteSnapshot(ecDir, snap2.getName());
    assertEquals(contents,
        DFSTestUtil.readFile(fs, new Path(snap1, ecFile.getName())));

    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertEquals(contents,
        DFSTestUtil.readFile(fs, new Path(snap1, ecFile.getName())));

    fs.deleteSnapshot(ecDir, snap1.getName());
    assertBlocksTotal(0,
        "Blocks must be removed once the last snapshot is deleted");
  }

  /**
   * HDFS-17604. Block groups appended to an erasure coded file after it was
   * renamed are not part of the snapshot and must be removed when the file
   * is deleted, while the snapshotted block group is retained.
   */
  @Test
  public void testDeleteRenamedAndAppendedErasureCodedFileInSnapshot()
      throws Exception {
    final Path ecDir = new Path("/ecdir");
    final Path trashDir = new Path("/trash");
    final Path ecFile = new Path(ecDir, "ecfile");
    final Path movedFile = new Path(trashDir, "ecfile");
    final int len = stripedFileLength();
    fs.mkdirs(ecDir);
    fs.mkdirs(trashDir);
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    fs.allowSnapshot(ecDir);
    DFSTestUtil.createFile(fs, ecFile, len, (short) 1, 0xFEED);
    final String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    assertBlocksTotal(1, "Expected one block group");

    assertTrue(fs.rename(ecFile, movedFile));
    try (FSDataOutputStream out = fs.append(movedFile,
        EnumSet.of(CreateFlag.APPEND, CreateFlag.NEW_BLOCK), 4096, null)) {
      out.write(StripedFileTestUtil.generateBytes(len));
    }
    assertBlocksTotal(2, "Expected two block groups after the append");

    assertTrue(fs.delete(movedFile, false));
    assertBlocksTotal(1,
        "Only the block group in the snapshot must be retained");
    assertEquals(contents,
        DFSTestUtil.readFile(fs, new Path(snap1, ecFile.getName())));

    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertBlocksTotal(1,
        "Only the block group in the snapshot must be retained after restart");

    fs.deleteSnapshot(ecDir, snap1.getName());
    assertBlocksTotal(0,
        "Blocks must be removed once the last snapshot is deleted");
  }

  /**
   * HDFS-17604. An erasure coded file renamed from one snapshottable
   * directory into another becomes a {@code DstReference} in the created
   * list of the destination's snapshot diff. Deleting it, and later both
   * snapshots, must not fail and must remove the blocks.
   */
  @Test
  @Timeout(value = 300)
  public void testDeleteErasureCodedFileRenamedAcrossSnapshottableDirs()
      throws Exception {
    final Path srcDir = new Path("/src");
    final Path dstDir = new Path("/dst");
    final Path ecFile = new Path(srcDir, "ecfile");
    final Path movedFile = new Path(dstDir, "ecfile");
    fs.mkdirs(srcDir);
    fs.mkdirs(dstDir);
    fs.setErasureCodingPolicy(srcDir, ecPolicy.getName());
    fs.setErasureCodingPolicy(dstDir, ecPolicy.getName());
    fs.allowSnapshot(srcDir);
    fs.allowSnapshot(dstDir);
    DFSTestUtil.createFile(fs, ecFile, stripedFileLength(), (short) 1, 0xFEED);
    final String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path srcSnap = fs.createSnapshot(srcDir, "s1");
    final Path dstSnap = fs.createSnapshot(dstDir, "d1");

    assertTrue(fs.rename(ecFile, movedFile));
    assertTrue(fs.delete(movedFile, false));
    assertEquals(contents,
        DFSTestUtil.readFile(fs, new Path(srcSnap, ecFile.getName())));
    assertBlocksTotal(1, "The snapshotted block group must be retained");

    // Replay the edit log before deleting the snapshots.
    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertEquals(contents,
        DFSTestUtil.readFile(fs, new Path(srcSnap, ecFile.getName())));

    fs.deleteSnapshot(dstDir, dstSnap.getName());
    fs.deleteSnapshot(srcDir, srcSnap.getName());
    assertBlocksTotal(0,
        "Blocks must be removed once the last snapshot is deleted");
  }

  /**
   * HDFS-17604. Same sequence as the stack trace in the JIRA: an erasure
   * coded file is renamed into another directory of the same snapshot, that
   * directory is moved out of the snapshottable directory (for example to
   * Trash) and then deleted. The delete goes through
   * {@code DstReference#destroyAndCollectBlocks},
   * {@code DirectoryWithSnapshotFeature#destroyDstSubtree} and
   * {@code ChildrenDiff#destroyCreatedList}.
   */
  @Test
  @Timeout(value = 300)
  public void testDeleteMovedDirectoryWithRenamedErasureCodedFile()
      throws Exception {
    final Path ecDir = new Path("/ecdir");
    final Path dirA = new Path(ecDir, "a");
    final Path dirB = new Path(ecDir, "b");
    final Path trashDir = new Path("/trash");
    final Path ecFile = new Path(dirA, "ecfile");
    final Path movedDir = new Path(trashDir, "b");
    fs.mkdirs(dirA);
    fs.mkdirs(dirB);
    fs.mkdirs(trashDir);
    fs.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    fs.allowSnapshot(ecDir);
    DFSTestUtil.createFile(fs, ecFile, stripedFileLength(), (short) 1, 0xFEED);
    final String contents = DFSTestUtil.readFile(fs, ecFile);
    final Path snap1 = fs.createSnapshot(ecDir, "snap1");
    final Path snapFile = new Path(snap1, "a/ecfile");

    assertTrue(fs.rename(ecFile, new Path(dirB, "ecfile")));
    assertTrue(fs.rename(dirB, movedDir));
    assertTrue(fs.delete(movedDir, true));
    assertEquals(contents, DFSTestUtil.readFile(fs, snapFile));
    assertBlocksTotal(1, "The snapshotted block group must be retained");

    // Replay the edit log before deleting the snapshot.
    cluster.restartNameNode(true);
    fs = cluster.getFileSystem();
    assertEquals(contents, DFSTestUtil.readFile(fs, snapFile));

    fs.deleteSnapshot(ecDir, snap1.getName());
    assertBlocksTotal(0,
        "Blocks must be removed once the last snapshot is deleted");
  }

  /**
   * HDFS-17604. The standby NameNode must apply the delete of a renamed
   * erasure coded file in a snapshot while tailing the edit log, and must
   * be able to become active afterwards.
   */
  @Test
  @Timeout(value = 300)
  public void testStandbyTailsDeleteOfRenamedErasureCodedFileInSnapshot()
      throws Exception {
    shutdownCluster();
    conf = new HdfsConfiguration();
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    cluster = new MiniDFSCluster.Builder(conf)
        .nnTopology(MiniDFSNNTopology.simpleHATopology())
        .numDataNodes(groupSize)
        .build();
    cluster.waitActive();
    cluster.transitionToActive(0);
    DistributedFileSystem active = cluster.getFileSystem(0);
    active.enableErasureCodingPolicy(ecPolicy.getName());

    final Path ecDir = new Path("/ecdir");
    final Path trashDir = new Path("/trash");
    final Path ecFile = new Path(ecDir, "ecfile");
    final Path movedFile = new Path(trashDir, "ecfile");
    active.mkdirs(ecDir);
    active.mkdirs(trashDir);
    active.setErasureCodingPolicy(ecDir, ecPolicy.getName());
    active.allowSnapshot(ecDir);
    DFSTestUtil.createFile(active, ecFile, stripedFileLength(), (short) 1,
        0xFEED);
    final String contents = DFSTestUtil.readFile(active, ecFile);
    final Path snap1 = active.createSnapshot(ecDir, "snap1");
    assertTrue(active.rename(ecFile, movedFile));
    assertTrue(active.delete(movedFile, false));

    final NameNode nn0 = cluster.getNameNode(0);
    final NameNode nn1 = cluster.getNameNode(1);
    HATestUtil.waitForStandbyToCatchUp(nn0, nn1);
    assertTrue(nn1.isStandbyState(), "Standby NameNode must still be running");
    assertBlocksTotal(nn0.getNamesystem(), 1,
        "Active NameNode must retain the snapshotted block group");
    assertBlocksTotal(nn1.getNamesystem(), 1,
        "Standby NameNode must retain the snapshotted block group");

    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    final DistributedFileSystem newActive = cluster.getFileSystem(1);
    assertEquals(contents,
        DFSTestUtil.readFile(newActive, new Path(snap1, ecFile.getName())));
    newActive.deleteSnapshot(ecDir, snap1.getName());
    assertBlocksTotal(nn1.getNamesystem(), 0,
        "Blocks must be removed once the last snapshot is deleted");
  }
}
