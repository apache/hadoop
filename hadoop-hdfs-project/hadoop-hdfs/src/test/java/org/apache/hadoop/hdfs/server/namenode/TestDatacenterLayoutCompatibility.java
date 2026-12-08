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

import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;
import org.apache.hadoop.hdfs.util.MD5FileUtils;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Timeout(120)
public class TestDatacenterLayoutCompatibility {
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private Configuration conf;
  @TempDir
  private java.nio.file.Path temporary;

  private void start(boolean record) throws Exception {
    conf = new HdfsConfiguration();
    conf.setClass("dfs.block.replicator.classname", BlockPlacementPolicyDatacenter.class,
        BlockPlacementPolicy.class);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, record);
    conf.set("dfs.ha.primary.datacenter", "dc1");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack1=dc1,/rack2=dc2");
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(0).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
  }

  private void create(String name) throws Exception {
    fs.create(new Path(name), true, 4096, (short) 3, 1024 * 1024).close();
  }

  private List<File> currentDirs() {
    List<File> result = new ArrayList<>();
    cluster.getNamesystem().getFSImage().getStorage().dirIterator()
        .forEachRemaining(sd -> result.add(sd.getCurrentDir()));
    return result;
  }

  private static String messages(Throwable failure) {
    StringBuilder out = new StringBuilder();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      out.append(t).append(' ');
    }
    return out.toString();
  }

  @Test
  public void testFeatureLayoutAndOrdinaryAttributes() throws Exception {
    assertEquals(-71, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    assertTrue(NameNodeLayoutVersion.supports(NameNodeLayoutVersion.Feature.DATACENTER_FILE_POLICY,
        -68));
    assertFalse(NameNodeLayoutVersion.supports(NameNodeLayoutVersion.Feature.DATACENTER_FILE_POLICY,
        -67));
    XAttr profile = XAttrHelper.buildXAttr(DatacenterFilePolicy.XATTR_NAME,
        DatacenterFilePolicy.synchronous("dc1", 1, Collections.singletonList("dc2")).toBytes());
    assertThrows(IOException.class, () -> DatacenterProfileLayout.requireSupported(
        Collections.singletonList(profile), -67));
    DatacenterProfileLayout.requireSupported(Collections.singletonList(profile), -68);
    DatacenterProfileLayout.requireSupported(Collections.singletonList(
        XAttrHelper.buildXAttr("user.hdfs.multidc.file.policy", new byte[]{1})), -67);
    assertEquals(-67, FSNamesystem.getEffectiveLayoutVersion(true, -67,
        NameNodeLayoutVersion.MINIMUM_COMPATIBLE_LAYOUT_VERSION, -68));
  }

  @Test
  public void testOldRollingLayoutBlocksProfileBeforeOverwriteAndMkdir() throws Exception {
    start(false);
    create("/existing");
    FSNamesystem ns = cluster.getNamesystem();
    long original = ns.getFSDirectory().getINode("/existing").getId();
    ns.getFSImage().getStorage().layoutVersion = -67;
    ns.setRollingUpgradeInfo(true, System.currentTimeMillis());
    try {
      assertEquals(-67, ns.getEffectiveLayoutVersion());
      create("/ordinary"); // Disabled recording preserves the old-layout path.
      conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
      ns.writeLock(RwLockMode.BM);
      try {
        ns.getBlockManager().refreshBlockPlacementPolicy(conf);
      } finally {
        ns.writeUnlock(RwLockMode.BM, "testProfileLayoutPolicy");
      }
      Exception failure = assertThrows(Exception.class, () -> create("/existing"));
      assertTrue(messages(failure).contains("DATACENTER_FILE_POLICY"), messages(failure));
      assertEquals(original, ns.getFSDirectory().getINode("/existing").getId());
      assertThrows(Exception.class, () -> create("/new-parent/file"));
      assertFalse(fs.exists(new Path("/new-parent")));
    } finally {
      ns.getRollingUpgradeInfo().finalize(System.currentTimeMillis());
      ns.getFSImage().getStorage().layoutVersion = -70;
    }
    create("/after-finalize");
    assertTrue(ns.getFSDirectory().getINode("/after-finalize").asFile().hasDatacenterFilePolicy());
  }

  @Test
  public void testOldHeaderWithProfileEditIsRejectedDuringReplay() throws Exception {
    start(true);
    create("/profiled");
    List<File> directories = currentDirs();
    fs.close(); fs = null;
    cluster.shutdownNameNode(0);
    int changed = 0;
    for (File directory : directories) {
      for (File file : directory.listFiles()) {
        if (file.getName().startsWith("edits_") && !file.getName().endsWith(".md5")) {
          try (RandomAccessFile edit = new RandomAccessFile(file, "rw")) {
            edit.writeInt(-67);
          }
          changed++;
        }
      }
    }
    assertTrue(changed > 0);
    Exception rejected = assertThrows(Exception.class, () -> cluster.restartNameNode());
    assertTrue(messages(rejected).contains("Datacenter metadata requires NameNode layout"),
        messages(rejected));
  }

  private void oldImageHeader(File image) throws Exception {
    byte[] bytes = Files.readAllBytes(image.toPath());
    int length = ByteBuffer.wrap(bytes, bytes.length - 4, 4).getInt();
    FsImageProto.FileSummary summary;
    try (RandomAccessFile file = new RandomAccessFile(image, "r")) {
      summary = FSImageUtil.loadSummary(file);
    }
    ByteArrayOutputStream suffix = new ByteArrayOutputStream();
    summary.toBuilder().setLayoutVersion(-67).build().writeDelimitedTo(suffix);
    ByteArrayOutputStream rebuilt = new ByteArrayOutputStream();
    rebuilt.write(bytes, 0, bytes.length - 4 - length);
    suffix.writeTo(rebuilt);
    rebuilt.write(ByteBuffer.allocate(4).putInt(suffix.size()).array());
    Files.write(image.toPath(), rebuilt.toByteArray());
    MD5FileUtils.saveMD5File(image, MD5FileUtils.computeMd5ForFile(image));
  }

  @Test
  public void testOldImageHeaderWithProfileIsRejectedDuringUpgrade() throws Exception {
    start(true);
    create("/profiled");
    fs.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    List<File> directories = currentDirs();
    fs.close(); fs = null;
    cluster.shutdownNameNode(0);
    for (File directory : directories) {
      for (File file : directory.listFiles()) {
        if (file.getName().matches("fsimage_[0-9]+")) {
          oldImageHeader(file);
        }
      }
      File version = new File(directory, "VERSION");
      Properties properties = new Properties();
      try (InputStream in = Files.newInputStream(version.toPath())) {
        properties.load(in);
      }
      properties.setProperty("layoutVersion", "-67");
      try (java.io.OutputStream out = Files.newOutputStream(version.toPath())) {
        properties.store(out, null);
      }
    }
    org.apache.hadoop.test.GenericTestUtils.LogCapturer capture =
        org.apache.hadoop.test.GenericTestUtils.LogCapturer.captureLogs(
            org.slf4j.LoggerFactory.getLogger(FSImage.class));
    try {
      assertThrows(Exception.class, () -> cluster.restartNameNode("-upgrade"));
      assertTrue(capture.getOutput().contains("Datacenter metadata requires NameNode layout"),
          capture.getOutput());
    } finally {
      capture.stopCapturing();
    }
  }

  private java.nio.file.Path baseline() {
    String property = System.getProperty("hdfs.multidc.compat.baseline.dir");
    assumeTrue(property != null,
        "Supply a separately built pre-feature baseline for real old-binary probes");
    java.nio.file.Path base = Paths.get(property).toAbsolutePath();
    assertTrue(Files.isDirectory(base.resolve("hadoop-hdfs-project/hadoop-hdfs/target/classes")));
    return base;
  }

  private String probe(String mode, File input) throws Exception {
    baseline();
    if (mode.equals("positive") || mode.equals("prepare-rolling")) {
      assertTrue(probe("format", input).contains("OLD_NN_FORMATTED_OWN_LAYOUT"));
    }
    String output = org.apache.hadoop.hdfs.LegacyDatacenterProcess.run(
        LegacyDatacenterLayoutProbe.class, temporary,
        java.util.Arrays.asList(mode, input.toString(),
            Integer.toString(NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION)), 45);
    assertTrue(output.contains("LEGACY_LAYOUT=-67"), output);
    return output;
  }

  @Test
  public void testActualOldNameNodeRejectsNewNamespace() throws Exception {
    baseline();
    assertTrue(probe("positive",
        temporary.resolve("old-name").toFile()).contains("OLD_NN_ACCEPTED_OWN_LAYOUT"));
    start(true); create("/profiled");
    fs.setSafeMode(SafeModeAction.SAFEMODE_ENTER); fs.saveNamespace();
    File directory = currentDirs().get(0).getParentFile();
    fs.close(); fs = null; cluster.shutdownNameNode(0);
    assertTrue(probe("namenode", directory).contains("OLD_NN_REJECTED_FUTURE_LAYOUT"));
  }

  @Test
  public void testActualOldEditReaderRejectsNewJournalHeader() throws Exception {
    baseline();
    File own = temporary.resolve("own-name").toFile();
    probe("positive", own);
    File oldEdit = Arrays.stream(new File(own, "current").listFiles())
        .filter(f -> f.getName().matches("edits_[0-9]+-[0-9]+")).findFirst().orElseThrow();
    assertTrue(probe("edits-accept", oldEdit).contains("OLD_READER_ACCEPTED_OWN_EDITS"));
    start(true); create("/profiled");
    File current = currentDirs().get(0);
    fs.close(); fs = null; cluster.shutdownNameNode(0);
    File newEdit = Arrays.stream(current.listFiles())
        .filter(f -> f.getName().matches("edits_[0-9]+-[0-9]+")).findFirst().orElseThrow();
    assertTrue(probe("edits-reject", newEdit).contains("OLD_READER_REJECTED_FUTURE_EDITS"));
  }

  @Test
  public void testNewNameNodeUpgradesActualOldUnprofiledNamespace() throws Exception {
    baseline();
    File own = temporary.resolve("upgrade-name").toFile();
    assertTrue(probe("positive", own).contains("OLD_NN_ACCEPTED_OWN_LAYOUT"));
    conf = new HdfsConfiguration();
    conf.set("dfs.namenode.name.dir", own.toURI().toString());
    conf.set("dfs.namenode.edits.dir", own.toURI().toString());
    conf.set("dfs.namenode.rpc-address", "127.0.0.1:0");
    conf.set("dfs.namenode.http-address", "127.0.0.1:0");
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(0).manageNameDfsDirs(false)
        .format(false).startupOption(HdfsServerConstants.StartupOption.UPGRADE)
        .build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    create("/ordinary-after-upgrade");
    assertEquals(-70, cluster.getNamesystem().getFSImage().getStorage().getLayoutVersion());
    assertFalse(cluster.getNamesystem().getFSDirectory().getINode("/ordinary-after-upgrade")
        .asFile().hasDatacenterFilePolicy());
  }

  private void startActualRollingNamespace(File own) throws Exception {
    conf = new HdfsConfiguration();
    conf.set("dfs.namenode.name.dir", own.toURI().toString());
    conf.set("dfs.namenode.edits.dir", own.toURI().toString());
    conf.set("dfs.namenode.rpc-address", "127.0.0.1:0");
    conf.set("dfs.namenode.http-address", "127.0.0.1:0");
    org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption option =
        org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption.ROLLINGUPGRADE;
    option.setRollingUpgradeStartupOption("started");
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(0).manageNameDfsDirs(false)
        .format(false).startupOption(option).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    assertTrue(cluster.getNamesystem().isRollingUpgrade());
    assertEquals(-67, cluster.getNamesystem().getEffectiveLayoutVersion());
  }

  @Test
  public void testActualRollingUpgradeKeepsOrdinaryNamespaceDowngradable() throws Exception {
    baseline();
    File own = temporary.resolve("rolling-compatible").toFile();
    assertTrue(probe("prepare-rolling", own).contains("OLD_NN_PREPARED_ROLLING_UPGRADE"));
    startActualRollingNamespace(own);
    create("/ordinary-during-rolling");
    org.apache.hadoop.fs.FSDataOutputStream open = fs.create(
        new Path("/ordinary-open-during-rolling"), true, 4096, (short) 3, 1024 * 1024);
    open.hflush(); // Empty ordinary UC file also has a legacy-compatible FileUC.
    fs.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace(); // No pending truncate: retain an old-reader-compatible image.
    fs.setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
    assertEquals(-67, cluster.getNamesystem().getEffectiveLayoutVersion());
    open.close(); // The old reader must load UC from image, then replay CLOSE.
    fs.close(); fs = null; cluster.shutdownNameNode(0);
    String output = probe("rolling-accept", own);
    assertTrue(output.contains("OLD_NN_ACCEPTED_COMPATIBLE_ROLLING_NAMESPACE"), output);
    assertTrue(output.contains("OLD_READER_OPEN_UC_CHECKPOINT_AND_CLOSE_REPLAYED"), output);
  }

  @Test
  public void testActualRollingFinalizeRollsOldSegmentBeforeProfileActivation() throws Exception {
    baseline();
    File own = temporary.resolve("rolling-activation").toFile();
    probe("prepare-rolling", own);
    startActualRollingNamespace(own);
    FSNamesystem ns = cluster.getNamesystem();
    create("/ordinary-during-rolling");
    conf.setClass("dfs.block.replicator.classname", BlockPlacementPolicyDatacenter.class,
        BlockPlacementPolicy.class);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    conf.set("dfs.ha.primary.datacenter", "dc1");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack1=dc1,/rack2=dc2");
    ns.writeLock(RwLockMode.BM);
    try {
      ns.getBlockManager().refreshBlockPlacementPolicy(conf);
    } finally {
      ns.writeUnlock(RwLockMode.BM, "testRollingProfilePolicy");
    }
    Exception blocked = assertThrows(Exception.class, () -> create("/profile-too-early"));
    assertTrue(messages(blocked).contains("DATACENTER_FILE_POLICY"), messages(blocked));
    fs.rollingUpgrade(org.apache.hadoop.hdfs.protocol.HdfsConstants.RollingUpgradeAction.FINALIZE);
    assertEquals(-70, ns.getEffectiveLayoutVersion());
    assertEquals(-67, ns.getEditLog().getCurrentSegmentLayoutVersion());
    create("/activated");
    assertEquals(-70, ns.getEditLog().getCurrentSegmentLayoutVersion());
    assertTrue(ns.getFSDirectory().getINode("/activated").asFile().hasDatacenterFilePolicy());
    // Replay must see a matching -70 header, not a profile hidden under -67.
    fs.close(); fs = null;
    cluster.restartNameNode();
    fs = cluster.getFileSystem();
    assertTrue(cluster.getNamesystem().getFSDirectory().getINode("/activated")
        .asFile().hasDatacenterFilePolicy());
  }

  @AfterEach
  public void stop() throws Exception {
    if (fs != null) {
      fs.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
  }
}
