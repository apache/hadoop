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
import java.net.InetSocketAddress;
import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.EnumSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options.ChecksumOpt;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.fs.XAttrSetFlag;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.DFSClient;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncAuthorityTestPeer;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.thirdparty.protobuf.ServiceException;
import org.apache.hadoop.thirdparty.protobuf.UnknownFieldSet;
import org.apache.hadoop.util.DataChecksum;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/** Ordinary create integration, with separate legacy and activated native fixtures. */
@Timeout(120)
public class TestDatacenterAsyncFilesystemCreate {
  private static final String CLIENT_ENABLED = "dfs.client.datacenter.async.enabled";
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private DatacenterAsyncAuthorityTestPeer first;
  private DatacenterAsyncAuthorityTestPeer second;
  private String pool;

  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks,
      boolean hflushSync) throws Exception {
    Configuration c = new HdfsConfiguration();
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_POSIX_ACL_INHERITANCE_ENABLED_KEY, true);
    c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .HFLUSH_SYNC_KEY,
        hflushSync);
    c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract.ENABLED_KEY,
        asyncCreate);
    c.setLong(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .BACKLOG_BLOCKS_KEY,
        backlogBlocks);
    c.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, true);
    c.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    c.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
    c.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    c.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    c.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1500);
    c.setFloat(DFSConfigKeys.DFS_NAMENODE_SAFEMODE_THRESHOLD_PCT_KEY, 0);
    if (datanodes == 3) {
      c.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
      c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
          org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter.class,
          org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy.class);
      c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .ENABLED_KEY, true);
      c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .RECORD_FILE_PROFILE_KEY, true);
      c.setInt(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .LOCAL_MINIMUM_KEY, 2);
      c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
      c.set(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .REMOTE_SITES_KEY, "dc2");
      c.set(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .RACK_MAP_KEY,
          "/rack1=dc1,/rack2=dc1,/rack3=dc2");
    }
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(c);
    builder.getDfsBuilder().numDataNodes(datanodes);
    if (datanodes == 2) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2"});
    } else if (datanodes == 3) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2", "/rack3"});
    }
    qjm = builder.build();
    cluster = qjm.getDfsCluster();
    cluster.transitionToActive(0);
    fs = cluster.getFileSystem(0);
    FSNamesystem ns = cluster.getNamesystem(0);
    if (seal) {
      activateSeal(ns);
    }
    pool = ns.getBlockPoolId();
  }

  private void activateSeal(FSNamesystem ns) throws IOException {
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      FSDirectory dir = ns.getFSDirectory();
      dir.writeLock();
      try {
        java.util.List<XAttr> marker = Collections.singletonList(
            XAttrHelper.buildXAttr(DatacenterAsyncNamespace.SEAL_XATTR, new byte[]{1}));
        // Qualification-only internal seal; public async activation is still absent.
        FSDirXAttrOp.unprotectedSetXAttrs(dir, dir.getINodesInPath("/", FSDirectory.DirOp.WRITE),
            marker, EnumSet.of(XAttrSetFlag.CREATE));
        ns.getEditLog().logSetXAttrs("/", marker, false);
      } finally {
        dir.writeUnlock();
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "qualificationAsyncBootstrapSeal");
    }
    ns.getEditLog().logSync();
  }

  private void startNative(boolean seal, boolean enabled) throws Exception {
    start(seal, 3, enabled, 8192, false);
    activatePoolsAndClient();
  }

  private void activatePoolsAndClient() throws Exception {
    first = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(0), pool);
    second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
    cluster.triggerHeartbeats();
    GenericTestUtils.waitFor(() -> first.managedEpoch() > 0 && second.managedEpoch() > 0,
        50, 10000);
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
  }

  @AfterEach
  public void close() throws Exception {
    try {
      if (second != null) {
        second.close();
      }
    } finally {
      try {
        if (first != null) {
          first.close();
        }
      } finally {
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
    }
  }

  private void assertBytes(Path path, byte[] expected) throws IOException {
    cluster.triggerBlockReports();
    try (var in = fs.open(path)) {
      byte[] actual = new byte[expected.length];
      in.readFully(actual);
      assertArrayEquals(expected, actual);
      assertEquals(-1, in.read());
    }
  }

  @Test
  public void testDefaultFalseOrdinaryCreateAndOverwrite() throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    assertFalse(fs.getConf().getBoolean(CLIENT_ENABLED, false));
    Path path = new Path("/legacy");
    for (int value : new int[]{11, 29}) {
      try (var out = fs.create(path, true, 4096, (short) 1, 4096)) {
        out.write(value);
      }
      assertBytes(path, new byte[]{(byte) value});
    }
    assertTrue(cluster.getNamesystem().getDatacenterAsyncNamespace().records().isEmpty());
  }

  @Test
  public void testActivationOnPromotionPreservesOrdinaryDataAndSurvivesFailover()
      throws Exception {
    start(false, 3, true, 8192, false);
    Path legacy = new Path("/before-activation");
    Path async = new Path("/after-activation");
    byte[] legacyBytes = {11, 12};
    byte[] asyncBytes = {21, 22};
    try (var out = fs.create(legacy, false, 4096, (short) 3, 4096)) {
      out.write(legacyBytes);
    }
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
    assertThrows(IOException.class, () -> fs.create(async, false));
    assertFalse(fs.exists(async));

    cluster.getConfiguration(0).set(DFSConfigKeys.DFS_NAMENODE_DATACENTER_ASYNC_ACTIVATE_POOL_KEY,
        pool);
    for (var dn : cluster.getDataNodes()) {
      dn.getConf().set(DFSConfigKeys.DFS_DATANODE_DATACENTER_ASYNC_ACTIVATE_POOL_KEY, pool);
    }
    fs.close();
    cluster.restartNameNode(0, false);
    cluster.transitionToActive(0);
    cluster.waitActive(0);
    cluster.triggerHeartbeats();
    first = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(cluster.getDataNodes().get(0),
        pool);
    second = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(cluster.getDataNodes().get(1),
        pool);
    GenericTestUtils.waitFor(() -> first.managedEpoch() > 0 && second.managedEpoch() > 0,
        50, 10000);
    fs = cluster.getFileSystem(0);
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
    assertBytes(legacy, legacyBytes);
    try (var out = fs.create(async, false, 4096, (short) 3, 4096)) {
      out.write(asyncBytes);
      out.hsync();
    }
    assertBytes(async, asyncBytes);
    fs.close();
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    fs = cluster.getFileSystem(1);
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
    assertBytes(legacy, legacyBytes);
    assertBytes(async, asyncBytes);
    GenericTestUtils.waitFor(() -> {
      try {
        return cluster.getNamesystem(1).getDatacenterAsyncNamespace().records().size() == 1;
      } catch (org.apache.hadoop.ipc.RetriableException pendingCommit) {
        return false;
      } catch (IOException failure) {
        throw new java.io.UncheckedIOException(failure);
      }
    }, 50, 10000);
  }

  @Test
  public void testFileSystemCreateMultipleBlocksAndOverwriteGuard() throws Exception {
    startNative(true, true);
    FileSystem api = fs;
    Path path = new Path("/parent/multi");
    byte[] expected = new byte[8192 + 17];
    for (int i = 0; i < expected.length; i++) {
      expected[i] = (byte) (31 * i + 9);
    }
    // FileSystem's boolean overload supplies CREATE|OVERWRITE even for this new path.
    try (var out = api.create(path, true, 4096, (short) 3, 4096)) {
      out.write(expected);
      out.hsync();
    }
    var inode = cluster.getNamesystem(0).getFSDirectory().getINode(path.toString()).asFile();
    long id = inode.getId();
    assertFalse(inode.isUnderConstruction());
    assertEquals(3, inode.getBlocks().length);
    assertEquals(3, fs.getFileStatus(path).getReplication());
    assertEquals(4096, fs.getFileStatus(path).getBlockSize());
    assertEquals(3, cluster.getNamesystem(0).getDatacenterAsyncNamespace().records().size());
    assertBytes(path, expected);
    long txid = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> api.create(path, true));
    assertThrows(IOException.class, () -> api.create(path, false));
    assertEquals(txid, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
    assertEquals(id, fs.getClient().getFileInfo(path.toString()).getFileId());
    assertBytes(path, expected);
  }

  @Test
  public void testNonRecursiveUmaskAndBuilder() throws Exception {
    startNative(true, true);
    fs.getConf().set("fs.permissions.umask-mode", "027");
    // DFSClient captures the umask at construction.
    try (var client = new DFSClient(fs.getUri(), fs.getConf())) {
      Path missing = new Path("/missing/child");
      assertThrows(IOException.class, () -> client.create(missing.toString(),
          new FsPermission((short) 0666), EnumSet.of(CreateFlag.CREATE), false,
          (short) 3, 4096, null, 4096, null));
      assertFalse(fs.exists(missing.getParent()));
      fs.mkdirs(new Path("/present"));
      try (var out = client.create("/present/masked", new FsPermission((short) 0666),
          EnumSet.of(CreateFlag.CREATE), false, (short) 3, 4096, null, 4096,
          new ChecksumOpt(DataChecksum.Type.CRC32, 512))) {
        out.write(7);
      }
      assertEquals(new FsPermission((short) 0640),
          fs.getFileStatus(new Path("/present/masked")).getPermission());
      // primitiveCreate takes an already masked, absolute permission.
      try (var out = client.primitiveCreate("/present/absolute", new FsPermission((short) 0666),
          EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE), false,
          (short) 3, 4096, null, 4096, null)) {
        out.write(8);
      }
      assertEquals(new FsPermission((short) 0666),
          fs.getFileStatus(new Path("/present/absolute")).getPermission());
      Path aclParent = new Path("/default-acl");
      fs.mkdirs(aclParent);
      fs.setAcl(aclParent, org.apache.hadoop.fs.permission.AclEntry.parseAclSpec(
          "default:user::rwx,default:user:named:rwx,default:group::r-x,"
              + "default:mask::rwx,default:other::---", true));
      try (var out = client.create("/default-acl/inherited", new FsPermission((short) 0666),
          EnumSet.of(CreateFlag.CREATE), false, (short) 3, 4096, null, 4096, null)) {
        out.write(10);
      }
      assertEquals((short) 0660,
          fs.getFileStatus(new Path("/default-acl/inherited")).getPermission().toShort());
    }
    try (var out = fs.createFile(new Path("/present/builder")).replication((short) 3)
        .blockSize(4096).build()) {
      out.write(9);
    }
    assertBytes(new Path("/present/masked"), new byte[]{7});
    assertBytes(new Path("/present/absolute"), new byte[]{8});
    assertBytes(new Path("/present/builder"), new byte[]{9});
    assertBytes(new Path("/default-acl/inherited"), new byte[]{10});
  }

  @Test
  public void testAutomaticLeaseRecoveryPreservesEmptyAsyncAllocationAfterFailover()
      throws Exception {
    startNative(true, true);
    String path = "/async-empty-expired-lease";
    String holder = fs.getClient().getClientName();
    var ns = cluster.getNamesystem(0);
    var permission = new org.apache.hadoop.fs.permission.PermissionStatus(
        UserGroupInformation.getCurrentUser().getShortUserName(), null,
        new FsPermission((short) 0600));
    var stat = ns.startDatacenterAsyncFile(path, permission, holder, "127.0.0.1",
        EnumSet.of(CreateFlag.CREATE), true, (short) 3, 4096,
        org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var allocation = ns.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, checksum);
    var block = new org.apache.hadoop.hdfs.protocol.ExtendedBlock(allocation.located().getBlock());
    // No packet/RBW report exists: replay on the new active has no expected locations.
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    ns = cluster.getNamesystem(1);
    long tx = ns.getEditLog().getLastWrittenTxId();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      var iip = ns.getFSDirectory().getINodesInPath(path, FSDirectory.DirOp.WRITE);
      var inode = iip.getLastINode().asFile();
      var lease = ns.getLeaseManager().getLease(inode);
      assertEquals(0, inode.getLastBlock().getNumBytes());
      assertEquals(0, inode.getLastBlock().getUnderConstructionFeature()
          .getNumExpectedLocations());
      FSNamesystem active = ns;
      for (int attempt = 0; attempt < 2; attempt++) {
        // This is the entry point called by LeaseManager, bypassing the public RPC guard.
        IOException rejected = assertThrows(IOException.class,
            () -> active.internalReleaseLease(lease, path, iip, "expired-lease-recovery"));
        assertEquals(1, inode.numBlocks(), "lease recovery must not remove the reserved block");
        assertEquals(block.getBlockId(), inode.getLastBlock().getBlockId());
        assertEquals(block.getGenerationStamp(), inode.getLastBlock().getGenerationStamp());
        assertTrue(inode.isUnderConstruction());
        assertEquals(lease, active.getLeaseManager().getLease(inode));
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertEquals(tx, active.getEditLog().getLastWrittenTxId());
        assertTrue(rejected.getMessage().contains("Async file requires aware lease recovery"));
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testAutomaticAsyncLeaseRecovery");
    }
    // A checkpoint must still contain a mutually consistent inode, block and reservation.
    try (var activeFs = cluster.getFileSystem(1)) {
      activeFs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction
          .SAFEMODE_ENTER);
      activeFs.saveNamespace();
    }
    cluster.restartNameNode(1);
    cluster.transitionToActive(1);
    ns = cluster.getNamesystem(1);
    assertEquals(1, ns.getFSDirectory().getInode(stat.getFileId()).asFile().numBlocks());
    assertEquals(block.getGenerationStamp(), ns.getBlockManager()
        .getStoredBlock(block.getLocalBlock()).getGenerationStamp());
    assertEquals(1, ns.getDatacenterAsyncNamespace().allocations().size());
  }

  @Test
  public void testDelayedCheckpointQuorumDoesNotBlockNamespaceOrSurviveFailover()
      throws Exception {
    startNative(true, true);
    var ns = cluster.getNamesystem(0);
    String path = "/async-delayed-quorum";
    String holder = fs.getClient().getClientName();
    var permission = new org.apache.hadoop.fs.permission.PermissionStatus(
        UserGroupInformation.getCurrentUser().getShortUserName(), null,
        new FsPermission((short) 0600));
    var stat = ns.startDatacenterAsyncFile(path, permission, holder, "127.0.0.1",
        EnumSet.of(CreateFlag.CREATE), true, (short) 3, 4096,
        org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var allocation = ns.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, checksum);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
    var delayedThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
    var log = NameNodeAdapterMockitoUtil.spyOnEditLog(cluster.getNameNode(0));
    org.mockito.Mockito.doAnswer(call -> {
      var result = call.callRealMethod();
      if (Thread.currentThread() == delayedThread.get()) {
        assertFalse(ns.hasReadLock(RwLockMode.GLOBAL));
        assertFalse(ns.hasWriteLock(RwLockMode.GLOBAL));
        entered.countDown();
        assertTrue(release.await(30, java.util.concurrent.TimeUnit.SECONDS));
      }
      return result;
    }).when(log).confirmAutonomousReadBoundary(org.mockito.ArgumentMatchers.anyString(),
        org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyLong());
    try {
      var pending = executor.submit(() -> {
        delayedThread.set(Thread.currentThread());
        return ns.getDatacenterAsyncCheckpointAuthority(path, stat.getFileId(), holder,
            allocation.located().getBlock(), false);
      });
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      // The quorum response is paused; an unrelated write must still acquire GLOBAL.
      assertTrue(executor.submit(() -> fs.mkdirs(new Path("/while-quorum-paused")))
          .get(5, java.util.concurrent.TimeUnit.SECONDS));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      release.countDown();
      var failure = assertThrows(java.util.concurrent.ExecutionException.class,
          () -> pending.get(10, java.util.concurrent.TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof IOException,
          "late quorum response must not authorize the former active");
      assertEquals(1, cluster.getNamesystem(1).getDatacenterAsyncNamespace().allocations().size());
    } finally {
      release.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testUnsupportedOptionsBeforeMutation() throws Exception {
    startNative(true, true);
    Path existing = new Path("/keep");
    try (var out = fs.create(existing, true, 4096, (short) 3, 4096)) {
      out.write(37);
    }
    long id = fs.getClient().getFileInfo(existing.toString()).getFileId();
    long txid = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
    for (CreateFlag flag : CreateFlag.values()) {
      if (flag == CreateFlag.CREATE || flag == CreateFlag.OVERWRITE) {
        continue;
      }
      EnumSet<CreateFlag> flags = EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE, flag);
      assertThrows(IOException.class, () -> fs.getClient().create("/keep",
          new FsPermission((short) 0600), flags, true, (short) 3, 4096, null, 4096, null));
      assertThrows(IOException.class, () -> fs.getClient().primitiveCreate("/absent",
          new FsPermission((short) 0600), flags, true, (short) 3, 4096, null, 4096, null));
    }
    assertThrows(IOException.class, () -> fs.createFile(existing).syncBlock().build());
    assertThrows(IOException.class, () -> fs.createFile(existing).ecPolicyName("RS-6-3-1024k")
        .build());
    assertThrows(IOException.class, () -> fs.createFile(existing).storagePolicyName("HOT")
        .build());
    assertThrows(IOException.class, () -> fs.createFile(existing)
        .favoredNodes(new InetSocketAddress[]{new InetSocketAddress("localhost", 1234)}).build());
    assertThrows(IOException.class, () -> fs.createFile(existing).must("unknown", "value").build());
    assertThrows(IOException.class, () -> fs.getClient().create("/keep",
        new FsPermission((short) 0600), EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE),
        true, (short) 3, 4096, null, 4096, new ChecksumOpt(DataChecksum.Type.NULL, 512)));
    assertThrows(IOException.class, () -> fs.append(existing));
    assertThrows(IOException.class, () -> fs.recoverLease(existing));
    assertFalse(fs.exists(new Path("/absent")));
    assertEquals(txid, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
    assertEquals(id, fs.getClient().getFileInfo(existing.toString()).getFileId());
    assertBytes(existing, new byte[]{37});
  }

  @Test
  public void testServerOptInCannotBeOverriddenByClient() throws Exception {
    assertServerRefuses(false, true);
  }

  @Test
  public void testNamespaceActivationCannotBeOverriddenByClient() throws Exception {
    assertServerRefuses(true, false);
  }

  private void assertServerRefuses(boolean enabled, boolean seal) throws Exception {
    // No DN activation is needed to prove that create itself refuses these contracts.
    start(seal, 3, enabled, 8192, false);
    Path existing = new Path("/ordinary-empty");
    try (var out = fs.create(existing, true, 4096, (short) 3, 4096)) {
      assertEquals(0, out.getPos());
    }
    long id = fs.getClient().getFileInfo(existing.toString()).getFileId();
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
    long txid = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> fs.create(existing, true));
    assertThrows(IOException.class, () -> fs.create(new Path("/absent"), true));
    assertEquals(id, fs.getClient().getFileInfo(existing.toString()).getFileId());
    assertFalse(fs.exists(new Path("/absent")));
    assertEquals(txid, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
  }

  @Test
  public void testValidatedOverwriteOfOrdinaryFile() throws Exception {
    start(true, 3, true, 8192, false);
    Path path = new Path("/ordinary-to-async");
    // Seed ordinary bytes before activating the protected DN pools.
    try (var out = fs.create(path, true, 4096, (short) 3, 4096)) {
      out.write(18);
    }
    assertBytes(path, new byte[]{18});
    long oldId = fs.getClient().getFileInfo(path.toString()).getFileId();
    activatePoolsAndClient();
    try (var out = fs.create(path, true, 4096, (short) 3, 4096)) {
      out.write(42);
    }
    assertTrue(oldId != fs.getClient().getFileInfo(path.toString()).getFileId());
    assertBytes(path, new byte[]{42});
  }

  @Test
  public void testInheritedEcRejectedBeforeOverwrite() throws Exception {
    start(true, 3, true, 8192, false);
    Path parent = new Path("/ec");
    fs.mkdirs(parent);
    Path path = new Path(parent, "keep");
    try (var out = fs.create(path, true, 4096, (short) 3, 1048576)) {
      assertEquals(0, out.getPos());
    }
    fs.enableErasureCodingPolicy("RS-6-3-1024k");
    fs.setErasureCodingPolicy(parent, "RS-6-3-1024k");
    long id = fs.getClient().getFileInfo(path.toString()).getFileId();
    fs.getConf().setBoolean(CLIENT_ENABLED, true);
    long txid = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> fs.create(path, true, 4096, (short) 3, 1048576));
    assertThrows(IOException.class, () -> fs.create(new Path(parent, "absent"), true,
        4096, (short) 3, 1048576));
    assertEquals(txid, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
    assertEquals(id, fs.getClient().getFileInfo(path.toString()).getFileId());
    assertFalse(fs.exists(new Path(parent, "absent")));
  }

  @Test
  public void testUnsupportedProtocolDefaultAndPrototypeWireDefaults() throws Exception {
    var unsupported = mock(ClientProtocol.class, CALLS_REAL_METHODS);
    var mode = new FsPermission((short) 0600);
    assertThrows(IOException.class, () -> unsupported.createDatacenterAsyncFile("/new", mode,
        "client", (short) 3, 4096, EnumSet.of(CreateFlag.CREATE), true));
    var server = mock(ClientProtocol.class);
    var translator = new ClientNamenodeProtocolServerSideTranslatorPB(server);
    var request = ClientNamenodeProtocolProtos.CreateDatacenterAsyncFileRequestProto.newBuilder()
        .setSrc("/new").setHolder("client").setReplication(3).setBlockSize(4096)
        .setPermission(PBHelperClient.convert(mode)).build();
    // Mock returns no identity; dispatch still proves absent fields retain prototype semantics.
    assertThrows(ServiceException.class, () -> translator.createDatacenterAsyncFile(null, request));
    verify(server).createDatacenterAsyncFile("/new", mode, "client", (short) 3, 4096,
        EnumSet.of(CreateFlag.CREATE), true);
    assertThrows(ServiceException.class, () -> translator.createDatacenterAsyncFile(null,
        request.toBuilder().setCreateFlag(3).setCreateParent(false).build()));
    verify(server).createDatacenterAsyncFile("/new", mode, "client", (short) 3, 4096,
        EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE), false);
  }

  @Test
  public void testPermissionDeniedBeforeCreate() throws Exception {
    startNative(true, true);
    fs.mkdirs(new Path("/private"), new FsPermission((short) 0700));
    var stranger = UserGroupInformation.createRemoteUser("not-owner");
    try (var client = stranger.doAs((PrivilegedExceptionAction<DFSClient>) () ->
        new DFSClient(fs.getUri(), fs.getConf()))) {
      assertThrows(IOException.class, () -> client.create("/private/denied",
          new FsPermission((short) 0600), EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE),
          true, (short) 3, 4096, null, 4096, null));
    }
    assertFalse(fs.exists(new Path("/private/denied")));
  }

  @Test
  public void testWireRejectsUnknownFlagsAndFieldsBeforeDispatch() throws Exception {
    var server = mock(ClientProtocol.class);
    var translator = new ClientNamenodeProtocolServerSideTranslatorPB(server);
    var request = ClientNamenodeProtocolProtos.CreateDatacenterAsyncFileRequestProto.newBuilder()
        .setSrc("/keep").setHolder("client").setReplication(3).setBlockSize(4096)
        .setPermission(PBHelperClient.convert(new FsPermission((short) 0600)));
    for (int flags : new int[]{0, 2, 9, 0x40000001, -1}) {
      assertThrows(ServiceException.class, () -> translator.createDatacenterAsyncFile(null,
          request.clone().setCreateFlag(flags).build()));
    }
    var unknown = UnknownFieldSet.newBuilder().addField(100,
        UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
    assertThrows(ServiceException.class, () -> translator.createDatacenterAsyncFile(null,
        request.clone().setCreateFlag(3).setUnknownFields(unknown).build()));
    verifyNoInteractions(server);
  }
}
