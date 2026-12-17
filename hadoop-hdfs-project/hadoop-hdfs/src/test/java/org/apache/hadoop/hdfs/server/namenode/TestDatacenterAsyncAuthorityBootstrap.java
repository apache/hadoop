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

import java.io.DataOutputStream;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAuthorization;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementRecovery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementFinish;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbort;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbortIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.fs.XAttrSetFlag;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferTestCase;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncAuthorityTestPeer;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.http.HttpServer2;
import org.apache.hadoop.security.AuthenticationFilterInitializer;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.apache.hadoop.hdfs.server.common.HdfsServerConstants.XATTR_SATISFY_STORAGE_POLICY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real QJM/bootstrap/keys/guard/receipt; test facade only, no enabled client/wire API. */
@Timeout(120)
public class TestDatacenterAsyncAuthorityBootstrap {
  private Configuration secureConfig;
  private boolean adminMonitorForTest;
  private boolean externalSpsForTest;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private DatacenterAsyncAuthorityTestPeer peer;
  private String pool;
  private boolean writerFreezeForTest;
  private int frozenBlocksForTest = 1;
  private boolean writerTransitionForTest;
  private boolean prefixReadRoutingForTest;
  private boolean resumedWriterOverWire;
  private Boolean asyncEditLoggingForTest;

  private boolean automaticReclamationForTest;
  private boolean automaticBlockReleaseForTest;
  private boolean secondRemoteDataNodeForTest;
  private boolean threeDatacentersForTest;
  private int primaryCopiesForTest = 2;
  private boolean threeNameNodesForTest;

  private boolean boundedDeliveryForTest;

  private boolean incomingQuotaForTest;
  private boolean cleanupStagingForTest;
  private int preparedLimitForTest = 1024;

  private void start() throws Exception {
    start(true);
  }

  private void start(boolean seal) throws Exception {
    start(seal, 1);
  }

  private void start(boolean seal, int datanodes) throws Exception {
    start(seal, datanodes, false);
  }

  private void start(boolean seal, int datanodes, boolean asyncCreate) throws Exception {
    start(seal, datanodes, asyncCreate, 8192);
  }

  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks)
      throws Exception {
    start(seal, datanodes, asyncCreate, backlogBlocks, false);
  }

  private boolean automaticRetirementForTest;
  private boolean replicaUsageForTest;
  private boolean reclamationRpcForTest;

  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks,
      boolean hflushSync) throws Exception {
    start(seal, datanodes, asyncCreate, backlogBlocks, hflushSync, false);
  }

  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks,
      boolean hflushSync, boolean delivery) throws Exception {
    start(seal, datanodes, asyncCreate, backlogBlocks, hflushSync, delivery, false);
  }

  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks,
      boolean hflushSync, boolean delivery, boolean prefixes) throws Exception {
    start(seal, datanodes, asyncCreate, backlogBlocks, hflushSync, delivery, prefixes, 1);
  }

  @SuppressWarnings("checkstyle:parameternumber")
  private void start(boolean seal, int datanodes, boolean asyncCreate, long backlogBlocks,
      boolean hflushSync, boolean delivery, boolean prefixes, int localRacks) throws Exception {
    Configuration c = secureConfig == null ? new HdfsConfiguration() : secureConfig;
    c.setBoolean("dfs.datanode.datacenter.async.retirement.reclamation.enabled",
        reclamationRpcForTest);
    if (replicaUsageForTest) {
      c.setClass("fs.getspaceused.classname", org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
          .ReplicaCachingGetSpaceUsed.class, org.apache.hadoop.fs.CachingGetSpaceUsed.class);
      c.setLong("fs.du.interval", 60000);
      c.setLong("fs.getspaceused.jitterMillis", 0);
    }
    if (automaticReclamationForTest) {
      c.setLong("dfs.datanode.datacenter.async.retirement.read.bytes.per.second", 16777216);
      c.setLong("dfs.datanode.datacenter.async.retirement.max.read.bytes.per.rpc", 1048576);
    }
    c.setBoolean(DatacenterAsyncReclamationMonitor.DISPATCH_KEY, automaticReclamationForTest);
    c.setBoolean(DatacenterAsyncReclamationMonitor.ENABLED_KEY, automaticReclamationForTest);
    c.setBoolean(DatacenterAsyncReclamationMonitor.BLOCK_RELEASE_KEY, automaticBlockReleaseForTest);
    c.setInt(DatacenterAsyncReclamationMonitor.INTERVAL_KEY, 50);
    c.setInt(DatacenterAsyncReclamationMonitor.RETRY_KEY, 100);
    c.setInt(DatacenterAsyncReclamationMonitor.MAX_RETRY_KEY, 400);
    c.setInt(DatacenterAsyncReclamationMonitor.SCAN_KEY, 1);
    c.setBoolean(DatacenterAsyncRetirementMonitor.ENABLED_KEY, automaticRetirementForTest);
    c.setInt(DatacenterAsyncRetirementMonitor.INTERVAL_KEY, 50);
    c.setInt(DatacenterAsyncRetirementMonitor.SCAN_LIMIT_KEY, 2);
    if (asyncEditLoggingForTest != null) {
      c.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, asyncEditLoggingForTest);
    }
    c.setInt(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .LOCAL_RACK_MINIMUM_KEY, localRacks);
    c.setInt(DatacenterAsyncNamespace.PREPARED_ADMISSION_KEY, preparedLimitForTest);
    c.setBoolean("dfs.datanode.datacenter.async.delivery.receiver.cleanup.inactive.staging",
        cleanupStagingForTest);
    if (incomingQuotaForTest) {
      c.setInt("dfs.datanode.datacenter.async.delivery.receiver.max.concurrent.transfers", 1);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.max.staging.bytes", 20000);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.max.active.reserved.bytes",
          20000);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.bandwidth.bytes.per.second",
          262144);
    }
    c.setBoolean("dfs.namenode.datacenter.async.prefix.read.routing.enabled",
        prefixReadRoutingForTest);
    if (writerTransitionForTest) {
      c.setBoolean("dfs.datanode.datacenter.async.writer.transition.enabled", true);
    }
    if (writerFreezeForTest) {
      c.setBoolean("dfs.datanode.datacenter.async.writer.freeze.enabled", true);
      c.setInt("dfs.datanode.datacenter.async.writer.freeze.max.concurrent", 1);
      c.setInt("dfs.datanode.datacenter.async.writer.freeze.max.frozen.blocks",
          frozenBlocksForTest);
    }
    if (boundedDeliveryForTest) {
      c.setInt("dfs.datanode.datacenter.async.delivery.receiver.max.concurrent.transfers", 1);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.max.staging.bytes", 1048576);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.max.active.reserved.bytes",
          1048576);
      c.setLong("dfs.datanode.datacenter.async.delivery.receiver.bandwidth.bytes.per.second",
          262144);
      c.setInt("dfs.datanode.datacenter.async.delivery.max.concurrent.transfers", 1);
      c.setLong("dfs.datanode.datacenter.async.delivery.bandwidth.bytes.per.second", 262144);
      c.setLong("dfs.datanode.datacenter.async.delivery.max.payload.bytes.per.transfer", 8192);
      c.setInt(DatacenterAsyncDeliveryMonitor.SCAN_KEY, 1);
      c.setInt(DatacenterAsyncDeliveryMonitor.RETRY_KEY, 100);
      c.setInt(DatacenterAsyncDeliveryMonitor.MAX_RETRY_KEY, 400);
      c.setInt(DatacenterAsyncDeliveryMonitor.ENTRIES_KEY, 4);
      c.setLong(DatacenterAsyncDeliveryMonitor.BLOCK_KEY, 8192);
      c.setLong(DatacenterAsyncDeliveryMonitor.RATE_KEY, 16384);
    }
    c.setBoolean(DatacenterAsyncDeliveryMonitor.PREFIX_ENABLED_KEY, prefixes);
    c.setBoolean(DatacenterAsyncDeliveryMonitor.ENABLED_KEY, delivery);
    c.setInt(DatacenterAsyncDeliveryMonitor.INTERVAL_KEY, 50);
    c.setInt(DatacenterAsyncDeliveryMonitor.RPC_TIMEOUT_KEY, 10000);
    c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .HFLUSH_SYNC_KEY,
        hflushSync);
    c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .ENABLED_KEY,
        asyncCreate);
    c.setLong(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract
        .BACKLOG_BLOCKS_KEY,
        backlogBlocks);
    c.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, true);
    if (externalSpsForTest) {
      c.set(DFSConfigKeys.DFS_STORAGE_POLICY_SATISFIER_MODE_KEY, "EXTERNAL");
    }
    if (adminMonitorForTest) {
      c.setInt(DFSConfigKeys.DFS_NAMENODE_DECOMMISSION_INTERVAL_KEY, 1);
      c.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    }
    c.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    c.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
    c.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    c.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    c.setInt(DFSConfigKeys.DFS_QJOURNAL_WRITE_TXNS_TIMEOUT_KEY, 1500);
    c.setFloat(DFSConfigKeys.DFS_NAMENODE_SAFEMODE_THRESHOLD_PCT_KEY, 0);
    if (datanodes >= 3 && datanodes <= 5) {
      c.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
      c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
          org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter.class,
          org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy.class);
      c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .ENABLED_KEY, true);
      c.setBoolean(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .RECORD_FILE_PROFILE_KEY, true);
      c.setInt(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .LOCAL_MINIMUM_KEY, primaryCopiesForTest);
      c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
      c.set(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .REMOTE_SITES_KEY, threeDatacentersForTest ? "dc2,dc3" : "dc2");
      c.set(org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter
          .RACK_MAP_KEY,
          threeDatacentersForTest ? "/rack1=dc1,/rack2=dc1,/rack3=dc2,/rack4=dc3"
              : "/rack1=dc1,/rack2=dc1,/rack3=dc2");
    }
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(c);
    if (threeNameNodesForTest) {
      builder.setNumNameNodes(3);
    }
    builder.getDfsBuilder().numDataNodes(datanodes);
    if (datanodes == 2) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2"});
    } else if (datanodes == 3) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2", "/rack3"});
    } else if (datanodes == 4) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2", "/rack3",
          threeDatacentersForTest ? "/rack4" : secondRemoteDataNodeForTest ? "/rack3" : "/rack2"});
    } else if (datanodes == 5) {
      builder.getDfsBuilder().racks(new String[]{"/rack1", "/rack2", "/rack3", "/rack1", "/rack2"});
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
    peer = new DatacenterAsyncAuthorityTestPeer(cluster.getDataNodes().get(0), pool, true);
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

  private byte[] authority(int nn) throws IOException {
    return cluster.getNamesystem(nn).getDatacenterAsyncNamespace().confirmDatanodeAuthority(
        cluster.getDataNodes().get(0).getDatanodeUuid(), peer.challenge(), Time.now() + 30000);
  }

  @AfterEach
  public void close() throws Exception {
    try {
      if (peer != null) {
        peer.close();
      }
    } finally {
      try {
        if (fs != null) {
          fs.close();
        }
      } finally {
        if (qjm != null) {
          qjm.shutdown();
        }
      }
    }
  }

  private void activateNativePool() throws Exception {
    peer.close();
    peer = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(0), pool);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() > 0, 50, 10000);
  }

  private byte[] grant(Path path, ExtendedBlock block, boolean sync) throws IOException {
    ExtendedBlock empty = new ExtendedBlock(block);
    empty.setNumBytes(0);
    return cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager()
        .generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(
            fs.getClient().getFileInfo(path.toString()).getFileId(), empty, 4096, peer.epoch(),
            "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", new byte[32],
            Collections.singletonList(peer.target(block)), sync), Time.now() + 30000);
  }

  private void protectedRefusal(org.junit.jupiter.api.function.Executable operation) {
    IOException failure = assertThrows(IOException.class, operation);
    assertTrue(failure.getMessage().contains("Protected"), failure.getMessage());
  }

  private static final class SecureAsyncConfig extends SaslDataTransferTestCase {
    Configuration create() throws Exception {
      var conf = createSecureConfig("privacy");
      conf.set("hadoop.rpc.protection", "privacy");
      String spnego = getHdfsPrincipal().replace("hdfs/", "HTTP/");
      conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
          AuthenticationFilterInitializer.class.getName());
      conf.set("hadoop.http.authentication.type", "kerberos");
      conf.set("hadoop.http.authentication.kerberos.keytab", getHdfsKeytab());
      conf.set("hadoop.http.authentication.kerberos.principal", spnego);
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_KEYTAB_FILE_KEY, getHdfsKeytab());
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_PRINCIPAL_KEY, getHdfsPrincipal());
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_INTERNAL_SPNEGO_PRINCIPAL_KEY, spnego);
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTPS_ADDRESS_KEY, "localhost:0");
      return conf;
    }
  }

  @Test
  public void testSecureAsyncWriteDeliveryAndRemoteRead() throws Exception {
    try {
      SaslDataTransferTestCase.initKdc();
      secureConfig = new SecureAsyncConfig().create();
      UserGroupInformation.setConfiguration(secureConfig);
      UserGroupInformation.loginUserFromKeytab(SaslDataTransferTestCase.getHdfsPrincipal(),
          SaslDataTransferTestCase.getHdfsKeytab());
      assertTrue(UserGroupInformation.isSecurityEnabled());
      start(true, 3, true, 8192, false, true, true, 2);
      activateNativePool();
      assertSecureAsyncRoundTrip();
    } finally {
      try {
        close();
      } finally {
        peer = null;
        fs = null;
        qjm = null;
        UserGroupInformation.reset();
        SaslDataTransferTestCase.shutdownKdc();
      }
    }
  }

  private void assertSecureAsyncRoundTrip() throws Exception {
    var secondDn = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondDn, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> second.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 15000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/secure-async-round-trip");
      byte[] expected = new byte[1537];
      new java.util.Random(27).nextBytes(expected);
      long id;
      ExtendedBlock block;
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(expected, 0, 513);
        out.hflush();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        id = inode.getId();
        block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return state.deliveredPrefixLength(id, block, "dc2") == 513;
          } catch (IOException pending) {
            return false;
          }
        }, 50, 15000);
        out.write(expected, 513, expected.length - 513);
        out.hsync();
      }
      waitDeliveredCopy(state, remoteDn.getDatanodeUuid());
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      fs.setPermission(path, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
      var other = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
          SaslDataTransferTestCase.getUserPrincipal(), SaslDataTransferTestCase.getUserKeyTab());
      other.doAs((java.security.PrivilegedExceptionAction<Void>) () -> {
        try (var client = cluster.getFileSystem(0)) {
          assertThrows(org.apache.hadoop.security.AccessControlException.class,
              () -> client.open(path));
        }
        return null;
      });
      var firstDn = cluster.getDataNodes().get(0);
      stopAndNoticeDead(ns, secondDn);
      stopAndNoticeDead(ns, firstDn);
      assertArrayEquals(expected, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
    }
  }

  @Test
  public void testBornAsyncFileModeGatesBeforeOverwriteAndPersistsOriginalAddOp() throws Exception {
    for (boolean enabled : new boolean[]{false, true}) {
      try {
        start(false, 3, enabled, 8192, false, false, false, 2);
        Path existing = new Path("/keep-ordinary-file");
        byte[] original = {7, 11, 13, 17};
        try (var stream = fs.create(existing, true, 4096, (short) 3, 4096)) {
          stream.write(original);
        }
        var permissions = new org.apache.hadoop.fs.permission.PermissionStatus(
            org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
            null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
        FSNamesystem ns = cluster.getNamesystem(0);
        var flags = EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE,
            org.apache.hadoop.fs.CreateFlag.OVERWRITE);
        assertThrows(IOException.class, () -> ns.startDatacenterAsyncFile(existing.toString(),
            permissions, fs.getClient().getClientName(), "127.0.0.1", flags, true, (short) 3,
            4096, org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false));
        assertArrayEquals(original, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            existing));
        assertFalse(ns.getDatacenterAsyncNamespace().hasImageSection());
        if (!enabled) {
          continue;
        }
        activateSeal(ns);
        var unsupported = flags.clone();
        unsupported.add(org.apache.hadoop.fs.CreateFlag.LAZY_PERSIST);
        assertThrows(IOException.class, () -> ns.startDatacenterAsyncFile(existing.toString(),
            permissions, fs.getClient().getClientName(), "127.0.0.1", unsupported, true, (short) 3,
            4096, org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false));
        assertArrayEquals(original, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            existing));
        var status = ns.startDatacenterAsyncFile("/born-async", permissions,
            fs.getClient().getClientName(), "127.0.0.1", flags, true, (short) 3, 4096,
            org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
        var born = ns.getFSDirectory().getInode(status.getFileId()).asFile();
        assertEquals(0, born.getBlocks().length);
        var contract = born.getDatacenterAsyncContract();
        assertEquals(2, contract.getLocalMinimum());
        assertEquals(2, contract.getLocalRackMinimum());
        assertFalse(contract.isHflushLocalSync());
        assertThrows(IOException.class, born::getDatacenterFilePolicy);
        assertThrows(IOException.class, () -> fs.getClient().getNamenode().addBlock("/born-async",
            fs.getClient().getClientName(), null, null, status.getFileId(), null,
            EnumSet.noneOf(org.apache.hadoop.hdfs.AddBlockFlag.class)));
        assertEquals(0, born.getBlocks().length, "Legacy allocator must not mutate an async file");
        cluster.rollEditLogAndTail(0);
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        assertArrayEquals(contract.toBytes(), cluster.getNamesystem(1).getFSDirectory()
            .getInode(status.getFileId()).asFile().getDatacenterAsyncContract().toBytes());
        fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
        fs.saveNamespace();
        fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
        fs.close();
        fs = null;
        cluster.restartNameNode(0);
        cluster.transitionToActive(0);
        assertArrayEquals(contract.toBytes(), cluster.getNamesystem(0).getFSDirectory()
            .getInode(status.getFileId()).asFile().getDatacenterAsyncContract().toBytes());
      } finally {
        close();
        peer = null;
        fs = null;
        qjm = null;
        cluster = null;
      }
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  @Test
  public void testFreshNativeAsyncPipelineWaitsEveryLocalWriteAndFencesBlockedReceiver()
      throws Exception {
    start(true, 3, true, 2);
    java.net.URI physicalUri = fs.getUri();
    fs.close();
    fs = org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.configureFailoverFs(cluster,
        cluster.getConfiguration(0));
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      var peers = new java.util.HashMap<String, DatacenterAsyncAuthorityTestPeer>();
      peers.put(peer.registration().getDatanodeUuid(), peer);
      peers.put(other.registration().getDatanodeUuid(), other);
      byte[] completeBytes = new byte[1025];
      for (int i = 0; i < completeBytes.length; i++) {
        completeBytes[i] = (byte) (19 * i + 7);
      }
      byte[] bytes = java.util.Arrays.copyOf(completeBytes, 513);
      DatacenterAsyncBacklog.Reservation completedSource = null;
      ExtendedBlock completedVersion = null;
      var completedReceipts = new java.util.ArrayList<byte[]>();
      for (boolean fence : new boolean[]{false, true}) {
        Path path = new Path("/fresh-packet-qualification-" + fence);
        FSNamesystem ns = cluster.getNamesystem(0);
        var permissions = new org.apache.hadoop.fs.permission.PermissionStatus(
            org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
            null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
        var created = ns.startDatacenterAsyncFile(path.toString(), permissions,
            fs.getClient().getClientName(), "127.0.0.1", EnumSet.of(
                org.apache.hadoop.fs.CreateFlag.CREATE, org.apache.hadoop.fs.CreateFlag.OVERWRITE),
            true, (short) 3, 4096, org.apache.hadoop.crypto.CryptoProtocolVersion.supported(),
            null, null, false);
        long file = created.getFileId();
        var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
        assertThrows(IOException.class, () -> ns.allocateDatacenterAsyncBlock(path.toString(),
            file + 1, fs.getClient().getClientName(), checksum));
        assertThrows(IOException.class, () -> ns.allocateDatacenterAsyncBlock(path.toString(),
            file, "wrong-holder", checksum));
        if (!fence) {
          fs.mkdirs(new Path("/quota-primary"));
          fs.setQuota(new Path("/quota-primary"), org.apache.hadoop.hdfs.protocol.HdfsConstants
              .QUOTA_DONT_SET, 2L * 4096);
          var limited = ns.startDatacenterAsyncFile("/quota-primary/reject", permissions,
              fs.getClient().getClientName(), "127.0.0.1", EnumSet.of(
                  org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
              org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
          assertThrows(org.apache.hadoop.hdfs.protocol.DSQuotaExceededException.class,
              () -> ns.allocateDatacenterAsyncBlock("/quota-primary/reject", limited.getFileId(),
                  fs.getClient().getClientName(), checksum));
          assertEquals(0, ns.getFSDirectory().getInode(limited.getFileId()).asFile()
              .getBlocks().length);
          assertTrue(ns.getDatacenterAsyncNamespace().allocations().isEmpty(),
              "Failed full-RF quota admission must not create an async obligation");
        }
        var allocated = ns.allocateDatacenterAsyncBlock(path.toString(), file,
            fs.getClient().getClientName(), checksum);
        var located = allocated.located();
        var reservation = allocated.reserved();
        var intent = reservation.getPipelineIntent();
        var members = intent.getMembers();
        var capacity = intent.getCapacity();
        var contract = reservation.getContract();
        long epoch = reservation.getAuthorityEpoch();
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        var namespaceState = ns.getDatacenterAsyncNamespace();
        var localTargets = java.util.Arrays.copyOf(located.getLocations(),
            located.getLocations().length, org.apache.hadoop.hdfs.protocol.DatanodeInfo[].class);
        assertEquals(2, localTargets.length);
        assertTrue(java.util.Arrays.stream(localTargets).noneMatch(node ->
            node.getNetworkLocation().equals("/rack3")));
        assertEquals(3, ns.getFSDirectory().getInode(file).asFile().getFileReplication());
        assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
        long beforeRetry = ns.getEditLog().getLastWrittenTxId();
        var retried = ns.allocateDatacenterAsyncBlock(path.toString(), file,
            fs.getClient().getClientName(), checksum);
        assertArrayEquals(intent.toBytes(),
            retried.reserved().getPipelineIntent().toBytes());
        assertEquals(beforeRetry, ns.getEditLog().getLastWrittenTxId());
        retried.located().getBlock().setNumBytes(7);
        retried.located().getBlock().setGenerationStamp(Long.MAX_VALUE);
        assertEquals(0, ns.getBlockManager().getStoredBlock(located.getBlock().getLocalBlock())
            .getNumBytes(), "Reply block must not alias the namespace BlockInfo");
        assertEquals(intent.getCapacity().getGenerationStamp(), ns.getBlockManager()
            .getStoredBlock(located.getBlock().getLocalBlock()).getGenerationStamp());
        if (fence) {
          var denied = ns.startDatacenterAsyncFile("/backpressure-refused", permissions,
              fs.getClient().getClientName(), "127.0.0.1", EnumSet.of(
                  org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
              org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
          assertThrows(IOException.class, () -> ns.allocateDatacenterAsyncBlock(
              "/backpressure-refused", denied.getFileId(), fs.getClient().getClientName(),
              checksum));
          assertEquals(0, ns.getFSDirectory().getInode(denied.getFileId()).asFile()
              .getBlocks().length);
          assertEquals(2, ns.getDatacenterAsyncNamespace().allocations().size());
        }
        long beforeLegacy = ns.getEditLog().getLastWrittenTxId();
        assertThrows(IOException.class, () -> fs.getClient().getNamenode().updateBlockForPipeline(
            located.getBlock(), fs.getClient().getClientName()));
        ns.readLock(RwLockMode.GLOBAL);
        try {
          assertThrows(IOException.class, () -> ns.getBlockManager().setBlockToken(located,
              org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier.AccessMode.WRITE));
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "qualificationLegacyTokenRefusal");
        }
        assertEquals(beforeLegacy, ns.getEditLog().getLastWrittenTxId());
        byte[] grant = allocated.grant();
        var token = located.getBlockToken();
        var request = DatacenterAsyncAuthorityTestPeer.packetRequest(intent, token, grant,
            fs.getClient().getClientName(), localTargets);
        var first = peers.get(localTargets[0].getDatanodeUuid());
        var tail = peers.get(localTargets[1].getDatanodeUuid());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var threads = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var fault = DatacenterAsyncAuthorityTestPeer.packetWriteHook((uuid, offset,
            length) -> {
          if (uuid.equals(request.getReceiverUuid())) {
            entered.countDown();
            boolean done = false;
            while (!done) {
              try {
                done = release.await(10, java.util.concurrent.TimeUnit.SECONDS);
                if (!done) {
                  throw new IOException("Packet write test gate timed out");
                }
              } catch (InterruptedException ignored) {
                // Model real IO not exiting just because a join/cancel was requested.
              }
            }
          }
        }); java.net.Socket socket = new java.net.Socket()) {
          org.apache.hadoop.net.NetUtils.connect(socket, org.apache.hadoop.net.NetUtils
              .createSocketAddr(localTargets[0].getXferAddr()), 5000);
          socket.setSoTimeout(10000);
          var output = new java.io.DataOutputStream(socket.getOutputStream());
          var input = new java.io.DataInputStream(socket.getInputStream());
          new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(output)
              .writeDatacenterAsyncBlock(request);
          var connection = DataTransferProtos.BlockOpResponseProto
              .parseFrom(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.vintPrefixed(input));
          assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
              connection.getStatus());
          byte[] crc = new byte[8];
          intent.getChecksum().calculateChunkedSums(bytes, 0, bytes.length, crc, 0);
          new org.apache.hadoop.hdfs.protocol.datatransfer.PacketHeader(4 + crc.length
              + bytes.length,
              0, 0, false, bytes.length, false).write(output);
          output.write(crc);
          output.write(bytes);
          output.flush();
          assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
            try {
              return java.nio.file.Files.size(tail.localBlockFile(capacity)) == bytes.length;
            } catch (IOException missing) {
              return false;
            }
          }, 10, 5000);
          var ack = threads.submit(() -> {
            var answer = new org.apache.hadoop.hdfs.protocol.datatransfer.PipelineAck();
            answer.readFields(input);
            return answer;
          });
          assertThrows(java.util.concurrent.TimeoutException.class,
              () -> ack.get(200, java.util.concurrent.TimeUnit.MILLISECONDS),
              "Tail wrote bytes,but first local copy must finish before success ACK");
          assertEquals(0, java.nio.file.Files.size(first.localBlockFile(capacity)));
          if (fence) {
            cluster.rollEditLogAndTail(0);
            cluster.transitionToStandby(0);
            cluster.transitionToActive(1);
            cluster.waitActive(1);
            cluster.triggerHeartbeats();
            org.apache.hadoop.test.GenericTestUtils.waitFor(
                () -> first.managedFailures() > 0 || rejectedPacketLease(first), 20, 5000);
            assertEquals(epoch, first.epoch(), "No durable higher floor before real receiver exit");
            assertThrows(IOException.class, first::requireMutation);
            release.countDown();
            assertThrows(java.util.concurrent.ExecutionException.class,
                () -> ack.get(5, java.util.concurrent.TimeUnit.SECONDS));
            org.apache.hadoop.test.GenericTestUtils.waitFor(
                () -> first.managedEpoch() > epoch, 20, 10000);
            assertEquals(0, java.nio.file.Files.size(first.localBlockFile(capacity)),
                "Cancelled packet must not write after its uncooperative IO hook returns");
            var recovered = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
            var sealedSource = completedSource;
            assertThrows(IOException.class, () -> recovered.issueInitialWriterGrant(sealedSource,
                false, Time.now() + 30000), "Old writer intent cannot reopen after epoch change");
            try (var physical = new org.apache.hadoop.hdfs.DFSClient(physicalUri,
                cluster.getConfiguration(0))) {
              var standby = assertThrows(org.apache.hadoop.ipc.RemoteException.class,
                  () -> physical.getNamenode().getDatacenterAsyncCheckpointAuthority(
                      "/fresh-packet-qualification-false", sealedSource.getFileId(),
                      fs.getClient().getClientName(), sealedSource.getAllocatedBlock(), true));
              assertEquals(org.apache.hadoop.ipc.StandbyException.class.getName(),
                  standby.getClassName());
            }
            var renewed = org.apache.hadoop.hdfs.security.token.block
                .DatacenterAsyncCheckpointAuthority.fromBytes(fs.getClient().getNamenode()
                    .getDatacenterAsyncCheckpointAuthority("/fresh-packet-qualification-false",
                        sealedSource.getFileId(), fs.getClient().getClientName(),
                        completedVersion, true));
            byte[] inspection = renewed.getGrant();
            assertArrayEquals(sealedSource.getPipelineIntent().toBytes(),
                renewed.getIntent().toBytes());
            var newKeys = cluster.getNamesystem(1).getBlockManager().getBlockTokenSecretManager();
            var readonly = newKeys.verifyDatacenterAsyncProof(inspection,
                DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT);
            readonly.requirePipelineIntent(sealedSource.getPipelineIntent());
            assertThrows(IOException.class, () -> readonly.requirePacketWriter(
                sealedSource.getPipelineIntent(),
                sealedSource.getPipelineIntent().getMembers().get(0)
                    .getDatanodeUuid(), sealedSource.getPipelineIntent().getMembers().get(0)
                    .getStorageId(),
                    sealedSource.getPipelineIntent().getMembers().get(0).getBootId()));
            assertThrows(IOException.class, () -> recovered.commitPrefix(sealedSource,
                java.util.UUID.randomUUID().toString(), completeBytes.length, true,
                completedReceipts),
                "Previous epoch physical receipts cannot confirm a new authority boundary");
            var currentReceipts = new java.util.ArrayList<byte[]>();
            for (var member : sealedSource.getPipelineIntent().getMembers()) {
              var source = peers.get(member.getDatanodeUuid());
              org.apache.hadoop.test.GenericTestUtils.waitFor(() -> source.managedEpoch() > epoch,
                  20, 10000);
              byte[] encodedReceipt = source.receipt(inspection, completedVersion);
              currentReceipts.add(encodedReceipt);
              var observation = newKeys.verifyDatacenterAsyncProof(encodedReceipt,
                  DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT);
              observation.requirePipelineIntent(sealedSource.getPipelineIntent());
              observation.requireObservationNonce(recovered.installedDatanodeObservation(
                  member.getDatanodeUuid(), source.managedEpoch()));
              assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(completeBytes),
                  observation.getClaims().getContentDigest());
            }
            var afterFailover = recovered.commitPrefix(sealedSource,
                java.util.UUID.randomUUID().toString(), completeBytes.length, true,
                currentReceipts);
            assertEquals(first.managedEpoch(), afterFailover.toProto().getAuthorityEpoch());
            assertEquals(1025, afterFailover.toProto().getDurableLength());
          } else {
            release.countDown();
            var response = ack.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(response.isSuccess());
            assertEquals(2, response.getNumOfReplies());
            assertEquals(0, response.getSeqno());
            var prefix = new ExtendedBlock(capacity);
            prefix.setNumBytes(bytes.length);
            String firstBoundary = java.util.UUID.randomUUID().toString();
            String holder = fs.getClient().getClientName();
            fs.setPermission(path, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
            var stranger = org.apache.hadoop.security.UserGroupInformation
                .createRemoteUser("not-the-async-file-owner");
            assertThrows(IOException.class, () -> ns.getDatacenterAsyncCheckpointGrant(
                path.toString(), file, "wrong-lease-holder", prefix, false, Time.now() + 30000));
            assertThrows(IOException.class, () -> ns.getDatacenterAsyncCheckpointGrant(
                path.toString(), file + 1, holder, prefix, false, Time.now() + 30000));
            assertThrows(org.apache.hadoop.security.AccessControlException.class,
                () -> stranger.doAs((java.security.PrivilegedExceptionAction<byte[]>) () ->
                    ns.getDatacenterAsyncCheckpointGrant(path.toString(), file, holder, prefix,
                        false, Time.now() + 30000)));
            assertThrows(IOException.class, () -> fs.getClient().getNamenode()
                .getDatacenterAsyncCheckpointAuthority(path.toString(), file, "wrong-holder",
                    prefix, false));
            try (var otherClient = stranger.doAs(
                (java.security.PrivilegedExceptionAction<org.apache.hadoop.hdfs.DFSClient>) () ->
                    new org.apache.hadoop.hdfs.DFSClient(fs.getUri(), fs.getConf()))) {
              assertThrows(IOException.class, () -> otherClient.getNamenode()
                  .getDatacenterAsyncCheckpointAuthority(path.toString(), file, holder,
                      prefix, false));
            }
            var authority = org.apache.hadoop.hdfs.security.token.block
                .DatacenterAsyncCheckpointAuthority.fromBytes(fs.getClient().getNamenode()
                    .getDatacenterAsyncCheckpointAuthority(path.toString(), file, holder,
                        prefix, false));
            assertArrayEquals(intent.toBytes(), authority.getIntent().toBytes());
            var visibleGrant = authority.getGrant();
            var checkpointTransport = authority.getTransport();
            var visibleReceipts = new java.util.ArrayList<byte[]>();
            var firstMember = intent.getMembers().get(0);
            var firstNode = java.util.Arrays.stream(localTargets).filter(candidate -> candidate
                .getDatanodeUuid().equals(firstMember.getDatanodeUuid())).findFirst().get();
            var firstOwner = peers.get(firstMember.getDatanodeUuid());
            long beforeRejectedCheckpoint = firstOwner.localState(capacity).getRevision();
            byte[] wrongPassword = checkpointTransport.getPassword().clone();
            wrongPassword[0] ^= 1;
            var invalidTransport = new org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs
                .security.token.block.BlockTokenIdentifier>(checkpointTransport.getIdentifier(),
                wrongPassword, checkpointTransport.getKind(), checkpointTransport.getService());
            assertThrows(IOException.class, () -> checkpointOverWire(firstNode, prefix,
                invalidTransport, visibleGrant, firstMember.getStorageId(), false, firstBoundary));
            byte[] invalidGrant = visibleGrant.clone();
            invalidGrant[invalidGrant.length - 1] ^= 1;
            assertThrows(IOException.class, () -> checkpointOverWire(firstNode, prefix,
                checkpointTransport,
                invalidGrant, firstMember.getStorageId(), false, firstBoundary));
            assertEquals(beforeRejectedCheckpoint, firstOwner.localState(capacity).getRevision());
            assertEquals(0, firstOwner.localState(capacity).getVisiblePrefix());
            for (var member : intent.getMembers()) {
              var owner = peers.get(member.getDatanodeUuid());
              var node = java.util.Arrays.stream(localTargets).filter(candidate ->
                  candidate.getDatanodeUuid().equals(member.getDatanodeUuid())).findFirst().get();
              visibleReceipts.add(checkpointOverWire(node, prefix, checkpointTransport,
                  visibleGrant,
                  member.getStorageId(), false, firstBoundary));
              var local = owner.localState(capacity);
              assertFalse(local.isFinalized());
              assertEquals(513, local.getVisiblePrefix());
              assertEquals(0, local.getDurablePrefix(), "hflush checkpoint must not imply fsync");
            }
            long beforeUnauthorized = ns.getEditLog().getLastWrittenTxId();
            assertThrows(org.apache.hadoop.security.AccessControlException.class,
                () -> stranger.doAs((java.security.PrivilegedExceptionAction<Void>) () -> {
                  ns.commitDatacenterAsyncPrefix(path.toString(), file, holder, prefix,
                      firstBoundary, false, visibleReceipts);
                  return null;
                }));
            assertThrows(IOException.class, () -> ns.commitDatacenterAsyncPrefix(path.toString(),
                file, "wrong-lease-holder", prefix, firstBoundary, false, visibleReceipts));
            assertEquals(beforeUnauthorized, ns.getEditLog().getLastWrittenTxId());
            var admissionChecks = new java.util.concurrent.atomic.AtomicInteger();
            assertThrows(org.apache.hadoop.hdfs.server.namenode.LeaseExpiredException.class,
                () -> namespaceState.commitPrefix(reservation, firstBoundary, bytes.length, false,
                    visibleReceipts, () -> {
                      if (admissionChecks.incrementAndGet() == 2) {
                        assertTrue(ns.hasWriteLock(RwLockMode.GLOBAL));
                        throw new LeaseExpiredException(
                            "Qualification:lease revoked after prepare");
                      }
                      assertTrue(ns.hasReadLock(RwLockMode.GLOBAL));
                      assertFalse(ns.hasWriteLock(RwLockMode.GLOBAL));
                    }));
            assertEquals(2, admissionChecks.get());
            assertEquals(beforeUnauthorized, ns.getEditLog().getLastWrittenTxId());
            assertEquals(null, namespaceState.prefixState(file, prefix));
            fs.getClient().getNamenode().commitDatacenterAsyncPrefix(path.toString(), file, holder,
                prefix, firstBoundary, false, visibleReceipts);
            var visibleBoundary = namespaceState.prefixState(file, prefix);
            assertEquals(0, visibleBoundary.toProto().getDurableLength());
            // The next native packet resends the existing one-byte partial CRC chunk.
            byte[] suffix = java.util.Arrays.copyOfRange(completeBytes, 512, completeBytes.length);
            byte[] suffixCrc = new byte[8];
            intent.getChecksum().calculateChunkedSums(suffix, 0, suffix.length, suffixCrc, 0);
            new org.apache.hadoop.hdfs.protocol.datatransfer.PacketHeader(
                4 + suffixCrc.length + suffix.length, 512, 1, false, suffix.length, false)
                .write(output);
            output.write(suffixCrc);
            output.write(suffix);
            output.flush();
            var appended = new org.apache.hadoop.hdfs.protocol.datatransfer.PipelineAck();
            appended.readFields(input);
            assertTrue(appended.isSuccess());
            prefix.setNumBytes(completeBytes.length);
            String durableBoundary = java.util.UUID.randomUUID().toString();
            var syncAuthority = org.apache.hadoop.hdfs.security.token.block
                .DatacenterAsyncCheckpointAuthority.fromBytes(fs.getClient().getNamenode()
                    .getDatacenterAsyncCheckpointAuthority(path.toString(), file, holder,
                        prefix, true));
            var syncGrant = syncAuthority.getGrant();
            var durableReceipts = new java.util.ArrayList<byte[]>();
            for (var member : intent.getMembers()) {
              var owner = peers.get(member.getDatanodeUuid());
              var node = java.util.Arrays.stream(localTargets).filter(candidate ->
                  candidate.getDatanodeUuid().equals(member.getDatanodeUuid())).findFirst().get();
              durableReceipts.add(checkpointOverWire(node, prefix, syncAuthority.getTransport(),
                  syncGrant,
                  member.getStorageId(), true, durableBoundary));
              assertFalse(owner.localState(capacity).isFinalized());
              assertEquals(1025, owner.localState(capacity).getDurablePrefix());
            }
            fs.getClient().getNamenode().commitDatacenterAsyncPrefix(path.toString(), file, holder,
                prefix, durableBoundary, true, durableReceipts);
            assertEquals(1025, namespaceState.prefixState(file,
                prefix).toProto().getDurableLength());
            new org.apache.hadoop.hdfs.protocol.datatransfer.PacketHeader(4, completeBytes.length,
                2,
                true, 0, true).write(output);
            output.flush();
            var complete = new org.apache.hadoop.hdfs.protocol.datatransfer.PipelineAck();
            complete.readFields(input);
            assertTrue(complete.isSuccess());
            assertEquals(2, complete.getNumOfReplies());
            completedSource = reservation;
            completedVersion = new ExtendedBlock(capacity);
            completedVersion.setNumBytes(completeBytes.length);
            for (var member : intent.getMembers()) {
              var owner = peers.get(member.getDatanodeUuid());
              assertArrayEquals(completeBytes,
                  java.nio.file.Files.readAllBytes(owner.localBlockFile(capacity)));
              var state = owner.localState(capacity);
              assertTrue(state.isFinalized());
              assertEquals(1025, state.getVisiblePrefix());
              assertEquals(1025, state.getDurablePrefix());
              assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(completeBytes),
                  state.getVisibleHash());
              completedReceipts.add(owner.receipt(grant, completedVersion));
            }
            long beforeBarrier = ns.getEditLog().getLastWrittenTxId();
            var duplicate = java.util.Arrays.asList(completedReceipts.get(0),
                completedReceipts.get(0));
            assertThrows(IOException.class, () -> namespaceState.commitPrefix(reservation,
                java.util.UUID.randomUUID().toString(), completeBytes.length, true, duplicate));
            byte[] corrupt = completedReceipts.get(0).clone();
            corrupt[corrupt.length - 1] ^= 1;
            assertThrows(IOException.class, () -> namespaceState.commitPrefix(reservation,
                java.util.UUID.randomUUID().toString(), completeBytes.length, true,
                java.util.Arrays.asList(corrupt, completedReceipts.get(1))));
            assertThrows(IOException.class, () -> namespaceState.commitPrefix(reservation,
                java.util.UUID.randomUUID().toString(), completeBytes.length - 1, true,
                completedReceipts));
            assertEquals(beforeBarrier, ns.getEditLog().getLastWrittenTxId());
            String boundary = java.util.UUID.randomUUID().toString();
            var committed = namespaceState.commitPrefix(reservation, boundary, completeBytes.length,
                true, completedReceipts);
            assertEquals(1025, committed.toProto().getVisibleLength());
            assertEquals(1025, committed.toProto().getDurableLength());
            long committedTx = ns.getEditLog().getLastWrittenTxId();
            assertTrue(committedTx > beforeBarrier);
            assertTrue(ns.getEditLog().getSyncTxId() >= committedTx);
            assertArrayEquals(committed.toBytes(), namespaceState.commitPrefix(reservation,
                boundary, completeBytes.length, true, completedReceipts).toBytes());
            assertEquals(committedTx, ns.getEditLog().getLastWrittenTxId());
            assertThrows(IOException.class, () -> namespaceState.commitPrefix(reservation,
                boundary, completeBytes.length - 1, true, completedReceipts));
          }
        } finally {
          release.countDown();
          threads.shutdownNow();
          assertTrue(threads.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
      }
    }
  }

  @Test
  public void testPhysicalFinalizedSealKeepsDurablePrefixAndSurvivesRestart() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      String path = "/native-partial-seal";
      FSNamesystem ns = cluster.getNamesystem(0);
      String holder = fs.getClient().getClientName();
      var rpc = fs.getClient().getNamenode();
      var permissions = new org.apache.hadoop.fs.permission.PermissionStatus(
          org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
          null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
      var created = ns.startDatacenterAsyncFile(path, permissions, holder, "127.0.0.1",
          EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
          org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
      long file = created.getFileId();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      var allocation = ns.allocateDatacenterAsyncBlock(path, file, holder, checksum);
      var intent = allocation.reserved().getPipelineIntent();
      var targets = java.util.Arrays.copyOf(allocation.located().getLocations(), 2,
          org.apache.hadoop.hdfs.protocol.DatanodeInfo[].class);
      var request = DatacenterAsyncAuthorityTestPeer.packetRequest(intent,
          allocation.located().getBlockToken(), allocation.grant(), holder, targets);
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (23 * i + 11);
      }
      var version = intent.getCapacity();
      version.setNumBytes(513);
      var prefixReceipts = new java.util.ArrayList<byte[]>();
      try (var socket = new java.net.Socket()) {
        org.apache.hadoop.net.NetUtils.connect(socket, org.apache.hadoop.net.NetUtils
            .createSocketAddr(targets[0].getXferAddr()), 5000);
        socket.setSoTimeout(10000);
        var out = new java.io.DataOutputStream(socket.getOutputStream());
        var in = new java.io.DataInputStream(socket.getInputStream());
        new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(out)
            .writeDatacenterAsyncBlock(request);
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
            org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto.parseFrom(
                org.apache.hadoop.hdfs.protocolPB.PBHelperClient.vintPrefixed(in)).getStatus());
        sendNativeQualificationPacket(out, in, checksum, 0, 0,
            java.util.Arrays.copyOf(data, 513), false);
        var authority = org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncCheckpointAuthority.fromBytes(fs.getClient().getNamenode()
                .getDatacenterAsyncCheckpointAuthority(path, file, holder, version, true));
        String checkpoint = java.util.UUID.randomUUID().toString();
        for (int i = 0; i < 2; i++) {
          prefixReceipts.add(checkpointOverWire(targets[i], version, authority.getTransport(),
              authority.getGrant(), intent.getMembers().get(i).getStorageId(), true, checkpoint));
        }
        fs.getClient().getNamenode().commitDatacenterAsyncPrefix(path, file, holder, version,
            checkpoint, true, prefixReceipts);
        sendNativeQualificationPacket(out, in, checksum, 512, 1,
            java.util.Arrays.copyOfRange(data, 512, data.length), false);
        sendNativeQualificationPacket(out, in, checksum, data.length, 2, new byte[0], true);
      }
      version.setNumBytes(data.length);
      for (var source : new DatacenterAsyncAuthorityTestPeer[]{peer, other}) {
        assertArrayEquals(data, java.nio.file.Files.readAllBytes(source.localBlockFile(version)));
        assertTrue(source.localState(version).isFinalized());
        assertEquals(513, source.localState(version).getDurablePrefix());
      }
      var authority = org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncCheckpointAuthority.fromBytes(fs.getClient().getNamenode()
              .getDatacenterAsyncCheckpointAuthority(path, file, holder, version, false));
      String boundary = java.util.UUID.randomUUID().toString();
      var receipts = new java.util.ArrayList<byte[]>();
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      for (int i = 0; i < 2; i++) {
        byte[] encoded = checkpointOverWire(targets[i], version, authority.getTransport(),
            authority.getGrant(), intent.getMembers().get(i).getStorageId(), false, boundary);
        var proof = keys.verifyDatacenterAsyncProof(encoded,
            DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT);
        assertFalse(proof.getClaims().getSync(), "close receipt must not imply whole-block fsync");
        receipts.add(encoded);
      }
      long before = ns.getEditLog().getLastWrittenTxId();
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncSeal(path, file, holder,
          version, boundary, false, prefixReceipts));
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncSeal(path, file, holder,
          version, boundary, false, java.util.Arrays.asList(receipts.get(0), receipts.get(0))));
      byte[] corrupt = receipts.get(0).clone();
      corrupt[corrupt.length - 1] ^= 1;
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncSeal(path, file, holder,
          version, boundary, false, java.util.Arrays.asList(corrupt, receipts.get(1))));
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncSeal(path, file,
          "wrong-holder", version, boundary, false, receipts));
      assertEquals(before, ns.getEditLog().getLastWrittenTxId());
      assertThrows(IOException.class, () -> rpc.completeDatacenterAsyncFile(path, file, holder,
          version));
      rpc.commitDatacenterAsyncSeal(path, file, holder, version, boundary, false, receipts);
      var sealed = ns.getDatacenterAsyncNamespace().records().get(0);
      assertEquals(data.length, sealed.getIdentity().getBlock().getNumBytes());
      assertEquals(513, sealed.getDurablePrefix());
      assertFalse(sealed.isLocalBarrierSynced());
      assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256").digest(
          java.util.Arrays.copyOf(data, 513)), sealed.getDurableDigest());
      assertTrue(ns.getBlockManager().getStoredBlock(version.getLocalBlock()).isComplete());
      long committed = ns.getEditLog().getLastWrittenTxId();
      assertTrue(committed > before);
      assertTrue(ns.getEditLog().getSyncTxId() >= committed);
      rpc.commitDatacenterAsyncSeal(path, file, holder, version, boundary, false, receipts);
      assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncSeal(path, file, holder,
          version, boundary, true, receipts));
      assertThrows(IOException.class, () -> rpc.completeDatacenterAsyncFile(path, file,
          "wrong-holder", version));
      var wrongLength = new ExtendedBlock(version);
      wrongLength.setNumBytes(data.length - 1);
      assertThrows(IOException.class, () -> rpc.completeDatacenterAsyncFile(path, file, holder,
          wrongLength));
      assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
      assertTrue(rpc.completeDatacenterAsyncFile(path, file, holder, version));
      long closeTx = ns.getEditLog().getLastWrittenTxId();
      assertTrue(closeTx > committed);
      assertTrue(ns.getEditLog().getSyncTxId() >= closeTx);
      assertFalse(ns.getFSDirectory().getInode(file).asFile().isUnderConstruction());
      org.junit.jupiter.api.Assertions.assertNull(ns.getLeaseManager()
          .getLease(ns.getFSDirectory().getInode(file).asFile()));
      assertTrue(rpc.completeDatacenterAsyncFile(path, file, holder, version));
      assertEquals(closeTx, ns.getEditLog().getLastWrittenTxId());
      assertAsyncCloseUnauthorized(path, file, holder, version);
      assertNativeClosedFileReadable(path, data);
      assertEquals(data.length * 3L, fs.getContentSummary(new org.apache.hadoop.fs.Path(path))
          .getSpaceConsumed());
      cluster.rollEditLogAndTail(0);
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      assertEquals(513, cluster.getNamesystem(1).getDatacenterAsyncNamespace().records().get(0)
          .getDurablePrefix());
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace().records().get(0);
      assertEquals(513, loaded.getDurablePrefix());
      assertArrayEquals(allocation.reserved().toBytes(), loaded.getReservation().toBytes());
      assertFalse(loaded.isLocalBarrierSynced());
      assertFalse(cluster.getNamesystem(0).getFSDirectory().getInode(file).asFile()
          .isUnderConstruction());
    }
  }

  @Test
  public void testOrdinaryOutputStreamUsesNativeAsyncBarriers() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      String path = "/ordinary-async-output";
      String holder = fs.getClient().getClientName();
      var permission = new org.apache.hadoop.fs.permission.PermissionStatus(
          org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
          null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
      var stat = ns.startDatacenterAsyncFile(path, permission, holder, "127.0.0.1",
          EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
          org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      var allocation = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation
          .fromBytes(fs.getClient().getNamenode().allocateDatacenterAsyncBlock(path,
              stat.getFileId(), holder, null, checksum));
      byte[] intent = allocation.getIntent().toBytes();
      assertThrows(IOException.class, () -> fs.getClient().continueDatacenterAsyncFile(path, stat,
          checksum, allocation.getLocatedBlock(), intent, allocation.getGrant()));
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (17 * i + 5);
      }
      try (var out = fs.getClient().continueDatacenterAsyncFile(path, stat, checksum,
          allocation.getLocatedBlock(), intent, allocation.getGrant())) {
        out.write(data, 0, 513);
        out.hflush();
        var prefix = ns.getDatacenterAsyncNamespace().prefixState(stat.getFileId(),
            allocation.getLocatedBlock().getBlock());
        assertEquals(513, prefix.toProto().getVisibleLength());
        assertEquals(0, prefix.toProto().getDurableLength());
        assertTrue(ns.getFSDirectory().getInode(stat.getFileId()).asFile().isUnderConstruction());
        assertEquals(1, ns.getFSDirectory().getInode(stat.getFileId()).asFile().getBlocks().length);
        out.hsync();
        assertEquals(513, ns.getDatacenterAsyncNamespace().prefixState(stat.getFileId(),
            allocation.getLocatedBlock().getBlock()).toProto().getDurableLength());
        out.write(data, 513, data.length - 513);
      }
      var record = ns.getDatacenterAsyncNamespace().records().get(0);
      assertEquals(1025, record.getIdentity().getBlock().getNumBytes());
      assertEquals(513, record.getDurablePrefix());
      assertFalse(ns.getFSDirectory().getInode(stat.getFileId()).asFile().isUnderConstruction());
      org.junit.jupiter.api.Assertions.assertNull(ns.getLeaseManager()
          .getLease(ns.getFSDirectory().getInode(stat.getFileId()).asFile()));
      assertNativeClosedFileReadable(path, data);
      assertAsyncStreamFailureCannotUseLegacyRecovery(ns, permission, checksum);
    }
  }

  @Test
  public void testAsyncAllocationRpcRequiresExactSealedPredecessor() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      String path = "/async-exact-next-block";
      String holder = fs.getClient().getClientName();
      var permissions = new org.apache.hadoop.fs.permission.PermissionStatus(
          org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
          null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
      var stat = ns.startDatacenterAsyncFile(path, permissions, holder, "127.0.0.1",
          EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
          org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      var rpc = fs.getClient().getNamenode();
      var allocation = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation
          .fromBytes(rpc.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, null,
              checksum));
      long tx = ns.getEditLog().getLastWrittenTxId();
      var retry = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation.fromBytes(
          rpc.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, null, checksum));
      assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
      assertArrayEquals(allocation.getIntent().toBytes(), retry.getIntent().toBytes());
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var out = fs.getClient().continueDatacenterAsyncFile(path, stat, checksum,
          allocation.getLocatedBlock(), allocation.getIntent().toBytes(), allocation.getGrant());
      try {
        out.write(new byte[4096]);
        out.hflush();
        var previous = allocation.getLocatedBlock().getBlock();
        previous.setNumBytes(4096);
        assertTrue(ns.getBlockManager().getStoredBlock(previous.getLocalBlock()).isComplete());
        long before = ns.getEditLog().getLastWrittenTxId();
        assertThrows(IOException.class, () -> rpc.allocateDatacenterAsyncBlock(path,
            stat.getFileId(), holder, null, checksum));
        var wrongLength = new ExtendedBlock(previous);
        wrongLength.setNumBytes(4095);
        assertThrows(IOException.class, () -> rpc.allocateDatacenterAsyncBlock(path,
            stat.getFileId(), holder, wrongLength, checksum));
        assertThrows(IOException.class, () -> rpc.allocateDatacenterAsyncBlock(path,
            stat.getFileId(), "wrong-holder", previous, checksum));
        assertEquals(before, ns.getEditLog().getLastWrittenTxId());
        var next = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation.fromBytes(
            rpc.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, previous, checksum));
        assertEquals(4096, next.getLocatedBlock().getStartOffset());
        assertEquals(0, next.getLocatedBlock().getBlock().getNumBytes());
        assertFalse(previous.equals(next.getLocatedBlock().getBlock()));
        assertEquals(2, ns.getFSDirectory().getInode(stat.getFileId()).asFile().getBlocks().length);
        long allocated = ns.getEditLog().getLastWrittenTxId();
        assertTrue(ns.getEditLog().getSyncTxId() >= allocated);
        var nextRetry = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation
            .fromBytes(rpc.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, previous,
                checksum));
        assertEquals(allocated, ns.getEditLog().getLastWrittenTxId());
        assertArrayEquals(next.getIntent().toBytes(), nextRetry.getIntent().toBytes());
        var otherChecksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32, 512);
        assertThrows(IOException.class, () -> rpc.allocateDatacenterAsyncBlock(path,
            stat.getFileId(), holder, previous, otherChecksum));
        assertEquals(allocated, ns.getEditLog().getLastWrittenTxId());
        byte[] data = new byte[4096 + 1025];
        for (int i = 4096; i < data.length; i++) {
          data[i] = (byte) (19 * i + 7);
        }
        out.write(data, 4096, 1025);
        out.hflush();
        var prefix = ns.getDatacenterAsyncNamespace().prefixState(stat.getFileId(),
            next.getLocatedBlock().getBlock());
        assertEquals(1025, prefix.toProto().getVisibleLength());
        out.close();
        assertEquals(2, ns.getDatacenterAsyncNamespace().records().size());
        assertFalse(ns.getFSDirectory().getInode(stat.getFileId()).asFile().isUnderConstruction());
        assertNativeClosedFileReadable(path, data);
      } finally {
        org.apache.hadoop.hdfs.DFSTestUtil.abortStream(out);
      }
    }
  }

  @Test
  public void testAsyncCreateRpcEmptyAndMultipleBlocks() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      var client = fs.getClient();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      var mode = new org.apache.hadoop.fs.permission.FsPermission((short) 0600);
      assertThrows(IOException.class, () -> client.createDatacenterAsyncFile(
          "/client-disabled-create", mode, (short) 3, 4096, checksum));
      assertFalse(fs.exists(new org.apache.hadoop.fs.Path("/client-disabled-create")));
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      try (var empty = client.createDatacenterAsyncFile("/async-empty-rpc", mode,
          (short) 3, 4096, checksum)) {
        empty.hflush();
        empty.hsync();
        assertEquals(0, cluster.getNamesystem(0).getDatacenterAsyncNamespace().allocations()
            .size());
      }
      var ns = cluster.getNamesystem(0);
      var emptyFile = ns.getFSDirectory().getINode("/async-empty-rpc").asFile();
      assertFalse(emptyFile.isUnderConstruction());
      assertEquals(0, emptyFile.getBlocks().length);
      assertEquals(0, fs.getFileStatus(new org.apache.hadoop.fs.Path("/async-empty-rpc")).getLen());
      String path = "/async-parent/async-create-multiple-rpc";
      byte[] data = new byte[8192 + 17];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (31 * i + 9);
      }
      try (var out = client.createDatacenterAsyncFile(path, mode, (short) 3, 4096, checksum)) {
        assertThrows(IOException.class, () -> client.createDatacenterAsyncFile(path, mode,
            (short) 3, 4096, checksum));
        out.write(data);
        out.hflush();
        assertTrue(ns.getDatacenterAsyncNamespace().records().stream()
            .allMatch(record -> record.getDurablePrefix() == 0));
        out.hsync();
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      assertFalse(file.isUnderConstruction());
      assertEquals(3, file.getBlocks().length);
      assertEquals(3, ns.getDatacenterAsyncNamespace().records().size());
      assertTrue(ns.getDatacenterAsyncNamespace().records().stream().allMatch(record ->
          record.getDurablePrefix() == record.getIdentity().getBlock().getNumBytes()));
      org.junit.jupiter.api.Assertions.assertNull(ns.getLeaseManager().getLease(file));
      assertNativeClosedFileReadable(path, data);
      assertAsyncRemovalGuards(path, data);
      fs.mkdirs(new org.apache.hadoop.fs.Path("/private-async-parent"),
          new org.apache.hadoop.fs.permission.FsPermission((short) 0700));
      var stranger = org.apache.hadoop.security.UserGroupInformation.createRemoteUser("not-owner");
      try (var otherClient = stranger.doAs(
          (java.security.PrivilegedExceptionAction<org.apache.hadoop.hdfs.DFSClient>) () ->
              new org.apache.hadoop.hdfs.DFSClient(fs.getUri(), fs.getConf()))) {
        assertThrows(IOException.class, () -> otherClient.createDatacenterAsyncFile(
            "/private-async-parent/denied", mode, (short) 3, 4096, checksum));
      }
      assertFalse(fs.exists(new org.apache.hadoop.fs.Path("/private-async-parent/denied")));
      assertAsyncExplicitEndBlock(checksum);
      cluster.rollEditLogAndTail(0);
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      assertTrue(cluster.getNamesystem(1).getDatacenterAsyncNamespace().records().stream()
          .allMatch(record -> record.getDurablePrefix()
              == record.getIdentity().getBlock().getNumBytes()));
    }
  }

  private void assertAsyncRemovalGuards(String path, byte[] data) throws Exception {
    var async = new org.apache.hadoop.fs.Path(path);
    var ordinary = new org.apache.hadoop.fs.Path("/ordinary-empty-removal-control");
    // An empty legacy file needs no write into the protected async DataNode pools.
    fs.create(ordinary, true, 4096, (short) 3, 4096).close();
    var ns = cluster.getNamesystem(0);
    long before = ns.getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> fs.delete(async.getParent(), true));
    assertThrows(IOException.class, () -> {
      try (var replacement = fs.create(async, true, 4096, (short) 3, 4096)) {
        throw new AssertionError("Legacy overwrite of async inode must refuse");
      }
    });
    assertThrows(IOException.class, () -> fs.rename(ordinary, async,
        org.apache.hadoop.fs.Options.Rename.OVERWRITE));
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    assertTrue(fs.exists(ordinary));
    assertTrue(fs.delete(ordinary, false));
    assertNativeClosedFileReadable(path, data);
  }

  private void assertAsyncExplicitEndBlock(org.apache.hadoop.util.DataChecksum checksum)
      throws Exception {
    String path = "/async-explicit-short-end-block";
    byte[] data = new byte[513 + 1025];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (29 * i + 1);
    }
    var ns = cluster.getNamesystem(0);
    try (var out = fs.getClient().createDatacenterAsyncFile(path,
        new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
        checksum)) {
      out.write(data, 0, 513);
      out.hsync(EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.SyncFlag.END_BLOCK,
          org.apache.hadoop.hdfs.client.HdfsDataOutputStream.SyncFlag.UPDATE_LENGTH));
      var file = ns.getFSDirectory().getINode(path).asFile();
      assertEquals(513, file.getLastBlock().getNumBytes());
      assertTrue(file.getLastBlock().isComplete());
      out.write(data, 513, 1025);
      out.hsync();
    }
    var blocks = ns.getFSDirectory().getINode(path).asFile().getBlocks();
    assertEquals(2, blocks.length);
    assertEquals(513, blocks[0].getNumBytes());
    assertEquals(1025, blocks[1].getNumBytes());
    assertNativeClosedFileReadable(path, data);
  }

  @Test
  public void testAsyncHflushSyncParameterRequiresPhysicalForceWithoutSeal() throws Exception {
    start(true, 3, true, 8192, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      String path = "/async-hflush-sync-parameter";
      var ns = cluster.getNamesystem(0);
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (13 * i + 3);
      }
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data, 0, 513);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        assertTrue(file.getDatacenterAsyncContract().isHflushLocalSync());
        assertEquals(513, ns.getDatacenterAsyncNamespace().prefixState(file.getId(), block)
            .toProto().getDurableLength());
        assertFalse(file.getLastBlock().isComplete());
        out.write(data, 513, 512);
        out.hflush();
        assertEquals(1025, ns.getDatacenterAsyncNamespace().prefixState(file.getId(), block)
            .toProto().getDurableLength());
        assertEquals(1, file.getBlocks().length);
        assertFalse(file.getLastBlock().isComplete());
      }
      var record = ns.getDatacenterAsyncNamespace().records().get(0);
      assertEquals(1025, record.getDurablePrefix());
      assertTrue(record.isSyncRequired());
      assertNativeClosedFileReadable(path, data);
    }
  }

  @Test
  public void testDeliveryPreparationPersistsCutsWithoutIssuingCopyAuthority() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String remoteUuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(remoteUuid, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(remoteUuid);
      String storage = target.getStorageInfos()[0].getStorageID();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (11 * i + 17);
      }
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt first;
      String path = "/delivery-confirmed-prefix";
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data, 0, 513);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var primary = ns.getBlockManager().getDatanodeManager().getDatanode(
            cluster.getDataNodes().get(0).getDatanodeUuid());
        long before = ns.getEditLog().getLastWrittenTxId();
        assertThrows(IOException.class, () -> state.prepareDelivery(file.getId(), block,
            primary.getDatanodeUuid(), primary.getStorageInfos()[0].getStorageID()));
        assertEquals(before, ns.getEditLog().getLastWrittenTxId());
        first = state.prepareDelivery(file.getId(), block, remoteUuid, storage);
        assertEquals(513, first.getBlock().getNumBytes());
        assertEquals(513, first.getDurableLength());
        assertFalse(first.isSealedSource());
        assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256")
            .digest(java.util.Arrays.copyOf(data, 513)), first.getDigest());
        long prepared = ns.getEditLog().getLastWrittenTxId();
        assertTrue(prepared > before);
        assertTrue(ns.getEditLog().getSyncTxId() >= prepared);
        assertArrayEquals(first.toBytes(), state.prepareDelivery(file.getId(), block, remoteUuid,
            storage).toBytes());
        assertEquals(prepared, ns.getEditLog().getLastWrittenTxId());
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncDeliveryAttempt.fromBytes(java.util.Arrays.copyOf(first.toBytes(), 7)));
        out.write(data, 513, 512);
        out.hflush();
        long advanced = ns.getEditLog().getLastWrittenTxId();
        assertArrayEquals(first.toBytes(), state.prepareDelivery(file.getId(), block, remoteUuid,
            storage).toBytes());
        assertEquals(advanced, ns.getEditLog().getLastWrittenTxId());
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = ns.getExtendedBlock(file.getLastBlock());
      assertThrows(IOException.class, () -> remote.localBlockFile(block));
      assertEquals(1, state.preparedDeliveries().size());
      assertEquals(513, state.preparedDeliveries().get(0).getBlock().getNumBytes());
      try (var sealed = fs.getClient().createDatacenterAsyncFile("/delivery-sealed-source",
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        sealed.write(new byte[512]);
      }
      var sealedFile = ns.getFSDirectory().getINode("/delivery-sealed-source").asFile();
      var sealedAttempt = state.prepareDelivery(sealedFile.getId(),
          ns.getExtendedBlock(sealedFile.getLastBlock()), remoteUuid, storage);
      assertTrue(sealedAttempt.isSealedSource());
      assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256").digest(new byte[512]),
          sealedAttempt.getDigest());
      var sealedRecord = state.records().stream().filter(record -> record.getIdentity().getFileId()
          == sealedFile.getId()).findFirst().get();
      assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncDeliveryAttempt.create(null, sealedRecord.advanceAuthority(
              sealedAttempt.getAuthorityEpoch() + 1), sealedAttempt.getTargetIntent()));
      assertEquals(2, state.preparedDeliveries().size());
      cluster.rollEditLogAndTail(0);
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      assertArrayEquals(first.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
          .preparedDeliveries().get(0).toBytes());
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      assertEquals(2, loaded.preparedDeliveries().size());
      assertArrayEquals(first.toBytes(), loaded.preparedDeliveries().get(0).toBytes());
      assertEquals(513, loaded.preparedDeliveries().get(0).getDurableLength());
      long afterRestart = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
      assertThrows(IOException.class, () -> loaded.prepareDelivery(file.getId(), block, remoteUuid,
          storage));
      assertEquals(afterRestart, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
    }
  }

  @Test
  public void testDeliveryQuarantineVerifiesDiskBeforeAnyNativePublication() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(uuid, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      String storage = target.getStorageInfos()[0].getStorageID();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[513];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (31 * i + 5);
      }
      String path = "/delivery-stage-source";
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = ns.getExtendedBlock(file.getLastBlock());
      var attempt = state.prepareDelivery(file.getId(), block, uuid, storage);
      byte[] grant = state.issueDeliveryStageGrant(attempt, Time.now() + 30000);
      var parsed = DatacenterAsyncProof.fromBytes(grant);
      assertEquals(Purpose.DELIVERY_STAGE_GRANT, parsed.getClaims().getPurpose());
      assertArrayEquals(attempt.getDigest(), parsed.getClaims().getContentDigest());
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      var verified = keys.verifyDatacenterAsyncProof(grant, Purpose.DELIVERY_STAGE_GRANT);
      assertThrows(IOException.class, () -> verified.requirePacketWriter(attempt.getTargetIntent(),
          uuid, storage, attempt.getTargetIntent().getMembers().get(0).getBootId()));
      byte[] writer = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeAttemptGrant(
          attempt.getTargetIntent(), false), Time.now() + 30000);
      assertThrows(IOException.class, () -> remote.openDeliveryStage(attempt.getTargetIntent(),
          writer));
      byte[] corrupt = grant.clone();
      corrupt[corrupt.length - 1] ^= 1;
      assertThrows(IOException.class, () -> remote.openDeliveryStage(attempt.getTargetIntent(),
          corrupt));
      byte[] wrong = data.clone();
      wrong[17] ^= 1;
      java.nio.file.Path failed;
      try (var stage = remote.openDeliveryStage(attempt.getTargetIntent(), grant)) {
        failed = stage.getDirectory();
        assertThrows(IOException.class, () -> stage.append(0, data, new byte[8]));
        stage.append(0, wrong, deliveryChecksums(checksum, wrong));
        assertThrows(IOException.class, stage::finish);
        assertFalse(stage.isVerified());
        assertThrows(IOException.class, () -> remote.localBlockFile(block));
      }
      assertFalse(java.nio.file.Files.exists(failed));
      try (var stage = remote.openDeliveryStage(attempt.getTargetIntent(), grant)) {
        stage.append(0, data, deliveryChecksums(checksum, data));
        java.nio.file.Files.write(stage.getDirectory().resolve("data"), wrong);
        assertThrows(IOException.class, stage::finish);
        assertFalse(stage.isVerified());
      }
      verifyDeliveryWireAdmission(target, attempt, grant, data, checksum, failed);
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(failed.resolve("data")));
      assertTrue(java.nio.file.Files.exists(failed.resolve("verified")));
      assertThrows(IOException.class, () -> remote.localBlockFile(block));
      assertThrows(IOException.class, () -> remote.openDeliveryStage(attempt.getTargetIntent(),
          grant));
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(failed.resolve("data")));
      assertEquals(0, FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(state.records().get(0)
          .toBytes()).getDeliveredCount());
      verifyDeliveryWireEpochDrain(uuid, storage, remote, checksum, data);
    }
  }

  @Test
  public void testAutomaticGrowingPrefixCreditPersistsAndPromotesWithoutSourceNodes()
      throws Exception {
    boundedDeliveryForTest = true;
    start(true, 3, true, 8192, false, true, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (31 * i + 3);
      }
      String path = "/automatic-growing-prefix";
      long file;
      ExtendedBlock current;
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data, 0, 513);
        out.hflush();
        var inode = ns.getFSDirectory().getINode(path).asFile();
        file = inode.getId();
        var first = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
        waitPrefixCredit(state, file, first, 513);
        var old = state.prefixDeliveryStates().get(0);
        assertEquals(DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT,
            DatacenterAsyncProof.fromBytes(old.getReceipt()).getClaims().getPurpose());
        assertThrows(IOException.class, () -> state.commitDeliveredSeal(old.getAttempt(),
            old.getReceipt()));
        try (var held = remote.holdOrdinaryRead(first)) {
          out.write(data, 513, 512);
          out.hflush();
          current = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
          waitPrefixCredit(state, file, current, 1025);
          assertArrayEquals(java.util.Arrays.copyOf(data, 513), held.read());
          assertTrue(inode.isUnderConstruction());
          assertEquals(1, inode.numBlocks());
          assertEquals(0, peer.localState(current).getDurablePrefix());
          assertThrows(IOException.class, () -> state.commitDeliveredPrefix(old.getAttempt(),
              old.getReceipt()));
          var credit = state.prefixDeliveryStates().get(0);
          byte[] bad = credit.getReceipt();
          bad[bad.length - 1] ^= 1;
          long before = ns.getEditLog().getLastWrittenTxId();
          assertThrows(IOException.class,
              () -> state.commitDeliveredPrefix(credit.getAttempt(), bad));
          var attributes = java.nio.file.Files.readAttributes(remote.localBlockFile(current),
              java.nio.file.attribute.BasicFileAttributes.class);
          state.dispatchPrefixDelivery(credit.getAttempt(), cluster.getConfiguration(0));
          assertEquals(before, ns.getEditLog().getLastWrittenTxId());
          assertEquals(attributes.fileKey(), java.nio.file.Files.readAttributes(
              remote.localBlockFile(current), java.nio.file.attribute.BasicFileAttributes.class)
                  .fileKey());
          cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
          assertArrayEquals(credit.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
              .prefixDeliveryStates().get(0).toBytes());
        }
      }
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          return deliveredCount(state, file) == 1;
        } catch (IOException pending) {
          return false;
        }
      }, 50, 15000);
      assertEquals(0, state.deliveredPrefixLength(file, current, "dc2"));
      assertFalse(remote.localState(current).isImportedPrefix());
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      cluster.stopDataNode(1);
      cluster.stopDataNode(0);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      cluster.triggerHeartbeats();
      var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      assertEquals(1, loaded.prefixDeliveryStates().size());
      assertEquals(1025,
          loaded.prefixDeliveryStates().get(0).getAttempt().getBlock().getNumBytes());
      long epoch = cluster.getNamesystem(0).getEditLog().getActiveQJMWriterEpoch();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          return loaded.records().get(0).getAuthorityEpoch() == epoch;
        } catch (IOException pending) {
          return false;
        }
      }, 50, 15000);
      fs = cluster.getFileSystem(0);
      assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
          new org.apache.hadoop.fs.Path(path)));
    }
  }

  private void waitPrefixCredit(DatacenterAsyncNamespace state, long file, ExtendedBlock block,
      long expected) throws Exception {
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
      try {
        return state.deliveredPrefixLength(file, block, "dc2") == expected;
      } catch (IOException pending) {
        return false;
      }
    }, 50, 15000);
  }

  @Test
  public void testSealedDispatchPromotesReadableAndInterruptedPrefixes() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String target = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(target, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      for (int mode = 0; mode < 4; mode++) {
        assertSealedPromotion(remote, mode);
      }
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      assertEquals(4, cluster.getNamesystem(1).getDatacenterAsyncNamespace().records().size());
      cluster.stopDataNode(1);
      cluster.stopDataNode(0);
      cluster.triggerBlockReports();
      cluster.triggerHeartbeats();
      for (int mode = 0; mode < 4; mode++) {
        assertArrayEquals(promotionBytes(mode),
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
                new org.apache.hadoop.fs.Path("/prefix-seal-" + mode)));
      }
    }
  }

  private byte[] promotionBytes(int mode) {
    byte[] bytes = new byte[mode == 1 ? 513 : 1025];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (17 * i + mode);
    }
    return bytes;
  }

  private void assertSealedPromotion(DatacenterAsyncAuthorityTestPeer remote, int mode)
      throws Exception {
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    String target = cluster.getDataNodes().get(2).getDatanodeUuid();
    String storage = ns.getBlockManager().getDatanodeManager().getDatanode(target)
        .getStorageInfos()[0].getStorageID();
    var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
        org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
    byte[] bytes = promotionBytes(mode);
    String path = "/prefix-seal-" + mode;
    ExtendedBlock prefix;
    long file;
    try (var out = fs.getClient().createDatacenterAsyncFile(path,
        new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
        checksum)) {
      out.write(bytes, 0, 513);
      out.hflush();
      var inode = ns.getFSDirectory().getINode(path).asFile();
      file = inode.getId();
      prefix = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      var prepared = state.prepareGrowingDelivery(file, prefix, target, storage);
      byte[] grant = state.issueDeliveryPrefixPublicationGrant(prepared, Time.now() + 30000);
      try (var stage = remote.openDeliveryStage(prepared.getTargetIntent(), grant)) {
        byte[] head = java.util.Arrays.copyOf(bytes, 513);
        stage.append(0, head, deliveryChecksums(checksum, head));
        stage.finish();
        if (mode == 2) {
          try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
              .DatacenterAsyncPrefixPublicationTestPeer.failAfterDataMove()) {
            assertThrows(IOException.class,
                () -> stage.publishPrefix(cluster.getDataNodes().get(2)));
          }
        } else {
          stage.publishPrefix(cluster.getDataNodes().get(2));
        }
      }
      if (bytes.length > 513) {
        out.write(bytes, 513, bytes.length - 513);
      }
    }
    var block = new ExtendedBlock(ns.getExtendedBlock(ns.getFSDirectory().getInode(file)
        .asFile().getLastBlock()));
    var sealed = state.prepareDelivery(file, block, target, storage);
    assertTrue(sealed.isSealedSource());
    assertEquals(0, deliveredCount(state, file));
    try (var held = mode == 2 ? null : remote.holdOrdinaryRead(prefix)) {
      if (mode == 3) {
        try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.failAfterDataMove()) {
          assertThrows(IOException.class, () -> state.dispatchSealedDelivery(sealed,
              cluster.getConfiguration(0)));
        }
        assertEquals(0, deliveredCount(state, file));
        assertTrue(remote.pendingPublication(block));
      } else {
        state.dispatchSealedDelivery(sealed, cluster.getConfiguration(0));
        assertEquals(1, deliveredCount(state, file));
        assertFalse(remote.localState(block).isImportedPrefix());
      }
      if (held != null) {
        assertArrayEquals(java.util.Arrays.copyOf(bytes, 513), held.read());
      }
    }
    if (mode == 3) {
      recoverInterruptedSeal(sealed);
    } else {
      state.dispatchSealedDelivery(sealed, cluster.getConfiguration(0));
      assertEquals(1, deliveredCount(state, file));
    }
  }

  private void recoverInterruptedSeal(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt previous) throws Exception {
    assertTrue(cluster.restartDataNode(2));
    cluster.waitActive(0);
    try (var recovered = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
        cluster.getDataNodes().get(2), pool)) {
      assertTrue(recovered.pendingPublication(previous.getBlock()));
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var old = previous.getTargetIntent().getMembers().get(0);
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          return !state.installedFreshWriterBoot(old.getDatanodeUuid(),
              ns.getEditLog().getActiveQJMWriterEpoch()).equals(old.getBootId())
              && recovered.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var retry = state.prepareDelivery(previous.getTargetIntent().getFileId(),
          previous.getBlock(), old.getDatanodeUuid(), old.getStorageId());
      state.dispatchSealedDelivery(retry, cluster.getConfiguration(0));
      assertFalse(recovered.pendingPublication(previous.getBlock()));
      assertFalse(recovered.localState(previous.getBlock()).isImportedPrefix());
      assertEquals(1, deliveredCount(state, previous.getTargetIntent().getFileId()));
      assertEquals(4, org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
          .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(
              cluster.getDataNodes().get(2)));
    }
  }

  @Test
  public void testPrefixPublicationPinsReadersAndQuarantinesInterruptedPair() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String target = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(target, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var descriptor = ns.getBlockManager().getDatanodeManager().getDatanode(target);
      String storage = descriptor.getStorageInfos()[0].getStorageID();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[1537];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (13 * i + 7);
      }
      String path = "/native-prefix-publication";
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data, 0, 513);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var firstBlock = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var first = state.prepareGrowingDelivery(file.getId(), firstBlock, target, storage);
        byte[] grant = state.issueDeliveryPrefixPublicationGrant(first, Time.now() + 30000);
        java.nio.file.Path publishedStage;
        try (var stage = remote.openDeliveryStage(first.getTargetIntent(), grant)) {
          publishedStage = stage.getDirectory();
          byte[] bytes = java.util.Arrays.copyOf(data, 513);
          stage.append(0, bytes, deliveryChecksums(checksum, bytes));
          stage.finish();
          stage.publishPrefix(cluster.getDataNodes().get(2));
        }
        assertReleasedStagingPayload(publishedStage);
        assertTrue(remote.localState(firstBlock).isImportedPrefix());
        assertFalse(remote.pendingPublication(firstBlock));
        var targetDataset = cluster.getDataNodes().get(2).getFSDataset();
        assertThrows(IOException.class, () -> targetDataset.getBlockInputStream(firstBlock, 0));
        assertThrows(IOException.class, () -> targetDataset.getMetaDataInputStream(firstBlock));
        assertThrows(IOException.class, () -> targetDataset.getBlockLocalPathInfo(firstBlock));
        try (var held = remote.holdOrdinaryRead(firstBlock)) {
          out.write(data, 513, 512);
          out.hflush();
          var secondBlock = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
          var second = state.prepareGrowingDelivery(file.getId(), secondBlock, target, storage);
          byte[] next = state.issueDeliveryPrefixPublicationGrant(second, Time.now() + 30000);
          try (var stage = remote.openDeliveryStage(second.getTargetIntent(), next)) {
            byte[] bytes = java.util.Arrays.copyOf(data, 1025);
            stage.append(0, bytes, deliveryChecksums(checksum, bytes));
            stage.finish();
            stage.publishPrefix(cluster.getDataNodes().get(2));
            var nativePath = remote.localBlockFile(secondBlock);
            var before = java.nio.file.Files.readAttributes(nativePath,
                java.nio.file.attribute.BasicFileAttributes.class);
            stage.publishPrefix(cluster.getDataNodes().get(2));
            var after = java.nio.file.Files.readAttributes(nativePath,
                java.nio.file.attribute.BasicFileAttributes.class);
            assertEquals(before.fileKey(), after.fileKey());
            assertEquals(before.lastModifiedTime(), after.lastModifiedTime());
          }
          assertArrayEquals(java.util.Arrays.copyOf(data, 513), held.read());
          try (var current = remote.holdOrdinaryRead(secondBlock)) {
            assertArrayEquals(java.util.Arrays.copyOf(data, 1025), current.read());
          }
          assertShortPrefixCannotReplace(remote, second.getTargetIntent(), data);
          assertEquals(2, remote.localState(secondBlock).getRevision());
          assertEquals(0, peer.localState(secondBlock).getDurablePrefix());
        }
        for (var report : targetDataset.getBlockReports(pool).values()) {
          assertEquals(0, report.getNumberOfBlocks());
        }
        cluster.triggerBlockReports();
        assertTrue(file.isUnderConstruction());
        assertFalse(file.getLastBlock().isComplete());
        assertEquals(1, file.numBlocks());
        out.write(data, 1025, 512);
        out.hflush();
        var thirdBlock = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var third = state.prepareGrowingDelivery(file.getId(), thirdBlock, target, storage);
        byte[] next = state.issueDeliveryPrefixPublicationGrant(third, Time.now() + 30000);
        java.nio.file.Path interruptedStage;
        try (var stage = remote.openDeliveryStage(third.getTargetIntent(), next)) {
          interruptedStage = stage.getDirectory();
          stage.append(0, data, deliveryChecksums(checksum, data));
          stage.finish();
          try (var failure = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
              .DatacenterAsyncPrefixPublicationTestPeer.failAfterDataMove()) {
            assertThrows(IOException.class,
                () -> stage.publishPrefix(cluster.getDataNodes().get(2)));
          }
        }
        assertTrue(java.nio.file.Files.exists(interruptedStage.resolve("data")));
        assertTrue(java.nio.file.Files.exists(interruptedStage.resolve("meta")));
        assertTrue(remote.pendingPublication(thirdBlock));
        assertEquals(0, org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(
                cluster.getDataNodes().get(2)));
        assertThrows(IOException.class, () -> remote.holdOrdinaryRead(thirdBlock));
        var healthy = publishHealthyPrefixForRestart(remote, target, storage, checksum);
        assertTrue(cluster.restartDataNode(2));
        cluster.waitActive(0);
        try (var recovered = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
          assertTrue(recovered.pendingPublication(thirdBlock));
          assertFalse(recovered.pendingPublication(healthy));
          assertTrue(recovered.localState(healthy).isImportedPrefix());
          try (var readable = recovered.holdOrdinaryRead(healthy)) {
            assertArrayEquals(new byte[513], readable.read());
          }
          org.junit.jupiter.api.Assertions.assertNull(cluster.getDataNodes().get(2).getFSDataset()
              .getStoredBlock(pool, thirdBlock.getBlockId()));
          recoverPendingPrefixAfterRestart(recovered, third, next, data);
        }
      }
    }
  }

  private void recoverPendingPrefixAfterRestart(DatacenterAsyncAuthorityTestPeer remote,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt previous,
      byte[] staleGrant, byte[] data) throws Exception {
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    var member = previous.getTargetIntent().getMembers().get(0);
    String target = member.getDatanodeUuid();
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
      try {
        state.installedFreshWriterBoot(target, ns.getEditLog().getActiveQJMWriterEpoch());
        return remote.managedEpoch() > 0;
      } catch (IOException notReady) {
        return false;
      }
    }, 50, 10000);
    assertThrows(IOException.class, () -> remote.openDeliveryStage(previous.getTargetIntent(),
        staleGrant));
    var attempt = state.prepareGrowingDelivery(previous.getTargetIntent().getFileId(),
        previous.getBlock(), target, member.getStorageId());
    assertFalse(member.getBootId().equals(
        attempt.getTargetIntent().getMembers().get(0).getBootId()));
    byte[] grant = state.issueDeliveryPrefixPublicationGrant(attempt, Time.now() + 30000);
    try (var stage = remote.openDeliveryStage(attempt.getTargetIntent(), grant)) {
      stage.append(0, data, deliveryChecksums(attempt.getTargetIntent().getChecksum(), data));
      stage.finish();
      stage.publishPrefix(cluster.getDataNodes().get(2));
      stage.publishPrefix(cluster.getDataNodes().get(2));
    }
    assertFalse(remote.pendingPublication(previous.getBlock()));
    try (var read = remote.holdOrdinaryRead(previous.getBlock())) {
      assertArrayEquals(data, read.read());
    }
    assertEquals(2, org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(cluster.getDataNodes().get(2)));
    for (var report : cluster.getDataNodes().get(2).getFSDataset().getBlockReports(pool).values()) {
      assertEquals(0, report.getNumberOfBlocks());
    }
  }

  private void assertShortPrefixCannotReplace(DatacenterAsyncAuthorityTestPeer remote,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent original,
      byte[] full) throws Exception {
    var cut = original.getCapacity();
    cut.setNumBytes(513);
    var candidate = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
        .create(original.getFileId(), cut, original.getAuthorityEpoch(),
            java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString(),
            original.getContractDigest(), original.getReplication(), original.getMembers(),
            original.getChecksum());
    byte[] bytes = java.util.Arrays.copyOf(full, 513);
    byte[] hash = java.security.MessageDigest.getInstance("SHA-256").digest(bytes);
    byte[] grant = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager()
        .generateDatacenterAsyncProof(org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncProof.deliveryPrefixGrant(candidate, hash), Time.now() + 30000);
    try (var stage = remote.openDeliveryStage(candidate, grant)) {
      stage.append(0, bytes, deliveryChecksums(candidate.getChecksum(), bytes));
      stage.finish();
      assertThrows(IOException.class, () -> stage.publishPrefix(cluster.getDataNodes().get(2)));
      assertFalse(remote.pendingPublication(cut));
    }
  }

  private ExtendedBlock publishHealthyPrefixForRestart(DatacenterAsyncAuthorityTestPeer remote,
      String target, String storage, org.apache.hadoop.util.DataChecksum checksum)
      throws Exception {
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    String path = "/healthy-prefix-restart-control";
    try (var out = fs.getClient().createDatacenterAsyncFile(path,
        new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
        checksum)) {
      byte[] bytes = new byte[513];
      out.write(bytes);
      out.hflush();
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var attempt = state.prepareGrowingDelivery(file.getId(), block, target, storage);
      byte[] grant = state.issueDeliveryPrefixPublicationGrant(attempt, Time.now() + 30000);
      try (var stage = remote.openDeliveryStage(attempt.getTargetIntent(), grant)) {
        stage.append(0, bytes, deliveryChecksums(checksum, bytes));
        stage.finish();
        stage.publishPrefix(cluster.getDataNodes().get(2));
      }
      return block;
    }
  }

  @Test
  public void testGrowingPrefixReceiverChecksExactPreviousBytesBeforeReplacement()
      throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String target = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(target, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var descriptor = ns.getBlockManager().getDatanodeManager().getDatanode(target);
      String storage = descriptor.getStorageInfos()[0].getStorageID();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] bytes = new byte[1025];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = (byte) (23 * i + 1);
      }
      String path = "/receiver-monotonic-prefix";
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(bytes, 0, 513);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var first = state.prepareGrowingDelivery(file.getId(), block, target, storage);
        byte[] grant = state.issueDeliveryPrefixPublicationGrant(first, Time.now() + 30000);
        assertThrows(IOException.class, () -> state.issueDeliveryPublicationGrant(first,
            Time.now() + 30000));
        org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState old;
        try (var stage = remote.openDeliveryStage(first.getTargetIntent(), grant)) {
          assertThrows(IOException.class, stage::prefixPublicationState);
          byte[] head = java.util.Arrays.copyOf(bytes, 513);
          stage.append(0, head, deliveryChecksums(checksum, head));
          stage.finish();
          old = stage.prefixPublicationState();
          assertTrue(old.isImportedPrefix());
          assertEquals(513, old.getVisiblePrefix());
          assertEquals(513, old.getDurablePrefix()); // Remote stage force, not source durability.
          assertThrows(IOException.class, stage::publicationState);
          assertThrows(IOException.class, stage::prepareNativeSource);
          assertThrows(IOException.class, () -> remote.receipt(grant, block));
          old = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState
              .fromBytes(old.toBytes());
        }
        out.write(bytes, 513, 512);
        out.hflush();
        var grown = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var second = state.prepareGrowingDelivery(file.getId(), grown, target, storage);
        assertFalse(java.util.Arrays.equals(first.toBytes(), second.toBytes()));
        assertThrows(IOException.class, () -> state.issueDeliveryPrefixPublicationGrant(first,
            Time.now() + 30000));
        assertArrayEquals(second.toBytes(), state.prepareGrowingDelivery(file.getId(), grown,
            target, storage).toBytes());
        byte[] fresh = state.issueDeliveryPrefixPublicationGrant(second, Time.now() + 30000);
        final var previous = old;
        try (var stage = remote.openDeliveryStage(second.getTargetIntent(), fresh)) {
          stage.append(0, bytes, deliveryChecksums(checksum, bytes));
          stage.finish();
          var next = stage.preparePrefixReplacement(previous);
          assertTrue(next.isImportedPrefix());
          assertEquals(previous.getRevision() + 1, next.getRevision());
          assertEquals(1025, next.getVisiblePrefix());
          assertThrows(IOException.class, () -> stage.preparePrefixReplacement(next));
          assertEquals(0, peer.localState(grown).getDurablePrefix());
          assertTrue(file.isUnderConstruction());
          assertEquals(1, file.numBlocks());
        }
        assertRejectedPrefixHistory(remote, previous, second.getTargetIntent(), bytes);
        org.junit.jupiter.api.Assertions.assertNull(cluster.getDataNodes().get(2).getFSDataset()
            .getStoredBlock(pool, block.getBlockId()));
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        var replayed = cluster.getNamesystem(1).getDatacenterAsyncNamespace()
            .preparedDeliveries().get(0);
        assertArrayEquals(second.toBytes(), replayed.toBytes());
      }
    }
  }

  private void assertRejectedPrefixHistory(DatacenterAsyncAuthorityTestPeer remote,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState previous,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent original,
      byte[] good) throws Exception {
    var candidate = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
        .create(original.getFileId(), original.getCapacity(), original.getAuthorityEpoch(),
            java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString(),
            original.getContractDigest(), original.getReplication(), original.getMembers(),
            original.getChecksum());
    byte[] bad = good.clone();
    bad[0] ^= 1;
    byte[] hash = java.security.MessageDigest.getInstance("SHA-256").digest(bad);
    var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
    byte[] grant = keys.generateDatacenterAsyncProof(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncProof.deliveryPrefixGrant(candidate, hash), Time.now() + 30000);
    try (var stage = remote.openDeliveryStage(candidate, grant)) {
      stage.append(0, bad, deliveryChecksums(candidate.getChecksum(), bad));
      stage.finish(); // Exact candidate CRC/SHA passes; only historical bytes are inconsistent.
      assertThrows(IOException.class, () -> stage.preparePrefixReplacement(previous));
    }
  }

  @Test
  public void testConfirmedPrefixCaptureSurvivesLivePartialChunkGrowth() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/growing-prefix-source";
      byte[] data = new byte[1025];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (19 * i + 5);
      }
      java.nio.file.Path retainedPath;
      try (var out = fs.getClient().createDatacenterAsyncFile(path,
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
          checksum)) {
        out.write(data, 0, 513);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var cut = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        assertEquals(513, cut.getNumBytes());
        var reservation = state.reservationForWriter(file.getId(), cut);
        byte[] read = state.issueSourceInspectionGrant(reservation, false, Time.now() + 30000);
        byte[] firstHash = java.security.MessageDigest.getInstance("SHA-256")
            .digest(java.util.Arrays.copyOf(data, 513));
        byte[] wrong = firstHash.clone();
        wrong[0] ^= 1;
        assertThrows(IOException.class, () -> peer.capturePrefix(reservation.getPipelineIntent(),
            read, cut, wrong));
        assertEquals(0, peer.localState(cut).getDurablePrefix());
        try (var first = peer.capturePrefix(reservation.getPipelineIntent(), read, cut,
            firstHash)) {
          retainedPath = first.getReplica().getBlockFile().toPath();
          byte[] originalMeta = java.nio.file.Files.readAllBytes(
              first.getReplica().getMetaFile().toPath());
          assertPrefixSnapshotBytes(first, java.util.Arrays.copyOf(data, 513));
          // Holding the frozen version must not hold the writer IO lock during transfer.
          out.write(data, 513, 512);
          out.hflush();
          assertTrue(file.isUnderConstruction());
          assertEquals(1, file.numBlocks());
          assertEquals(cut.getBlockId(), file.getLastBlock().getBlockId());
          assertEquals(cut.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
          assertEquals(1025, file.getLastBlock().getNumBytes());
          assertEquals(0, peer.localState(cut).getDurablePrefix());
          assertPrefixSnapshotBytes(first, java.util.Arrays.copyOf(data, 513));
          // Re-capture the OLD cut after its source checksum chunk has grown to512bytes.
          byte[] refreshed = state.issueSourceInspectionGrant(reservation, false,
              Time.now() + 30000);
          try (var old = peer.capturePrefix(reservation.getPipelineIntent(), refreshed, cut,
              firstHash)) {
            assertPrefixSnapshotBytes(old, java.util.Arrays.copyOf(data, 513));
            assertArrayEquals(originalMeta,
                java.nio.file.Files.readAllBytes(old.getReplica().getMetaFile().toPath()));
          }
          var grown = new ExtendedBlock(cut);
          grown.setNumBytes(1025);
          byte[] fullHash = java.security.MessageDigest.getInstance("SHA-256").digest(data);
          try (var second = peer.capturePrefix(reservation.getPipelineIntent(), refreshed, grown,
              fullHash)) {
            assertPrefixSnapshotBytes(second, data);
            assertPrefixSnapshotBytes(first, java.util.Arrays.copyOf(data, 513));
            var tooFar = new ExtendedBlock(cut);
            tooFar.setNumBytes(1026);
            assertThrows(IOException.class, () -> peer.capturePrefix(
                reservation.getPipelineIntent(), refreshed, tooFar, fullHash));
            assertEquals(0, peer.localState(cut).getDurablePrefix());
            out.close();
            assertFalse(file.isUnderConstruction());
            assertEquals(1, file.numBlocks());
            assertPrefixSnapshotBytes(first, java.util.Arrays.copyOf(data, 513));
            assertPrefixSnapshotBytes(second, data);
            assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
                new org.apache.hadoop.fs.Path(path)));
          }
        }
        assertFalse(java.nio.file.Files.exists(retainedPath));
      }
    }
  }

  private void assertPrefixSnapshotBytes(
      org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead snapshot,
      byte[] expected) throws Exception {
    var replica = snapshot.getReplica();
    assertArrayEquals(expected, java.nio.file.Files.readAllBytes(replica.getBlockFile().toPath()));
    assertEquals(expected.length, replica.getNumBytes());
    try (var metadata = new java.io.DataInputStream(java.nio.file.Files.newInputStream(
        replica.getMetaFile().toPath()))) {
      var header = org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.readHeader(metadata);
      assertEquals(
          org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.DATACENTER_ASYNC_VERSION,
          header.getVersion());
      var checksum = header.getChecksum();
      byte[] sums = deliveryChecksums(checksum, expected);
      byte[] actual = new byte[sums.length];
      metadata.readFully(actual);
      assertArrayEquals(sums, actual);
      assertEquals(-1, metadata.read());
    }
  }

  @Test
  public void testDirectAsyncDeleteCancelsPreparedDeliveryOnReplay() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/async-direct-delete");
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(new byte[513]);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = ns.getExtendedBlock(file.getLastBlock());
      var uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      var attempt = state.prepareDelivery(file.getId(), block, uuid,
          target.getStorageInfos()[0].getStorageID());
      assertEquals(1, state.preparedDeliveries().size());
      cluster.rollEditLogAndTail(0);
      var standby = cluster.getNamesystem(1);
      standby.getEditLogTailer().doTailEdits();
      var tail = standby.getDatacenterAsyncNamespace();
      assertEquals(1, tail.records().size());
      assertEquals(1, tail.preparedDeliveries().size());
      long before = ns.getEditLog().getLastWrittenTxId();
      assertTrue(fs.delete(path, false));
      assertEquals(before + 1, ns.getEditLog().getLastWrittenTxId());
      assertFalse(fs.exists(path));
      assertTrue(state.records().isEmpty());
      assertTrue(state.preparedDeliveries().isEmpty());
      assertThrows(IOException.class,
          () -> state.issueDeliveryPublicationGrant(attempt, Time.now() + 30000));

      cluster.rollEditLogAndTail(0);
      standby.getEditLogTailer().doTailEdits();
      assertTrue(tail.records().isEmpty());
      assertTrue(tail.preparedDeliveries().isEmpty());
      assertTrue(standby.getFSDirectory().getINode(path.toString()) == null);
      var image = new java.io.ByteArrayOutputStream();
      int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
      standby.getDatacenterAsyncNamespace().saveImage(image, layout);
      var loaded = new DatacenterAsyncNamespace(standby);
      loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
      assertTrue(loaded.records().isEmpty());
      assertTrue(loaded.preparedDeliveries().isEmpty());
    }
  }

  @Test
  public void testAsyncSnapshotRetainsDeliveryUntilLastReference() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var standby = cluster.getNamesystem(1);
      var tail = standby.getDatacenterAsyncNamespace();
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var parent = new Path("/async-retained-snapshot");
      var path = new Path(parent, "file");
      byte[] data = {7, 42};
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      var receiver = new DatacenterAsyncProof.Target(uuid, target.getStorageInfos()[0]
          .getStorageID());
      var attempt = state.prepareDelivery(file.getId(), block, uuid,
          receiver.getStorageId());
      fs.allowSnapshot(parent);
      var first = new Path(fs.createSnapshot(parent, "first"), path.getName());
      var last = new Path(fs.createSnapshot(parent, "last"), path.getName());
      assertThrows(IOException.class, () -> fs.truncate(path, 1));
      assertTrue(fs.delete(path, false));
      assertFalse(fs.exists(path));
      assertNativeClosedFileReadable(first.toString(), data);
      assertNativeClosedFileReadable(last.toString(), data);
      assertEquals(1, state.preparedDeliveries().size());
      assertFalse(state.hasCommittedBlockRelease(file.getId(), block));
      assertThrows(IOException.class,
          () -> state.issueBlockReleaseGrant(file.getId(), block, receiver, Time.now() + 30000));

      fs.deleteSnapshot(parent, "first");
      assertFalse(fs.exists(first));
      assertNativeClosedFileReadable(last.toString(), data);
      state.issueDeliveryPublicationGrant(attempt, Time.now() + 30000);
      cluster.rollEditLogAndTail(0);
      standby.getEditLogTailer().doTailEdits();
      assertEquals(1, tail.records().size());
      assertEquals(1, tail.preparedDeliveries().size());
      assertTrue(standby.getFSDirectory().getINode(last.toString()) != null);
      assertFalse(tail.hasCommittedBlockRelease(file.getId(), block));

      fs.deleteSnapshot(parent, "last");
      assertFalse(fs.exists(last));
      assertTrue(state.records().isEmpty());
      assertTrue(state.preparedDeliveries().isEmpty());
      assertTrue(state.hasCommittedBlockRelease(file.getId(), block));
      var wrongGeneration = new ExtendedBlock(block);
      wrongGeneration.setGenerationStamp(block.getGenerationStamp() + 1);
      assertFalse(state.hasCommittedBlockRelease(file.getId(), wrongGeneration));
      assertFalse(state.hasCommittedBlockRelease(file.getId() + 1, block));
      assertThrows(IOException.class,
          () -> state.issueDeliveryPublicationGrant(attempt, Time.now() + 30000));
      cluster.rollEditLogAndTail(0);
      standby.getEditLogTailer().doTailEdits();
      assertTrue(tail.records().isEmpty());
      assertTrue(tail.preparedDeliveries().isEmpty());
      assertTrue(standby.getFSDirectory().getInode(file.getId()) == null);
      assertTrue(tail.hasCommittedBlockRelease(file.getId(), block));
      var image = new java.io.ByteArrayOutputStream();
      int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
      tail.saveImage(image, layout);
      var loaded = new DatacenterAsyncNamespace(standby);
      loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
      assertTrue(loaded.records().isEmpty());
      assertTrue(loaded.preparedDeliveries().isEmpty());
      assertTrue(loaded.hasCommittedBlockRelease(file.getId(), block));
      byte[] truncated = java.util.Arrays.copyOf(image.toByteArray(), image.size() - 1);
      assertThrows(IOException.class, () -> new DatacenterAsyncNamespace(standby).loadImage(
          new java.io.ByteArrayInputStream(truncated), layout));
      var source = attempt.getReservation().getPipelineIntent().getMembers().get(0);
      var sourceTarget = new DatacenterAsyncProof.Target(source.getDatanodeUuid(),
          source.getStorageId());
      assertBlockReleaseReceiverAndEpoch(ns, standby, file.getId(), block, sourceTarget, receiver);
      assertArrayEquals(data, writerPeer(source.getDatanodeUuid()).readNativeBlock(block));
      assertBlockReleasePurgeRestart(standby, file.getId(), block, sourceTarget);
    }
  }

  private void assertBlockReleasePurgeRestart(FSNamesystem active, long fileId,
      ExtendedBlock block, DatacenterAsyncProof.Target receiver) throws Exception {
    String uuid = receiver.getDatanodeUuid();
    int index = writerNodeIndex(uuid);
    String enabled = "dfs.datanode.datacenter.async.block.release.enabled";
    var conf = cluster.getConfiguration(1);
    var state = active.getDatacenterAsyncNamespace();
    assertThrows(IOException.class,
        () -> state.dispatchBlockRelease(fileId, block, receiver, conf));
    conf.setBoolean("dfs.namenode.datacenter.async.block.release.enabled", true);
    cluster.getDataNodes().get(index).getConf().setBoolean(enabled, true);
    var holder = writerPeer(uuid);
    var data = holder.localBlockFile(block);
    var meta = data.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
        block.getBlockName(), block.getGenerationStamp()));
    byte[] grant = verifyBlockRelease(active, fileId, block, receiver).getEncodedProof();
    try (var hook = DatacenterAsyncAuthorityTestPeer.failBlockReleaseAt("afterReleaseDataDelete")) {
      assertThrows(IOException.class, () -> state.dispatchBlockRelease(fileId, block, receiver,
          conf));
    }
    assertFalse(java.nio.file.Files.exists(data));
    assertTrue(java.nio.file.Files.exists(meta));
    assertFalse(holder.reportsReplica(block.getBlockId()));
    assertTrue(cluster.restartDataNode(index));
    cluster.waitActive(1);
    cluster.getDataNodes().get(index).getConf().setBoolean(enabled, true);
    awaitStatusAuthority(active);
    var restarted = writerPeer(uuid);
    assertFalse(restarted.reportsReplica(block.getBlockId()));
    assertThrows(IOException.class, () -> restarted.purgeBlockRelease(grant));
    state.dispatchBlockRelease(fileId, block, receiver, conf);
    state.dispatchBlockRelease(fileId, block, receiver, conf);
    assertFalse(java.nio.file.Files.exists(data));
    assertFalse(java.nio.file.Files.exists(meta));
    assertFalse(restarted.reportsReplica(block.getBlockId()));
  }

  private void assertBlockReleaseReceiverAndEpoch(FSNamesystem ns, FSNamesystem standby,
      long fileId, ExtendedBlock block, DatacenterAsyncProof.Target receiver,
      DatacenterAsyncProof.Target withoutReplica) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var tail = standby.getDatacenterAsyncNamespace();
    var wrongStorage = new DatacenterAsyncProof.Target(receiver.getDatanodeUuid(), "DS-missing");
    assertThrows(IOException.class,
        () -> state.issueBlockReleaseGrant(fileId, block, wrongStorage, Time.now() + 30000));
    assertThrows(IOException.class,
        () -> tail.issueBlockReleaseGrant(fileId, block, receiver, Time.now() + 30000));
    var proof = verifyBlockRelease(ns, fileId, block, receiver);
    byte[] encoded = proof.getEncodedProof();
    var holder = writerPeer(receiver.getDatanodeUuid());
    var other = writerPeer(withoutReplica.getDatanodeUuid());
    String storage = receiver.getStorageId();
    assertThrows(IOException.class, () -> holder.readBlockRelease(storage, block));
    try (var hook = DatacenterAsyncAuthorityTestPeer.failBlockReleaseAt("beforeFileSync")) {
      assertThrows(IOException.class, () -> holder.prepareBlockRelease(encoded));
    }
    assertThrows(IOException.class, () -> holder.readBlockRelease(storage, block));
    try (var hook = DatacenterAsyncAuthorityTestPeer.failBlockReleaseAt("afterRename")) {
      assertThrows(IOException.class, () -> holder.prepareBlockRelease(encoded));
    }
    byte[] intent = holder.readBlockRelease(storage, block);
    assertArrayEquals(holder.localState(block).toBytes(), intent);
    assertThrows(IOException.class, () -> other.prepareBlockRelease(encoded));
    byte[] missing = state.issueBlockReleaseGrant(fileId, block, withoutReplica,
        Time.now() + 30000);
    assertThrows(IOException.class, () -> other.prepareBlockRelease(missing));
    assertThrows(IOException.class, () -> other.readBlockRelease(withoutReplica.getStorageId(),
        block));
    long epoch = proof.getClaims().getEpoch();

    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    String uuid = receiver.getDatanodeUuid();
    assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
    cluster.waitActive(1);
    awaitStatusAuthority(standby);
    var next = verifyBlockRelease(standby, fileId, block, receiver);
    var restarted = writerPeer(uuid);
    assertArrayEquals(intent, restarted.readBlockRelease(storage, block));
    assertThrows(IOException.class, () -> restarted.prepareBlockRelease(encoded));
    restarted.prepareBlockRelease(next.getEncodedProof());
    assertArrayEquals(intent, restarted.readBlockRelease(storage, block));
    long current = next.getClaims().getEpoch();
    assertTrue(current > epoch);
    assertThrows(IOException.class, () -> proof.requireBlockRelease(fileId, block, current,
        receiver, tail.installedFreshWriterBoot(uuid, current),
        tail.installedDatanodeObservation(uuid, current)));
  }

  private org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof
      verifyBlockRelease(FSNamesystem nn, long fileId, ExtendedBlock block,
          DatacenterAsyncProof.Target receiver) throws IOException {
    var state = nn.getDatacenterAsyncNamespace();
    long epoch = nn.getEditLog().getActiveQJMWriterEpoch();
    String uuid = receiver.getDatanodeUuid();
    String boot = state.installedFreshWriterBoot(uuid, epoch);
    String observation = state.installedDatanodeObservation(uuid, epoch);
    byte[] grant = state.issueBlockReleaseGrant(fileId, block, receiver, Time.now() + 30000);
    var keys = nn.getBlockManager().getBlockTokenSecretManager();
    var proof = keys.verifyDatacenterAsyncProof(grant, Purpose.BLOCK_RELEASE_GRANT);
    proof.requireBlockRelease(fileId, block, epoch, receiver, boot, observation);
    assertThrows(IOException.class, () -> proof.requireBlockRelease(fileId, block, epoch,
        receiver, java.util.UUID.randomUUID().toString(), observation));
    assertThrows(IOException.class, () -> proof.requireBlockRelease(fileId, block, epoch,
        receiver, boot, java.util.UUID.randomUUID().toString()));
    var otherStorage = new DatacenterAsyncProof.Target(uuid, "DS-other");
    assertThrows(IOException.class, () -> proof.requireBlockRelease(fileId, block, epoch,
        otherStorage, boot, observation));
    var shorter = new ExtendedBlock(block);
    shorter.setNumBytes(block.getNumBytes() - 1);
    assertThrows(IOException.class, () -> proof.requireBlockRelease(fileId, shorter, epoch,
        receiver, boot, observation));
    assertThrows(IOException.class,
        () -> keys.verifyDatacenterAsyncProof(grant, Purpose.RETIREMENT_RECLAIM_GRANT));
    return proof;
  }

  @Test
  public void testAutomaticBlockReleaseSurvivesImageAndFailover() throws Exception {
    automaticBlockReleaseForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/async-automatic-block-release");
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(new byte[]{1, 2, 3});
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      var attempt = state.prepareDelivery(file.getId(), block, uuid,
          dn.getStorageInfos()[0].getStorageID());
      var sources = attempt.getReservation().getPipelineIntent().getMembers();
      var paths = new java.util.ArrayList<java.nio.file.Path>();
      for (var source : sources) {
        paths.add(writerPeer(source.getDatanodeUuid()).localBlockFile(block));
      }
      assertTrue(fs.delete(path, false));
      assertEquals(sources.size() + 1, state.pendingBlockReleases());
      cluster.rollEditLogAndTail(0);
      var standby = cluster.getNamesystem(1);
      standby.getEditLogTailer().doTailEdits();
      var tail = standby.getDatacenterAsyncNamespace();
      assertEquals(sources.size() + 1, tail.pendingBlockReleases());
      var image = new java.io.ByteArrayOutputStream();
      int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
      tail.saveImage(image, layout);
      var loaded = new DatacenterAsyncNamespace(standby);
      loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
      assertEquals(sources.size() + 1, loaded.pendingBlockReleases());

      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      awaitStatusAuthority(standby);
      for (var node : cluster.getDataNodes()) {
        node.getConf().setBoolean("dfs.datanode.datacenter.async.block.release.enabled", true);
      }
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          return tail.pendingBlockReleases() == 0;
        } catch (IOException notSynced) {
          return false;
        }
      }, 50, 20000);
      for (var data : paths) {
        var meta = data.resolveSibling(
            org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
                block.getBlockName(), block.getGenerationStamp()));
        assertFalse(java.nio.file.Files.exists(data));
        assertFalse(java.nio.file.Files.exists(meta));
      }
      cluster.rollEditLogAndTail(1);
      ns.getEditLogTailer().doTailEdits();
      assertEquals(0, state.pendingBlockReleases());
      assertTrue(state.hasCommittedBlockRelease(file.getId(), block));
    }
  }

  @Test
  public void testFailoverReinspectsCreditedRemoteBeforeAlternateStorage() throws Exception {
    secondRemoteDataNodeForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var local = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var firstRemote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var secondRemote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/async-reinspect-credited-remote");
      byte[] data = {7, 42, 18};
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var promoted = cluster.getNamesystem(1);
      var remotes = promoted.getBlockManager().getDatanodeManager().getDatanodeListForReport(
          org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType.LIVE).stream()
          .filter(node -> "/rack3".equals(node.getNetworkLocation())).toList();
      assertEquals(2, remotes.size());
      var credited = remotes.get(1);
      var volumes = credited.getStorageInfos();
      String storage = volumes[volumes.length - 1].getStorageID();
      var state = ns.getDatacenterAsyncNamespace();
      var attempt = state.prepareDelivery(file.getId(), block, credited.getDatanodeUuid(), storage);
      state.dispatchSealedDelivery(attempt, cluster.getConfiguration(0));
      var holder = writerPeer(credited.getDatanodeUuid());
      var alternate = writerPeer(remotes.get(0).getDatanodeUuid());
      var nativePath = holder.localBlockFile(block);
      var attrs = java.nio.file.Files.readAttributes(nativePath,
          java.nio.file.attribute.BasicFileAttributes.class);

      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      awaitStatusAuthority(promoted);
      var active = promoted.getDatacenterAsyncNamespace();
      var next = active.nextSealedDelivery();
      assertEquals(credited.getDatanodeUuid(),
          next.getTargetIntent().getMembers().get(0).getDatanodeUuid());
      assertEquals(storage, next.getTargetIntent().getMembers().get(0).getStorageId());
      assertTrue(next.getAuthorityEpoch() > attempt.getAuthorityEpoch());
      active.dispatchSealedDelivery(next, cluster.getConfiguration(1));
      var actual = java.nio.file.Files.readAttributes(nativePath,
          java.nio.file.attribute.BasicFileAttributes.class);
      assertEquals(attrs.fileKey(), actual.fileKey());
      assertArrayEquals(data, holder.readNativeBlock(block));
      assertThrows(IOException.class, () -> alternate.localBlockFile(block));
      assertEquals(1, deliveredCount(active, file.getId()));
      org.junit.jupiter.api.Assertions.assertNull(active.nextSealedDelivery());
    }
  }

  @Test
  public void testSealedRepairFillsOptionalRfOnSecondRemoteDataNode() throws Exception {
    secondRemoteDataNodeForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var local = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var firstRemote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var secondRemote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/async-optional-remote-rf");
      byte[] data = {7, 42, 18};
      try (var out = fs.create(path, false, 4096, (short) 4, 4096)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var conf = cluster.getConfiguration(0);
      var first = state.nextSealedDelivery();
      state.dispatchSealedDelivery(first, conf);
      cluster.triggerBlockReports();
      assertAsyncPlacement(ns, file.getLastBlock(), false);
      var extra = state.nextSealedDelivery();
      var target = extra.getTargetIntent().getMembers().get(0);
      assertEquals("dc2", target.getDatacenter());
      assertFalse(first.getTargetIntent().getMembers().get(0).getDatanodeUuid()
          .equals(target.getDatanodeUuid()));
      state.dispatchSealedDelivery(extra, conf);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      assertAsyncPlacement(ns, file.getLastBlock(), true);
      assertArrayEquals(data, firstRemote.readNativeBlock(block));
      assertArrayEquals(data, secondRemote.readNativeBlock(block));
      assertEquals(2, deliveredCount(state, file.getId()));
      org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
      assertEquals(0, state.deliveryStatus().get("sealedDeliveryWork"));
    }
  }

  @Test
  public void testSealedDeliveryPublicationAndQjmCreditSurviveRestart() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          state.installedFreshWriterBoot(uuid, ns.getEditLog().getActiveQJMWriterEpoch());
          return other.managedEpoch() > 0 && remote.managedEpoch() > 0;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 10000);
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      String storage = target.getStorageInfos()[0].getStorageID();
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var permission = new org.apache.hadoop.fs.permission.FsPermission((short) 0600);
      try (var out = fs.getClient().createDatacenterAsyncFile("/delivery-growing-control",
          permission, (short) 3, 4096, checksum)) {
        out.write(new byte[17]);
        out.hflush();
        var inode = ns.getFSDirectory().getINode("/delivery-growing-control").asFile();
        var prefix = state.prepareDelivery(inode.getId(), ns.getExtendedBlock(inode.getLastBlock()),
            uuid, storage);
        assertFalse(prefix.isSealedSource());
        assertThrows(IOException.class, () -> state.issueDeliveryPublicationGrant(prefix,
            Time.now() + 30000));
      }
      var formerlyGrowing = ns.getFSDirectory().getINode("/delivery-growing-control").asFile();
      var promoted = state.prepareDelivery(formerlyGrowing.getId(),
          ns.getExtendedBlock(formerlyGrowing.getLastBlock()), uuid, storage);
      assertTrue(promoted.isSealedSource());
          // Explicit journaled replacement of old prefix attempt.
      String path = "/delivery-published-seal";
      byte[] data = new byte[513];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (41 * i + 7);
      }
      try (var out = fs.getClient().createDatacenterAsyncFile(path, permission, (short) 3, 4096,
          checksum)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = ns.getExtendedBlock(file.getLastBlock());
      var attempt = state.prepareDelivery(file.getId(), block, uuid, storage);
      byte[] grant = state.issueDeliveryPublicationGrant(attempt, Time.now() + 30000);
      assertEquals(Purpose.DELIVERY_FINALIZED_GRANT,
          DatacenterAsyncProof.fromBytes(grant).getClaims().getPurpose());
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      var verified = keys.verifyDatacenterAsyncProof(grant, Purpose.DELIVERY_FINALIZED_GRANT);
      assertThrows(IOException.class, () -> verified.requirePacketWriter(attempt.getTargetIntent(),
          uuid, storage, attempt.getTargetIntent().getMembers().get(0).getBootId()));
      var command = sealedCommandForTest(ns, attempt, target);
      var encoded = org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncDeliveryCommandProto.parseFrom(command.toBytes());
      byte[] badSource = command.getSourceGrant();
      badSource[badSource.length - 1] ^= 1;
      var forged = encoded.toBuilder().setSourceGrant(
          ByteString.copyFrom(badSource)).build().toByteArray();
      var source = ns.getBlockManager().getDatanodeManager().getDatanode(
          attempt.getReservation().getPipelineIntent().getMembers().get(0).getDatanodeUuid());
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          source, cluster.getConfiguration(0), 10000, false)) {
        assertThrows(IOException.class, () -> rpc.deliverDatacenterAsyncSealed(forged));
        var redirected = encoded.toBuilder().setTarget(encoded.getTarget().toBuilder()
            .setId(encoded.getTarget().getId().toBuilder().setXferPort(1))).build().toByteArray();
        assertThrows(IOException.class, () -> rpc.deliverDatacenterAsyncSealed(redirected));
      }
      assertThrows(IOException.class, () -> remote.localBlockFile(block));
      byte[] receipt;
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          source, cluster.getConfiguration(0), 10000, false)) {
        receipt = rpc.deliverDatacenterAsyncSealed(command.toBytes());
      }
      java.nio.file.Path current = remote.localBlockFile(block);
      while (current != null && !java.nio.file.Files.isDirectory(
          current.resolve("datacenter-async"))) {
        current = current.getParent();
      }
      assertTrue(current != null);
      assertReleasedStagingPayload(current.resolve("datacenter-async/delivery-staging")
          .resolve(attempt.getTargetIntent().getAttemptId()));
      var originalFile = java.nio.file.Files.readAttributes(remote.localBlockFile(block),
          java.nio.file.attribute.BasicFileAttributes.class);
      // Simulate a result lost before NN commit: same command must inspect, not recopy.
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          source, cluster.getConfiguration(0), 10000, false)) {
        var recoveredReceipt = rpc.deliverDatacenterAsyncSealed(command.toBytes());
        keys.verifyDatacenterAsyncProof(recoveredReceipt, Purpose.DELIVERY_FINALIZED_RECEIPT);
      }
      var afterRetry = java.nio.file.Files.readAttributes(remote.localBlockFile(block),
          java.nio.file.attribute.BasicFileAttributes.class);
      assertEquals(originalFile.fileKey(), afterRetry.fileKey());
      assertEquals(originalFile.lastModifiedTime(), afterRetry.lastModifiedTime());
      assertEquals(0, deliveredCount(state, file.getId()));
      assertEquals(Purpose.DELIVERY_FINALIZED_RECEIPT,
          DatacenterAsyncProof.fromBytes(receipt).getClaims().getPurpose());
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
      assertTrue(remote.localState(block).isFinalized());
      assertEquals(data.length, remote.localState(block).getDurablePrefix());
      remote.openReadRange(block, 0, data.length);
      assertThrows(IOException.class, () -> cluster.getDataNodes().get(2).getFSDataset()
          .append(block, block.getGenerationStamp() + 1, block.getNumBytes()));
      assertEquals(0, deliveredCount(state, file.getId()));
      long before = ns.getEditLog().getLastWrittenTxId();
      byte[] corrupt = receipt.clone();
      corrupt[corrupt.length - 1] ^= 1;
      assertThrows(IOException.class, () -> state.commitDeliveredSeal(attempt, corrupt));
      assertThrows(IOException.class, () -> state.commitDeliveredSeal(attempt, grant));
      assertEquals(before, ns.getEditLog().getLastWrittenTxId());
      var credited = state.commitDeliveredSeal(attempt, receipt);
      long commit = ns.getEditLog().getLastWrittenTxId();
      assertTrue(commit > before);
      assertTrue(ns.getEditLog().getSyncTxId() >= commit);
      assertEquals(1, deliveredCount(state, file.getId()));
      assertArrayEquals(credited.toBytes(), state.commitDeliveredSeal(attempt, receipt).toBytes());
      assertEquals(commit, ns.getEditLog().getLastWrittenTxId());
      verifyPublishedDeliveryPersistence(file.getId(), path, data, attempt, receipt);
    }
  }

  private org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand
      sealedCommandForTest(FSNamesystem ns, org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncDeliveryAttempt attempt,
          org.apache.hadoop.hdfs.protocol.DatanodeInfo target) throws IOException {
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    long deadline = Time.now() + 30000;
    var source = attempt.getReservation().getPipelineIntent();
    var read = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.sourceInspectionGrant(source,
        attempt.getAuthorityEpoch(), false), deadline);
    var copy = ns.getDatacenterAsyncNamespace().issueDeliveryPublicationGrant(attempt, deadline);
    var token = keys.generateDatacenterAsyncTransportToken("source-command-test",
        attempt.getTargetIntent(), deadline);
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest
        .create(attempt.getTargetIntent(), token, copy);
    var command = DatacenterAsyncDeliveryCommand.create(
        source, read, target, request, deadline);
    var member = source.getMembers().get(0);
    return command.withDispatchGrant(keys.generateDatacenterAsyncProof(
        DatacenterAsyncProof.sealedDeliveryDispatchGrant(source, attempt.getBlock(),
            attempt.getAuthorityEpoch(), new DatacenterAsyncProof.Target(member.getDatanodeUuid(),
                member.getStorageId()), command.dispatchDigest()), deadline));
  }

  @Test
  public void testCloseDrainsAnotherWorkersGraphCommitOutsideNamespaceLock() throws Exception {
    asyncEditLoggingForTest = false; // Deterministically hold an edit before producer logSync.
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/close-pending-graph";
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(new byte[513]);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      String storage = ns.getBlockManager().getDatanodeManager().getDatanode(uuid)
          .getStorageInfos()[0].getStorageID();
      var entered = new java.util.concurrent.CountDownLatch(1);
      var release = new java.util.concurrent.CountDownLatch(1);
      var worker = new java.util.concurrent.atomic.AtomicReference<Thread>();
      var barriers = new java.util.concurrent.atomic.AtomicInteger();
      var checkingClose = new java.util.concurrent.atomic.AtomicBoolean();
      var log = NameNodeAdapterMockitoUtil.spyOnEditLog(cluster.getNameNode(0));
      assertFalse(log instanceof FSEditLogAsync);
      org.mockito.Mockito.doAnswer(call -> {
        if (Thread.currentThread() == worker.get()) {
          entered.countDown();
          assertTrue(release.await(20, java.util.concurrent.TimeUnit.SECONDS));
        }
        return call.callRealMethod();
      }).when(log).logSync();
      org.mockito.Mockito.doAnswer(call -> {
        if (checkingClose.get()) {
          assertFalse(ns.hasWriteLock(RwLockMode.GLOBAL));
          assertFalse(ns.hasReadLock(RwLockMode.GLOBAL));
          barriers.incrementAndGet();
        }
        return call.callRealMethod();
      }).when(log).logSyncAll();
      var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
      try {
        var producer = executor.submit(() -> {
          worker.set(Thread.currentThread());
          return state.prepareDelivery(file.getId(), block, uuid, storage);
        });
        assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
        assertThrows(IOException.class, state::records, "uncommitted graph must stay inaccessible");
        checkingClose.set(true);
        try {
          assertTrue(ns.completeDatacenterAsyncFile(path, file.getId(),
              fs.getClient().getClientName(), block));
        } finally {
          checkingClose.set(false);
        }
        assertTrue(barriers.get() > 0);
        assertEquals(1, state.records().size());
        assertFalse(file.isUnderConstruction());
        assertEquals(1, file.numBlocks());
        release.countDown();
        producer.get(10, java.util.concurrent.TimeUnit.SECONDS);
      } finally {
        release.countDown();
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testSourceIoFailureFallsBackWithinSamePreparedDelivery() throws Exception {
    start(true, 4, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/io-source-fallback";
      byte[] bytes = new byte[1025];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = (byte) (11 + 41 * i);
      }
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var inode = ns.getFSDirectory().getINode(path).asFile();
      long file = inode.getId();
      var block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      var original = state.records().get(0).getReservation().getPipelineIntent();
      var first = original.getMembers().get(0);
      boolean firstIsPeer = first.getDatanodeUuid().equals(
          cluster.getDataNodes().get(0).getDatanodeUuid());
      var firstFile = firstIsPeer ? peer.localBlockFile(block) : other.localBlockFile(block);
      var secondFile = firstIsPeer ? other.localBlockFile(block) : peer.localBlockFile(block);
      var firstBackup = firstFile.resolveSibling(firstFile.getFileName() + ".io-fallback-backup");
      var secondBackup = secondFile.resolveSibling(
          secondFile.getFileName() + ".io-fallback-backup");
      java.nio.file.Files.move(firstFile, firstBackup);
      try {
        String remoteUuid = cluster.getDataNodes().get(2).getDatanodeUuid();
        var remoteNode = ns.getBlockManager().getDatanodeManager().getDatanode(remoteUuid);
        var attempt = state.prepareDelivery(file, block, remoteUuid,
            remoteNode.getStorageInfos()[0].getStorageID());
        state.dispatchSealedDelivery(attempt, cluster.getConfiguration(0));
        assertEquals(1, deliveredCount(state, file));
        assertTrue(state.preparedDeliveries().isEmpty());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        long tx = ns.getEditLog().getLastWrittenTxId();
        state.dispatchSealedDelivery(attempt, cluster.getConfiguration(0));
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId(),
            "published retry must not add credit");
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
          String uuid = cluster.getDataNodes().get(3).getDatanodeUuid();
          cluster.triggerHeartbeats();
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
            try {
              state.installedFreshWriterBoot(uuid, ns.getEditLog().getActiveQJMWriterEpoch());
              return spare.managedEpoch() > 0;
            } catch (IOException pending) {
              return false;
            }
          }, 50, 10000);
          java.nio.file.Files.move(secondFile, secondBackup);
          try {
            var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
            var repair = state.prepareDelivery(file, block, uuid,
                target.getStorageInfos()[0].getStorageID());
            state.dispatchSealedDelivery(repair, cluster.getConfiguration(0));
            assertEquals(2, deliveredCount(state, file));
            assertTrue(state.preparedDeliveries().isEmpty());
            assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
            assertTrue(ns.getBlockManager().getDatanodeManager()
                .getDatanode(first.getDatanodeUuid()).isAlive());
            assertTrue(ns.getBlockManager().getDatanodeManager()
                .getDatanode(original.getMembers().get(1).getDatanodeUuid()).isAlive());
          } finally {
            java.nio.file.Files.move(secondBackup, secondFile);
          }
        }
      } finally {
        java.nio.file.Files.move(firstBackup, firstFile);
      }
    }
  }

  @Test
  public void testImportedSealedCopiesSendAcrossRestartAndTwoAutomaticRepairHops()
      throws Exception {
    start(true, 5, true, 8192, false, true, false, 2);
    activateNativePool();
    var firstSource = cluster.getDataNodes().get(0);
    var secondSource = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var firstSpare = cluster.getDataNodes().get(3);
    var secondSpare = cluster.getDataNodes().get(4);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondSource, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/imported-sender-two-hops";
      byte[] bytes = new byte[1025];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = (byte) (19 + 37 * i);
      }
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var inode = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      waitDeliveredCopy(state, remoteDn.getDatanodeUuid());
      stopAndNoticeDead(ns, firstSource);
      stopAndNoticeDead(ns, secondSource);
      // Cold restart preserves the copy's old disk owner intent, but changes its boot.
      String remoteUuid = remoteDn.getDatanodeUuid();
      var stopped = stopAndNoticeDead(ns, remoteDn);
      assertTrue(cluster.restartDataNode(stopped));
      // waitActive expects all five configured DNs, including our intentionally dead sources.
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        var node = ns.getBlockManager().getDatanodeManager().getDatanode(remoteUuid);
        return node != null && node.isAlive();
      }, 50, 15000);
      var restarted = cluster.getDataNodes().stream()
          .filter(n -> n.getDatanodeUuid().equals(remoteUuid)).findFirst().orElseThrow();
      try (var imported = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(restarted, pool);
          var primary = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(firstSpare, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> imported.managedEpoch() > 0
            && primary.managedEpoch() > 0, 50, 15000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        waitDeliveredCopy(state, firstSpare.getDatanodeUuid());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(primary.localBlockFile(block)));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        stopAndNoticeDead(ns, restarted);
        // The remote and both original sources are gone. A repaired primary must now send.
        try (var next = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondSpare, pool)) {
          cluster.triggerHeartbeats();
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> next.managedEpoch() > 0,
              50, 10000);
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          waitDeliveredCopy(state, secondSpare.getDatanodeUuid());
          assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(next.localBlockFile(block)));
          assertTrue(next.localState(block).isFinalized());
          assertTrue(state.preparedDeliveries().isEmpty());
          assertEquals(3, deliveredCount(state, inode.getId()));
          org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
          stopAndNoticeDead(ns, firstSpare);
          assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
              new org.apache.hadoop.fs.Path(path)));
          assertTrue(next.localState(block).isFinalized());
        }
      }
    }
  }

  private void waitDeliveredCopy(DatacenterAsyncNamespace state, String uuid) throws Exception {
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
      try {
        return FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(state.records().get(0)
            .toBytes()).getDeliveredList().stream().anyMatch(r -> r.getDatanodeUuid().equals(uuid));
      } catch (IOException pending) {
        return false;
      }
    }, 50, 30000);
  }

  private MiniDFSCluster.DataNodeProperties stopAndNoticeDead(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.datanode.DataNode node) throws Exception {
    String address = ns.getBlockManager().getDatanodeManager()
        .getDatanode(node.getDatanodeUuid()).getXferAddr();
    int index = cluster.getDataNodes().indexOf(node);
    assertTrue(index >= 0);
    var stopped = cluster.stopDataNode(index);
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
        cluster.getNameNode(0), address);
    return stopped;
  }

  @Test
  public void testAutomaticPrimaryRepairSelectsMissingRackAndIgnoresReportLag() throws Exception {
    start(true, 5, true, 8192, false, true, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/automatic-primary-repair";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 83);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      long id = file.getId();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          return deliveredCount(state, id) == 1;
        } catch (IOException pending) {
          return false;
        }
      }, 50, 15000);
      try (var wrong = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool);
          var right = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
              cluster.getDataNodes().get(4), pool)) {
        String rightUuid = cluster.getDataNodes().get(4).getDatanodeUuid();
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            state.installedFreshWriterBoot(rightUuid, ns.getEditLog().getActiveQJMWriterEpoch());
            return wrong.managedEpoch() > 0 && right.managedEpoch() > 0;
          } catch (IOException pending) {
            return false;
          }
        }, 50, 10000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var lost = ns.getBlockManager().getDatanodeManager()
            .getDatanode(cluster.getDataNodes().get(1).getDatanodeUuid());
        markInventoryStale(ns, lost);
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery(),
            "report lag alone must not create a repair job");
        String lostAddress = lost.getXferAddr();
        cluster.stopDataNode(1);
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), lostAddress);
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(state.records().get(0)
                .toBytes()).getDeliveredList().stream()
                .anyMatch(r -> r.getDatanodeUuid().equals(rightUuid));
          } catch (IOException pending) {
            return false;
          }
        }, 50, 20000);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(right.localBlockFile(block)));
        assertThrows(IOException.class, () -> wrong.localBlockFile(block));
        assertTrue(state.preparedDeliveries().isEmpty());
        assertEquals(2, deliveredCount(state, id));
        markInventoryStale(ns, ns.getBlockManager().getDatanodeManager().getDatanode(rightUuid));
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery(),
            "a credited holder with a delayed report must suppress duplicate work");
        ns.readLock(RwLockMode.GLOBAL);
        try {
          var bm = ns.getBlockManager();
          assertTrue(state.records().get(0).pendingBytes(bm::getDatacenterAsyncReplicaLocation) > 0,
              "optimistic planning must not clear physical backlog debt");
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "testPlanningIsNotCredit");
        }
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, file.getLastBlock(), true);
        assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path(path)));
      }
    }
  }

  private void markInventoryStale(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor node) {
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      for (var storage : node.getStorageInfos()) {
        storage.setBlockContentsStale(true);
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testRepairReportLag");
    }
  }

  @Test
  public void testAutomaticReclamationResumesPartialPairAcrossDnRestartAndHa() throws Exception {
    automaticReclamationForTest = true;
    reclamationRpcForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      createAutomaticRetirementFile("/automatic-reclamation", (byte) 50);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      assertTrue(ns.isAsyncReclamationMonitorRunning());
      assertFalse(ns.isAsyncRetirementMonitorRunning());
      assertFalse(cluster.getNamesystem(1).isAsyncReclamationMonitorRunning());
      var file = ns.getFSDirectory().getINode("/automatic-reclamation").asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy("/automatic-reclamation");
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        quarantineRpc(uuid, state.prepareRetirementCommand(origin));
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(reservation, cluster.getConfiguration(0)),
            origin.digest());
        var directory = extra.retiredPairDirectory(block);
        try (var hook = DatacenterAsyncAuthorityTestPeer.failReclamationAt(
            "afterReclamationDataDelete")) {
          state.dispatchAndFinishRetirement(recovery, cluster.getConfiguration(0));
          org.apache.hadoop.test.GenericTestUtils.waitFor(() ->
              !java.nio.file.Files.exists(directory.resolve("data")), 50, 15000);
          assertTrue(java.nio.file.Files.exists(directory.resolve("meta")));
          assertTrue(state.reclaimedRetirements().isEmpty());
          assertEquals(1, state.pendingReclamations());
          var cursor = new DatacenterAsyncNamespace.ReclamationCursor();
          org.junit.jupiter.api.Assertions.assertNull(state.nextReclamation(cursor, 1, 1,
              operation -> true));
          org.junit.jupiter.api.Assertions.assertNull(state.nextReclamation(cursor, 1, 0,
              operation -> false));
          assertEquals(1, state.pendingReclamations());
          assertTrue(cluster.restartDataNode(3));
          cluster.waitActive();
          awaitStatusAuthority(ns);
          cluster.rollEditLogAndTail(0);
          cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
          assertEquals(1, cluster.getNamesystem(1).getDatacenterAsyncNamespace()
              .pendingReclamations());
          cluster.transitionToStandby(0);
          assertFalse(ns.isAsyncReclamationMonitorRunning());
          cluster.transitionToActive(1);
          awaitStatusAuthority(cluster.getNamesystem(1));
          assertTrue(cluster.getNamesystem(1).isAsyncReclamationMonitorRunning());
        }
        var active = cluster.getNamesystem(1);
        var current = active.getDatacenterAsyncNamespace();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return current.reclaimedRetirements().size() == 1;
          } catch (IOException pending) {
            return false;
          }
        }, 50, 20000);
        assertEquals(0, current.pendingReclamations());
        assertReclamationResourceMetrics(active, cluster.getDataNodes().get(3));
        assertFalse(java.nio.file.Files.exists(directory.resolve("data")));
        assertFalse(java.nio.file.Files.exists(directory.resolve("meta")));
        assertTrue(current.isRetiredReplica(block, uuid));
        long tx = current.committedSnapshot().mutationTxId();
        assertFalse(current.reclaimedRetirements().isEmpty());
        assertEquals(tx, current.committedSnapshot().mutationTxId());
        checkpointAndRestartAbortNode(1);
        var loaded = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
        assertEquals(0, loaded.pendingReclamations());
        assertEquals(1, loaded.reclaimedRetirements().size());
        byte[] expected = new byte[1025];
        java.util.Arrays.fill(expected, (byte) 50);
        assertArrayEquals(expected, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path("/automatic-reclamation")));
      }
    }
  }

  private void assertReclamationResourceMetrics(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.datanode.DataNode dn) throws Exception {
    var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
    var nn = mapper.readTree(ns.collectDatacenterAsyncReclamation());
    assertTrue(nn.get("committed").asBoolean());
    assertEquals(0, nn.get("pendingJobs").asInt());
    assertEquals(1, nn.get("confirmedCompletions").asInt());
    assertTrue(nn.get("workerRunning").asBoolean());
    var node = mapper.readTree(dn.getDatacenterAsyncRetirementResources());
    assertEquals(0, node.get("activeRpcs").asInt());
    assertEquals(1, node.get("maxConcurrentRpcs").asInt());
    assertTrue(node.get("readBytes").asLong() > 0); // Target counter restarted with its DN.
    var survivor = mapper.readTree(cluster.getDataNodes().get(0)
        .getDatacenterAsyncRetirementResources());
    assertTrue(survivor.get("readBytes").asLong() > 1025);
    assertEquals(16777216, node.get("readBytesPerSecond").asLong());
    assertTrue(node.get("throttleWaitNanos").asLong() > 0);
    var mbeans = java.lang.management.ManagementFactory.getPlatformMBeanServer();
    var names = mbeans.queryNames(new javax.management.ObjectName(
        "Hadoop:service=NameNode,name=NameNodeInfo*"), null);
    assertFalse(names.isEmpty());
    for (var name : names) {
      var value = mapper.readTree((String) mbeans.getAttribute(name,
          "DatacenterAsyncReclamation"));
      assertTrue(value.has("committed"));
    }
  }

  @Test
  public void testReclaimedCompletionSurvivesJournalImageAndHaWithoutRepeatingRpc()
      throws Exception {
    reclamationRpcForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/reclaimed-completion");
      createAutomaticRetirementFile(path.toString(), (byte) 49);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy(path.toString());
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        assertThrows(IOException.class, () -> fs.delete(path, false));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        quarantineRpc(uuid, state.prepareRetirementCommand(origin));
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(reservation, cluster.getConfiguration(0)),
            origin.digest());
        var finish = state.dispatchAndFinishRetirement(recovery, cluster.getConfiguration(0));
        var conf = cluster.getConfiguration(0);
        String flag = "dfs.namenode.datacenter.async.retirement.reclamation.enabled";
        assertThrows(IOException.class, () -> state.dispatchReclamation(finish, conf));
        conf.setBoolean(flag, true);
        try (var hook = DatacenterAsyncAuthorityTestPeer.failReclamationAt(
            "afterReclamationDataDelete")) {
          assertThrows(IOException.class, () -> state.dispatchReclamation(finish, conf));
        }
        assertTrue(state.reclaimedRetirements().isEmpty());
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        var request = reclamationRequestForTest(ns, finish);
        byte[] receipt = reclamationRpc(uuid, request); // Simulate loss before NN commit.
        var blocked = assertThrows(IOException.class, () -> fs.delete(path, false));
        assertTrue(blocked.getMessage().contains("requires committed retirement reclamation"));
        assertTrue(fs.exists(path));
        assertTrue(state.isRetiredReplica(block, uuid));
        byte[] forged = receipt.clone();
        forged[forged.length - 1] ^= 1;
        assertThrows(IOException.class, () -> state.completeReclamation(finish, request, forged));
        assertThrows(IOException.class, () -> state.completeReclamation(finish, request,
            finish.getReceipt())); // Quarantine21 is not reclaimed27.
        var done = withAbortJournalBarrier(ns,
            () -> state.dispatchReclamation(finish, conf), () -> {
              assertThrows(IOException.class, state::reclaimedRetirements);
              assertThrows(IOException.class, () -> state.dispatchReclamation(finish, conf));
              assertThrows(IOException.class, () -> state.completeReclamation(finish, null, null));
              return null;
            });
        assertReclaimedCodecAndImage(ns, done);
        target.getConf().setBoolean(
            "dfs.datanode.datacenter.async.retirement.reclamation.enabled", false);
        cluster.getDataNodes().get(3).getConf().setBoolean(
            "dfs.datanode.datacenter.async.retirement.reclamation.enabled", false);
        conf.setBoolean(flag, false);
        long tx = state.committedSnapshot().mutationTxId();
        assertArrayEquals(done.toBytes(), state.dispatchReclamation(finish, conf).toBytes());
        assertArrayEquals(done.toBytes(), state.completeReclamation(finish, null, null).toBytes());
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        assertTrue(fs.delete(path, false));
        assertFalse(fs.exists(path));
        assertTrue(state.records().isEmpty());
        assertTrue(state.isRetiredReplica(block, uuid));
        assertTrue(state.hasCommittedBlockRelease(file.getId(), block));
        cluster.rollEditLogAndTail(0);
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        assertArrayEquals(done.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
            .reclaimedRetirements().get(0).toBytes());
        fs.close();
        fs = null;
        cluster.restartNameNode(0); // Journal replay before any completion checkpoint.
        cluster.transitionToActive(0);
        var replayed = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
        assertTrue(replayed.records().isEmpty());
        assertTrue(replayed.isRetiredReplica(block, uuid));
        assertArrayEquals(done.toBytes(), replayed.reclaimedRetirements().get(0).toBytes());
        assertArrayEquals(done.toBytes(), replayed.dispatchReclamation(finish,
            cluster.getConfiguration(0)).toBytes());
        fs = cluster.getFileSystem(0);
        checkpointAndRestartAbortNode(0);
        var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
        assertFalse(fs.exists(path));
        assertTrue(loaded.records().isEmpty());
        assertTrue(loaded.isRetiredReplica(block, uuid));
        assertTrue(loaded.hasCommittedBlockRelease(file.getId(), block));
        assertArrayEquals(done.toBytes(), loaded.reclaimedRetirements().get(0).toBytes());
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
        assertArrayEquals(done.toBytes(), active.dispatchReclamation(finish,
            cluster.getConfiguration(1)).toBytes());
        assertTrue(active.isRetiredReplica(block, uuid));
        assertTrue(active.hasCommittedBlockRelease(file.getId(), block));
        assertFalse(java.nio.file.Files.exists(extra.retiredPairDirectory(block).resolve("data")));
      }
    }
  }

  private void assertReclaimedCodecAndImage(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReclaimed done)
      throws Exception {
    assertArrayEquals(done.toBytes(), org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncRetirementReclaimed.fromBytes(done.toBytes()).toBytes());
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncRetirementReclaimed.fromBytes(java.util.Arrays.copyOf(done.toBytes(),
            done.toBytes().length + 1)));
    var event = DatacenterAsyncEditLogOp.retirementReclaimed(done);
    var encoded = new java.io.ByteArrayOutputStream();
    event.writeFields(new java.io.DataOutputStream(encoded), -71);
    assertEquals(17, encoded.toByteArray()[0]);
    var copy = new DatacenterAsyncEditLogOp();
    copy.readFields(new java.io.DataInputStream(new java.io.ByteArrayInputStream(
        encoded.toByteArray())), -71);
    assertArrayEquals(done.toBytes(), copy.retirementReclaimed().toBytes());
    var image = new java.io.ByteArrayOutputStream();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.getDatacenterAsyncNamespace().saveImage(image, -71);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "testReclaimedImage");
    }
    byte[] bytes = image.toByteArray();
    assertEquals(9, java.nio.ByteBuffer.wrap(bytes).getInt(4));
    var loaded = new DatacenterAsyncNamespace(ns);
    loaded.loadImage(new java.io.ByteArrayInputStream(bytes), -71);
    assertArrayEquals(done.toBytes(), loaded.reclaimedRetirements().get(0).toBytes());
    byte[] legacy = bytes.clone();
    java.nio.ByteBuffer.wrap(legacy).putInt(4, 8);
    assertThrows(IOException.class, () -> new DatacenterAsyncNamespace(ns).loadImage(
        new java.io.ByteArrayInputStream(legacy), -71));
    var duplicate = new java.io.ByteArrayOutputStream();
    duplicate.write(bytes);
    duplicate.write(encoded.toByteArray());
    byte[] bad = duplicate.toByteArray();
    var header = java.nio.ByteBuffer.wrap(bad);
    header.putInt(8, header.getInt(8) + 1);
    assertThrows(IOException.class, () -> new DatacenterAsyncNamespace(ns).loadImage(
        new java.io.ByteArrayInputStream(bad), -71));
  }

  @Test
  public void testReclamationRpcUsesDedicatedAuthorityAndResumesAfterRestart() throws Exception {
    replicaUsageForTest = true;
    reclamationRpcForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      createAutomaticRetirementFile("/reclamation-rpc", (byte) 45);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var file = ns.getFSDirectory().getINode("/reclamation-rpc").asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy("/reclamation-rpc");
        var raw = extra.localBlockFile(block);
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        var old20 = state.prepareRetirementCommand(origin);
        quarantineRpc(uuid, old20);
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(reservation, cluster.getConfiguration(0)),
            origin.digest());
        var finish = state.dispatchAndFinishRetirement(recovery, cluster.getConfiguration(0));
        var directory = extra.retiredPairDirectory(block);
        var marker = directory.getParent().getParent().resolve("blk_" + block.getBlockId()
            + ".retirement");
        byte[] markerBytes = java.nio.file.Files.readAllBytes(marker);
        assertThrows(IOException.class, () -> state.prepareReclamationCommand(finish,
            java.util.List.of()));
        var evidence = state.attestReclamationSurvivors(finish, cluster.getConfiguration(0));
        assertThrows(IOException.class, () -> state.prepareReclamationCommand(finish,
            java.util.List.of(evidence.get(0), evidence.get(0))));
        var unavailable = ns.getBlockManager().getDatanodeManager().getDatanode(
            evidence.get(0).getInspection().getIntent().getMembers().get(0).getDatanodeUuid());
        markInventoryStale(ns, unavailable);
        assertThrows(IOException.class, () -> state.prepareReclamationCommand(finish, evidence));
        cluster.triggerBlockReports();
        var request = reclamationRequestForTest(ns, finish);
        assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256")
            .digest(finish.toBytes()), request.getCommand().getAuthorizationDigest());
        String flag = "dfs.datanode.datacenter.async.retirement.reclamation.enabled";
        target.getConf().setBoolean(flag, false);
        assertThrows(IOException.class, () -> reclamationRpc(uuid, request));
        target.getConf().setBoolean(flag, true);
        assertThrows(IOException.class, () -> reclamationRpc(uuid, old20));
        assertThrows(IOException.class, () -> reclamationRpc(uuid,
            cancellationRequestForTest(ns, request.getCommand())));
        byte[] forged = request.getGrant();
        forged[forged.length - 1] ^= 1;
        assertThrows(IOException.class, () -> reclamationRpc(uuid,
            new DatacenterAsyncRetirementCommand.Request(request.getCommand(), forged)));
        byte[] expected = new byte[1025];
        java.util.Arrays.fill(expected, (byte) 45);
        java.nio.file.Files.write(directory.resolve("data"), new byte[1025]);
        assertThrows(IOException.class, () -> reclamationRpc(uuid, request));
        assertTrue(java.nio.file.Files.exists(directory.resolve("meta")));
        java.nio.file.Files.write(directory.resolve("data"), expected); // Restore test corruption.
        try (var hook = DatacenterAsyncAuthorityTestPeer.failReclamationAt(
            "afterReclamationDataDelete")) {
          var failed = assertThrows(IOException.class, () -> reclamationRpc(uuid, request));
          assertTrue(failed.getMessage().contains("Injected reclamation"));
        }
        assertFalse(java.nio.file.Files.exists(directory.resolve("data")));
        assertTrue(java.nio.file.Files.exists(directory.resolve("meta")));
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        assertThrows(IOException.class, () -> reclamationRpc(uuid, request)); // Old boot.
        var fresh = reclamationRequestForTest(ns, finish);
        for (String point : new String[]{"afterReclamationMetaDelete", "beforeReclamationComplete",
            "afterReclamationComplete"}) {
          try (var hook = DatacenterAsyncAuthorityTestPeer.failReclamationAt(point)) {
            var failed = assertThrows(IOException.class, () -> reclamationRpc(uuid, fresh));
            assertTrue(failed.getMessage().contains("Injected reclamation"));
          }
        }
        byte[] receipt = reclamationRpc(uuid, fresh);
        var verified = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            receipt, DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIMED_RECEIPT);
        verified.requireRetirementReclamation(fresh.getCommand());
        var parent = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            fresh.getGrant(), DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT);
        assertTrue(verified.getExpiresAt() <= parent.getExpiresAt());
        assertEquals(0, cluster.getDataNodes().get(3).getFSDataset().getDfsUsed(),
            "Receipt27 must follow strict replica-cache recomputation, without a test refresh");
        assertEquals(0, refreshRetiredUsage(cluster.getDataNodes().get(3)));
        reclamationRpc(uuid, fresh); // COMPLETE retry cannot apply a second decrement.
        assertEquals(0, refreshRetiredUsage(cluster.getDataNodes().get(3)));
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        assertFalse(java.nio.file.Files.exists(directory.resolve("data")));
        assertFalse(java.nio.file.Files.exists(directory.resolve("meta")));
        assertThrows(IOException.class, () -> quarantineRpc(uuid, old20));
        java.nio.file.Files.write(raw, expected); // Explicit unexpected native duplicate fixture.
        assertThrows(IOException.class, () -> reclamationRpc(uuid, fresh));
        assertTrue(java.nio.file.Files.exists(raw));
        java.nio.file.Files.delete(raw); // Remove only the fixture duplicate.
        byte[] otherFinish = fresh.getCommand().getAuthorizationDigest();
        otherFinish[0] ^= 1;
        var wrong = new DatacenterAsyncRetirementCommand(fresh.getCommand().getTarget(),
            otherFinish, 1, fresh.getCommand().getTargetFingerprint());
        assertThrows(IOException.class, () -> reclamationRpc(uuid,
            signReclamationForTest(ns, wrong)));
        assertTrue(state.isRetiredReplica(block, uuid));
        assertTrue(state.preparedRetirements().isEmpty());
        try (var in = fs.open(new org.apache.hadoop.fs.Path("/reclamation-rpc"))) {
          byte[] actual = new byte[expected.length];
          in.readFully(actual);
          assertArrayEquals(expected, actual);
        }
      }
    }
  }

  /** Production NN issuance, including fresh physical survivor RPCs after FINISH. */
  private DatacenterAsyncRetirementCommand.Request reclamationRequestForTest(FSNamesystem ns,
      DatacenterAsyncRetirementFinish finish) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    return state.prepareReclamationCommand(finish,
        state.attestReclamationSurvivors(finish, cluster.getConfiguration(0)));
  }

  private DatacenterAsyncRetirementCommand.Request signReclamationForTest(FSNamesystem ns,
      DatacenterAsyncRetirementCommand command) throws IOException {
    return new DatacenterAsyncRetirementCommand.Request(command,
        ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
            DatacenterAsyncProof.retirementReclaimGrant(command),
            org.apache.hadoop.util.Time.now() + 20000));
  }

  private byte[] reclamationRpc(String uuid, DatacenterAsyncRetirementCommand.Request request)
      throws IOException {
    var node = cluster.getNamesystem(0).getBlockManager().getDatanodeManager().getDatanode(uuid);
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false)) {
      return rpc.reclaimDatacenterAsyncRetirement(request.toBytes());
    }
  }

  @Test
  public void testRetiredUsageSurvivesPartialMoveRestartAndRepeatedPurge() throws Exception {
    replicaUsageForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      createAutomaticRetirementFile("/retirement-usage", (byte) 44);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var file = ns.getFSDirectory().getINode("/retirement-usage").asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy("/retirement-usage");
        var raw = extra.localBlockFile(block);
        var meta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
            .getMetaName(block.getBlockName(), block.getGenerationStamp()));
        long metaLength = java.nio.file.Files.size(meta);
        long total = java.nio.file.Files.size(raw) + metaLength;
        assertEquals(total, refreshRetiredUsage(target));
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        var request = state.prepareRetirementCommand(origin);
        for (String phase : new String[]{"afterMarker", "afterDataMove", "afterMetaMove"}) {
          interruptQuarantine(uuid, request, phase);
          assertEquals(total, refreshRetiredUsage(target), phase);
        }
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try (var hook = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.pauseRetirementAt("afterDataMove", entered,
                release)) {
          var moving = executor.submit(() -> quarantineRpc(uuid, request));
          assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
          var usage = executor.submit(() -> refreshRetiredUsage(target));
          assertThrows(java.util.concurrent.TimeoutException.class,
              () -> usage.get(200, java.util.concurrent.TimeUnit.MILLISECONDS));
          release.countDown();
          moving.get(10, java.util.concurrent.TimeUnit.SECONDS);
          assertEquals(total, usage.get(10, java.util.concurrent.TimeUnit.SECONDS).longValue());
        } finally {
          release.countDown();
          executor.shutdownNow();
        }
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(reservation, cluster.getConfiguration(0)),
            origin.digest());
        var finish = state.dispatchAndFinishRetirement(recovery, cluster.getConfiguration(0));
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        var restarted = cluster.getDataNodes().get(3);
        assertEquals(total, refreshRetiredUsage(restarted));
        var plan = DatacenterAsyncAuthorityTestPeer.prepareReclamationForAccountingTest(restarted,
            pool, block, java.security.MessageDigest.getInstance("SHA-256")
                .digest(finish.toBytes()));
        assertThrows(IOException.class, () -> DatacenterAsyncAuthorityTestPeer
            .reclaimForAccountingTest(restarted, pool, plan, "afterReclamationDataDelete"));
        assertEquals(metaLength, refreshRetiredUsage(restarted));
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        var again = cluster.getDataNodes().get(3);
        assertEquals(metaLength, refreshRetiredUsage(again));
        DatacenterAsyncAuthorityTestPeer.reclaimForAccountingTest(again, pool, plan, "none");
        assertEquals(0, refreshRetiredUsage(again));
        DatacenterAsyncAuthorityTestPeer.reclaimForAccountingTest(again, pool, plan, "none");
        assertEquals(0, refreshRetiredUsage(again)); // No second decrement after retry/restart.
        byte[] expected = new byte[1025];
        java.util.Arrays.fill(expected, (byte) 44);
        try (var in = fs.open(new org.apache.hadoop.fs.Path("/retirement-usage"))) {
          byte[] actual = new byte[expected.length];
          in.readFully(actual);
          assertArrayEquals(expected, actual);
        }
      }
    }
  }

  private long refreshRetiredUsage(org.apache.hadoop.hdfs.server.datanode.DataNode node)
      throws IOException {
    return org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.refreshReplicaUsage(node, pool);
  }

  @Test
  public void testRetirementPassDiscardsUnapprovedReservationAfterSurvivorLoss()
      throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/obsolete-retirement";
      createAutomaticRetirementFile(path, (byte) 44);
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        var ns = cluster.getNamesystem(0);
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy(path);
        var state = ns.getDatacenterAsyncNamespace();
        var file = ns.getFSDirectory().getINode(path).asFile();
        var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        String targetUuid = cluster.getDataNodes().get(3).getDatanodeUuid();
        var candidate = state.planExcessCandidate(file.getId(), block, targetUuid);
        var reservation = state.prepareRetirement(candidate);
        var evidence = state.attestRetirement(reservation, cluster.getConfiguration(0));
        byte[] data = extra.readNativeBlock(block);
        var survivor = ns.getBlockManager().getDatanodeManager()
            .getDatanode(cluster.getDataNodes().get(1).getDatanodeUuid());
        cluster.stopDataNode(1);
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), survivor.getXferAddr());
        assertTrue(state.runRetirementPass(new DatacenterAsyncNamespace.RetirementCursor(), 1,
            cluster.getConfiguration(0)));
        assertTrue(state.preparedRetirements().isEmpty());
        assertTrue(state.retirementAuthorizations().isEmpty());
        assertFalse(ns.isDatacenterAsyncRetiredReplica(block, targetUuid));
        assertArrayEquals(data, extra.readNativeBlock(block));
        assertThrows(IOException.class,
            () -> state.authorizeRetirement(reservation, evidence, new byte[32]));
        cluster.rollEditLogAndTail(0);
        var standby = cluster.getNamesystem(1);
        standby.getEditLogTailer().doTailEdits();
        assertTrue(standby.getDatacenterAsyncNamespace().preparedRetirements().isEmpty());
        var image = new java.io.ByteArrayOutputStream();
        int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
        state.saveImage(image, layout);
        var loaded = new DatacenterAsyncNamespace(ns);
        loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
        assertTrue(loaded.preparedRetirements().isEmpty());
      }
    }
  }

  @Test
  public void testRetirementPassResumesExplicitAbortWithoutClaimingDataHealth() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2); // Background worker stays OFF.
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      createAutomaticRetirementFile("/automatic-abort", (byte) 43);
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        var ns = cluster.getNamesystem(0);
        awaitStatusAuthority(ns);
        addAutomaticRetirementCopy("/automatic-abort");
        var state = ns.getDatacenterAsyncNamespace();
        var file = ns.getFSDirectory().getINode("/automatic-abort").asFile();
        var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            cluster.getDataNodes().get(3).getDatanodeUuid()));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        state.prepareRetirementAbort(origin, origin.digest());
        var raw = extra.localBlockFile(block);
        byte[] original = java.nio.file.Files.readAllBytes(raw);
        byte[] damaged = original.clone();
        damaged[0] ^= 1;
        java.nio.file.Files.write(raw, damaged); // Explicit local fixture corruption.
        try {
          assertThrows(IOException.class, () -> state.retirementStatus(origin,
              cluster.getConfiguration(0))); // Positive control: DATA is not healthy.
          assertTrue(state.runRetirementPass(new DatacenterAsyncNamespace.RetirementCursor(), 1,
              cluster.getConfiguration(0)));
          assertEquals(1, state.retirementAborts().size());
          assertTrue(state.preparedRetirements().isEmpty());
          assertFalse(ns.isDatacenterAsyncRetiredReplica(block,
              cluster.getDataNodes().get(3).getDatanodeUuid()));
          assertArrayEquals(damaged, java.nio.file.Files.readAllBytes(raw)); // No repair claim.
        } finally {
          java.nio.file.Files.write(raw, original);
        }
      }
    }
  }

  @Test
  public void testAutomaticRetirementFinishesAndResumesPartialPairAfterHa() throws Exception {
    automaticRetirementForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      createAutomaticRetirementFile("/automatic-retirement-first", (byte) 41);
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        awaitStatusAuthority(cluster.getNamesystem(0));
        var ns = cluster.getNamesystem(0);
        assertTrue(ns.isAsyncRetirementMonitorRunning());
        addAutomaticRetirementCopy("/automatic-retirement-first");
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return ns.getDatacenterAsyncNamespace().retirementFinishes().size() == 1;
          } catch (IOException pending) {
            return false;
          }
        }, 50, 20000);
        var first = ns.getDatacenterAsyncNamespace().retirementFinishes().get(0);
        var block = first.getRecovery().getOrigin().getReservation().getSource().getIdentity()
            .getBlock();
        String uuid = first.getRecovery().getOrigin().getReservation().getMembers().get(0)
            .getDatanodeUuid();
        var selected = cluster.getDataNodes().get(1).getDatanodeUuid().equals(uuid) ? other : extra;
        byte[] expected = new byte[1025];
        java.util.Arrays.fill(expected, (byte) 41);
        assertArrayEquals(expected, java.nio.file.Files.readAllBytes(
            selected.retiredPairDirectory(block).resolve("data")));
        try (var hook = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.failRetirementAt("afterMarker")) {
          createAutomaticRetirementFile("/automatic-retirement-ha", (byte) 42);
          addAutomaticRetirementCopy("/automatic-retirement-ha");
          var pendingHead = new java.util.concurrent.atomic.AtomicReference<
              org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReservation>();
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
            try {
              if (ns.getDatacenterAsyncNamespace().retirementRecoveries().size() == 1) {
                pendingHead.set(ns.getDatacenterAsyncNamespace().preparedRetirements().get(0));
                return true;
              }
              return false;
            } catch (IOException pending) {
              return false;
            }
          }, 50, 20000);
          var pending = pendingHead.get();
          String retired = pending.getMembers().get(0).getDatanodeUuid();
          int index = -1;
          for (int i = 0; i < cluster.getDataNodes().size(); i++) {
            if (cluster.getDataNodes().get(i).getDatanodeUuid().equals(retired)) {
              index = i;
              break;
            }
          }
          assertTrue(index >= 0);
          assertTrue(cluster.restartDataNode(index));
          cluster.waitActive();
          awaitStatusAuthority(ns);
          cluster.transitionToStandby(0);
          cluster.transitionToActive(1);
          var active = cluster.getNamesystem(1);
          awaitStatusAuthority(active);
          org.apache.hadoop.test.GenericTestUtils.waitFor(
              () -> !ns.isAsyncRetirementMonitorRunning()
                  && active.isAsyncRetirementMonitorRunning(), 50, 10000);
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
            try {
              return active.getDatacenterAsyncNamespace().preparedRetirements().size() == 1;
            } catch (IOException pendingCommit) {
              return false;
            }
          }, 50, 10000);
        }
        var active = cluster.getNamesystem(1);
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return active.getDatacenterAsyncNamespace().retirementFinishes().size() == 2
                && active.getDatacenterAsyncNamespace().preparedRetirements().isEmpty();
          } catch (IOException pending) {
            return false;
          }
        }, 50, 20000);
        var state = active.getDatacenterAsyncNamespace();
        long tx = state.committedSnapshot().mutationTxId();
        assertFalse(state.runRetirementPass(new DatacenterAsyncNamespace.RetirementCursor(), 1,
            cluster.getConfiguration(1)));
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        fs.close();
        fs = cluster.getFileSystem(1);
        java.util.Arrays.fill(expected, (byte) 42);
        try (var in = fs.open(new org.apache.hadoop.fs.Path("/automatic-retirement-ha"))) {
          byte[] actual = new byte[expected.length];
          in.readFully(actual);
          assertArrayEquals(expected, actual);
        }
      }
    }
  }

  private void createAutomaticRetirementFile(String path, byte value) throws Exception {
    var ns = cluster.getNamesystem(0);
    var spare = ns.getBlockManager().getDatanodeManager()
        .getDatanode(cluster.getDataNodes().get(3).getDatanodeUuid());
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      spare.startDecommission(); // Keep the spare out of the initial writer pipeline.
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "automaticRetirementWriterFixture");
    }
    try {
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, value);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
    } finally {
      ns.writeLock(RwLockMode.GLOBAL);
      try {
        spare.stopDecommission();
      } finally {
        ns.writeUnlock(RwLockMode.GLOBAL, "automaticRetirementWriterRestore");
      }
    }
    var file = ns.getFSDirectory().getINode(path).asFile();
    deliverForStatus(ns, file.getId(),
        new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock())), 2);
  }

  private void addAutomaticRetirementCopy(String path) throws Exception {
    var ns = cluster.getNamesystem(0);
    var file = ns.getFSDirectory().getINode(path).asFile();
    deliverForStatus(ns, file.getId(),
        new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock())), 3);
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
  }

  @Test
  public void testPersistedAbortIntentAndCompletionSurviveRestartAndFailover() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/persisted-abort";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 57);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> extra.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        var old20 = state.prepareRetirementCommand(origin);
        var intent = withAbortJournalBarrier(ns,
            () -> state.prepareRetirementAbort(origin, origin.digest()), () -> {
              assertThrows(IOException.class, state::retirementAbortIntents);
              var provisional = new DatacenterAsyncRetirementAbortIntent(origin, 1,
                  origin.digest(), old20.getCommand().getTarget());
              var queued = assertThrows(IOException.class,
                  () -> state.prepareRetirementCancellationCommand(provisional));
              assertTrue(queued.getMessage().contains("not yet synced"));
              return null;
            });
        assertArrayEquals(intent.toBytes(), DatacenterAsyncRetirementAbortIntent.fromBytes(
            intent.toBytes()).toBytes());
        assertThrows(IOException.class, () -> DatacenterAsyncRetirementAbortIntent.fromBytes(
            java.util.Arrays.copyOf(intent.toBytes(), intent.toBytes().length + 1)));
        long tx = state.committedSnapshot().mutationTxId();
        assertArrayEquals(intent.toBytes(), state.prepareRetirementAbort(origin, intent.digest())
            .toBytes());
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        assertThrows(IOException.class, () -> state.prepareRetirementAbort(origin, new byte[32]));
        assertThrows(IOException.class, () -> state.prepareRetirementCommand(origin));
        assertThrows(IOException.class, () -> state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), origin.digest()));
        var request = state.prepareRetirementCancellationCommand(intent);
        byte[] first25 = cancellationRpc(uuid, request); // Simulate loss before NN admission.
        assertEquals(1, state.preparedRetirements().size());
        assertTrue(state.retirementAborts().isEmpty());
        assertThrows(IOException.class, () -> quarantineRpc(uuid, old20));
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        checkpointAndRestartAbortNode(0);
        var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
        assertArrayEquals(intent.toBytes(), loaded.retirementAbortIntents().get(0).toBytes());
        assertThrows(IOException.class, () -> loaded.prepareRetirementCancellationCommand(intent));
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        var current = active.getDatacenterAsyncNamespace();
        var refreshed = current.prepareRetirementAbort(origin, intent.digest());
        assertEquals(2, refreshed.getRevision());
        assertTrue(refreshed.getEpoch() > intent.getEpoch());
        assertThrows(IOException.class, () -> current.prepareRetirementCancellationCommand(intent));
        assertThrows(IOException.class, () -> current.abortRetirement(intent, request, first25));
        var freshRequest = current.prepareRetirementCancellationCommand(refreshed);
        assertThrows(IOException.class, () -> current.abortRetirement(refreshed, freshRequest,
            first25));
        var done = withAbortJournalBarrier(active,
            () -> current.dispatchAndAbortRetirement(refreshed, cluster.getConfiguration(1)),
            () -> {
              assertThrows(IOException.class, current::retirementAborts);
              assertThrows(IOException.class, current::preparedRetirements);
              return null;
            });
        assertArrayEquals(done.toBytes(), DatacenterAsyncRetirementAbort.fromBytes(done.toBytes())
            .toBytes());
        assertThrows(IOException.class, () -> DatacenterAsyncRetirementAbort.fromBytes(
            java.util.Arrays.copyOf(done.toBytes(), 12)));
        done.getReceipt()[0] ^= 1;
        assertFalse(active.isDatacenterAsyncRetiredReplica(block, uuid));
        assertTrue(current.preparedRetirements().isEmpty());
        assertTrue(current.retirementAbortIntents().isEmpty());
        assertTrue(current.retirementAuthorizations().isEmpty());
        assertEquals(1, current.retirementAborts().size());
        assertThrows(IOException.class, () -> current.prepareRetirementCommand(origin));
        // A new operation on the same readable copy may coexist with historical ABORT in image8.
        var next = current.prepareRetirement(
            current.planExcessCandidate(file.getId(), block, uuid));
        assertFalse(next.getOperationId().equals(reservation.getOperationId()));
        checkpointAndRestartAbortNode(1);
        var after = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
        assertArrayEquals(done.toBytes(), after.retirementAborts().get(0).toBytes());
        assertEquals(1, after.preparedRetirements().size());
        tx = after.committedSnapshot().mutationTxId();
        assertArrayEquals(done.toBytes(), after.dispatchAndAbortRetirement(intent,
            cluster.getConfiguration(1)).toBytes());
        assertEquals(tx, after.committedSnapshot().mutationTxId());
        assertEquals(1, after.preparedRetirements().size());
        assertFalse(cluster.getNamesystem(1).isDatacenterAsyncRetiredReplica(block, uuid));
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] actual = new byte[bytes.length];
          in.readFully(actual);
          assertArrayEquals(bytes, actual);
        }
      }
    }
  }

  private void checkpointAndRestartAbortNode(int index) throws Exception {
    cluster.rollEditLogAndTail(index);
    cluster.getNamesystem(1 - index).getEditLogTailer().doTailEdits();
    fs.close();
    fs = cluster.getFileSystem(index);
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(index);
    cluster.transitionToActive(index);
    awaitStatusAuthority(cluster.getNamesystem(index));
    fs = cluster.getFileSystem(index);
  }

  private <T> T withAbortJournalBarrier(FSNamesystem ns, java.util.concurrent.Callable<T> task,
      java.util.concurrent.Callable<Void> queued) throws Exception {
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var old = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Abort journal barrier timed out");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(task);
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      ns.readLock(RwLockMode.GLOBAL);
      try {
        assertFalse(future.isDone());
        queued.call();
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "testAbortJournalBarrier");
      }
      release.countDown();
      return future.get(30, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(old);
      executor.shutdownNow();
    }
  }

  @Test
  public void testMarkerFirstAbortIntentTransitionsToRecoveryAndFinish() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 58);
      try (var out = fs.create(new org.apache.hadoop.fs.Path("/abort-marker-first"), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode("/abort-marker-first").asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> extra.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        var issued20 = state.prepareRetirementCommand(origin);
        var intent = state.prepareRetirementAbort(origin, origin.digest());
        var issued24 = state.prepareRetirementCancellationCommand(intent);
        interruptQuarantine(uuid, issued20, "afterMarker");
        assertThrows(IOException.class,
            () -> state.dispatchAndAbortRetirement(intent, cluster.getConfiguration(0)));
        assertEquals(1, state.preparedRetirements().size());
        assertTrue(state.retirementAborts().isEmpty());
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(reservation, cluster.getConfiguration(0)),
            origin.digest());
        assertTrue(state.retirementAbortIntents().isEmpty());
        assertThrows(IOException.class, () -> state.prepareRetirementCancellationCommand(intent));
        assertThrows(IOException.class, () -> cancellationRpc(uuid, issued24));
        var finish = state.dispatchAndFinishRetirement(recovery, cluster.getConfiguration(0));
        assertTrue(state.preparedRetirements().isEmpty());
        assertEquals(1, state.retirementFinishes().size());
        assertTrue(state.retirementAborts().isEmpty());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(extra.retiredPairDirectory(block)
            .resolve("data")));
        cluster.rollEditLogAndTail(0);
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        assertArrayEquals(finish.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
            .retirementFinishes().get(0).toBytes());
        assertTrue(cluster.getNamesystem(1).getDatacenterAsyncNamespace().retirementAbortIntents()
            .isEmpty());
      }
    }
  }

  @Test
  public void testNativeCancellationDrainsOldQuarantineAndSurvivesRestart() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 62);
      String path = "/retirement-cancel-native";
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      var target = cluster.getDataNodes().get(3);
      String uuid = target.getDatanodeUuid();
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(target, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> extra.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            uuid));
        var origin = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        var old = state.prepareRetirementCommand(origin);
        var cancel = cancellationRequestForTest(ns, old.getCommand());
        assertThrows(IOException.class, () -> cancellationRpc(uuid, old)); //20 is not24.
        byte[] forged = cancel.getGrant();
        forged[forged.length - 1] ^= 1;
        assertThrows(IOException.class, () -> cancellationRpc(uuid,
            new DatacenterAsyncRetirementCommand.Request(cancel.getCommand(), forged)));
        byte[] wrong = old.getCommand().getTargetFingerprint();
        wrong[0] ^= 1;
        var changed = new DatacenterAsyncRetirementCommand(old.getCommand().getTarget(),
            old.getCommand().getAuthorizationDigest(), old.getCommand().getRevision(), wrong);
        assertThrows(IOException.class, () -> cancellationRpc(uuid,
            cancellationRequestForTest(ns, changed))); // Valid MAC, wrong STATE.
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(extra.localBlockFile(block)));
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        long count = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(target);
        long tx = state.committedSnapshot().mutationTxId();
        try (var hook = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.pauseRetirementAt("afterCancellationSync",
                entered, release)) {
          var cancelling = executor.submit(() -> cancellationRpc(uuid, cancel));
          assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
          assertFalse(cancelling.isDone()); // No25 while native pool lock is paused.
          var late = executor.submit(() -> quarantineRpc(uuid, old));
          assertThrows(java.util.concurrent.TimeoutException.class,
              () -> late.get(200, java.util.concurrent.TimeUnit.MILLISECONDS));
          release.countDown();
          byte[] receipt = cancelling.get(10, java.util.concurrent.TimeUnit.SECONDS);
          var verified = ns.getBlockManager().getBlockTokenSecretManager()
              .verifyDatacenterAsyncProof(receipt,
                  DatacenterAsyncProof.Purpose.RETIREMENT_CANCELLED_RECEIPT);
          verified.requireRetirementCancellation(cancel.getCommand());
          var failed = assertThrows(java.util.concurrent.ExecutionException.class,
              () -> late.get(10, java.util.concurrent.TimeUnit.SECONDS));
          assertTrue(failed.getCause() instanceof IOException);
        } finally {
          release.countDown();
          executor.shutdownNow();
        }
        assertEquals(tx, state.committedSnapshot().mutationTxId()); // No NN ABORT yet.
        assertEquals(1, state.preparedRetirements().size());
        assertEquals(count, org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(target));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(extra.localBlockFile(block)));
        assertThrows(IOException.class, () -> quarantineRpc(uuid, old));
        cancellationRpc(uuid, cancel); // Lost response retry keeps first denial.
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        assertThrows(IOException.class, () -> cancellationRpc(uuid, cancel)); // Old boot.
        var refreshed = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), origin.digest());
        var fresh20 = state.prepareRetirementCommand(refreshed);
        cancellationRpc(uuid, cancellationRequestForTest(ns, fresh20.getCommand()));
        var denied = assertThrows(IOException.class, () -> quarantineRpc(uuid, fresh20));
        assertTrue(denied.getMessage().contains("cancellation"), denied.toString());
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] actual = new byte[bytes.length];
          in.readFully(actual);
          assertArrayEquals(bytes, actual);
        }
      }
    }
  }

  /** Test-only issuer: there is deliberately no production NN cancellation/ABORT admission yet. */
  private DatacenterAsyncRetirementCommand.Request cancellationRequestForTest(FSNamesystem ns,
      DatacenterAsyncRetirementCommand command) throws IOException {
    return new DatacenterAsyncRetirementCommand.Request(command,
        ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
            DatacenterAsyncProof.retirementCancelGrant(command),
            org.apache.hadoop.util.Time.now() + 20000));
  }

  private byte[] cancellationRpc(String uuid, DatacenterAsyncRetirementCommand.Request request)
      throws IOException {
    var node = cluster.getNamesystem(0).getBlockManager().getDatanodeManager().getDatanode(uuid);
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false)) {
      return rpc.cancelDatacenterAsyncRetirement(request.toBytes());
    }
  }

  @Test
  public void testRetirementFinishKeepsExclusionAndAllowsOtherReplicaRepair() throws Exception {
    start(true, 5, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-finish";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 49);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      var retiredDn = cluster.getDataNodes().get(3);
      var replacementDn = cluster.getDataNodes().get(4);
      try (var extra = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(retiredDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> extra.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var origin = shortRetirementAuthorization(ns, file.getId(), block,
            retiredDn.getDatanodeUuid());
        interruptQuarantine(retiredDn.getDatanodeUuid(), state.prepareRetirementCommand(origin),
            "afterDataMove");
        var directory = extra.retiredPairDirectory(block);
        var marker = directory.getParent().getParent().resolve("blk_" + block.getBlockId()
            + ".retirement");
        byte[] markerBytes = java.nio.file.Files.readAllBytes(marker);
        var recovery = state.authorizeRetirementRecovery(origin,
            state.retirementStatus(origin, cluster.getConfiguration(0)),
            state.attestRetirementSurvivors(origin.getReservation(), cluster.getConfiguration(0)),
            origin.digest());
        var prepared = state.prepareRetirementRecoveryCommand(recovery);
        assertThrows(IOException.class, () -> state.finishRetirement(recovery, prepared,
            recovery.getTarget().getReceipt())); //23 is not physical21.
        assertTrue(state.retirementFinishes().isEmpty());
        var finish = finishWithDelayedJournal(ns, recovery);
        assertFinishCodec(finish);
        assertTrue(state.preparedRetirements().isEmpty());
        assertTrue(state.retirementAuthorizations().isEmpty());
        assertTrue(state.retirementRecoveries().isEmpty());
        assertEquals(1, state.retirementFinishes().size());
        assertFinishedExclusion(ns, finish);
        long tx = state.committedSnapshot().mutationTxId();
        assertArrayEquals(finish.toBytes(), state.dispatchAndFinishRetirement(recovery,
            cluster.getConfiguration(0)).toBytes());
        byte[] late = quarantineRpc(retiredDn.getDatanodeUuid(), finish.getRequest());
        assertArrayEquals(finish.toBytes(), state.finishRetirement(recovery,
            finish.getRequest(), late).toBytes());
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        org.junit.jupiter.api.Assertions.assertNull(retiredDn.getFSDataset().getReplica(pool,
            block.getBlockId()));
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
        try (var replacement = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            replacementDn, pool)) {
          cluster.triggerHeartbeats();
          org.apache.hadoop.test.GenericTestUtils.waitFor(() -> replacement.managedEpoch() > 0,
              50, 10000);
          cluster.triggerBlockReports();
          var lost = ns.getBlockManager().getDatanodeManager()
              .getDatanode(cluster.getDataNodes().get(1).getDatanodeUuid());
          String lostAddress = lost.getXferAddr();
          var stopped = cluster.stopDataNode(1);
          org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
              cluster.getNameNode(0), lostAddress);
          var repair = state.nextSealedDelivery();
          org.junit.jupiter.api.Assertions.assertNotNull(repair);
          assertEquals(replacementDn.getDatanodeUuid(), repair.getTargetIntent().getMembers()
              .get(0).getDatanodeUuid());
          state.dispatchSealedDelivery(repair, cluster.getConfiguration(0));
          assertArrayEquals(bytes,
              java.nio.file.Files.readAllBytes(replacement.localBlockFile(block)));
          assertTrue(cluster.restartDataNode(stopped));
          cluster.waitActive();
          awaitStatusAuthority(ns);
          assertFinishedReplayAndImage(finish);
        }
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] read = new byte[bytes.length];
          in.readFully(read);
          assertArrayEquals(bytes, read);
        }
      }
    }
  }

  private DatacenterAsyncRetirementFinish finishWithDelayedJournal(FSNamesystem ns,
      DatacenterAsyncRetirementRecovery recovery) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var hook = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Finish journal barrier timed out");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(() -> state.dispatchAndFinishRetirement(recovery,
          cluster.getConfiguration(0)));
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      ns.readLock(RwLockMode.GLOBAL);
      try {
        assertFalse(future.isDone());
        assertThrows(IOException.class, state::retirementFinishes);
        assertThrows(IOException.class, state::retirementRecoveries);
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "testFinishSyncBarrier");
      }
      release.countDown();
      return future.get(30, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(hook);
      executor.shutdownNow();
    }
  }

  private void assertFinishedExclusion(FSNamesystem ns, DatacenterAsyncRetirementFinish finish)
      throws Exception {
    var origin = finish.getRecovery().getOrigin();
    var id = origin.getReservation().getSource().getIdentity();
    var block = id.getBlock();
    var member = origin.getReservation().getMembers().get(0);
    assertTrue(ns.isDatacenterAsyncRetiredReplica(block, member.getDatanodeUuid()));
    var newer = new ExtendedBlock(block);
    newer.setGenerationStamp(block.getGenerationStamp() + 1);
    assertTrue(ns.isDatacenterAsyncRetiredReplica(newer, member.getDatanodeUuid()));
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      var bm = ns.getBlockManager();
      var storage = bm.getDatanodeManager().getDatanode(member.getDatanodeUuid())
          .getStorageInfo(member.getStorageId());
      var stored = bm.getStoredBlock(block.getLocalBlock());
      storage.addBlock(stored, block.getLocalBlock()); // Deliberate stale-report memory fixture.
      var reported = new java.util.ArrayList<>();
      stored.getStorageInfos().forEachRemaining(reported::add);
      assertTrue(reported.contains(storage));
      assertFalse(storage.areBlockContentsStale());
      assertTrue(storage.getBlockReportCount() > 0);
      org.junit.jupiter.api.Assertions.assertNull(bm.getDatacenterAsyncReplicaLocation(id,
          member.getDatanodeUuid(), member.getStorageId()));
      org.junit.jupiter.api.Assertions.assertNull(bm.getDatacenterAsyncPlanningNode(id,
          member.getDatanodeUuid(), member.getStorageId(),
          ns.getEditLog().getActiveQJMWriterEpoch()));
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testFinishedStaleReportExclusion");
    }
    var state = ns.getDatacenterAsyncNamespace();
    var refusal = assertThrows(IOException.class, () -> state.prepareDelivery(id.getFileId(),
        block, member.getDatanodeUuid(), member.getStorageId()));
    assertTrue(refusal.getMessage().contains("Retired DataNode"));
    assertThrows(IOException.class,
        () -> state.prepareRetirementRecoveryCommand(finish.getRecovery()));
  }

  private void assertFinishedReplayAndImage(DatacenterAsyncRetirementFinish finish)
      throws Exception {
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertArrayEquals(finish.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .retirementFinishes().get(0).toBytes());
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    var loaded = cluster.getNamesystem(0);
    awaitStatusAuthority(loaded);
    assertArrayEquals(finish.toBytes(), loaded.getDatacenterAsyncNamespace()
        .retirementFinishes().get(0).toBytes());
    assertFinishedExclusion(loaded, finish);
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    var active = cluster.getNamesystem(1);
    awaitStatusAuthority(active);
    assertFinishedExclusion(active, finish);
    long tx = active.getDatacenterAsyncNamespace().committedSnapshot().mutationTxId();
    assertArrayEquals(finish.toBytes(), active.getDatacenterAsyncNamespace()
        .dispatchAndFinishRetirement(finish.getRecovery(), cluster.getConfiguration(1)).toBytes());
    assertEquals(tx, active.getDatacenterAsyncNamespace().committedSnapshot().mutationTxId());
    fs = cluster.getFileSystem(1);
  }

  private void assertFinishCodec(DatacenterAsyncRetirementFinish finish) throws Exception {
    byte[] bytes = finish.toBytes();
    assertArrayEquals(bytes, DatacenterAsyncRetirementFinish.fromBytes(bytes).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementFinish.fromBytes(
        java.util.Arrays.copyOf(bytes, bytes.length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementFinish.fromBytes(
        java.util.Arrays.copyOf(bytes, 12)));
    finish.getReceipt()[0] ^= 1;
    assertArrayEquals(bytes, finish.toBytes());
  }

  @Test
  public void testRetirementRecoveryPersistsAndResumesAcrossRestartAndFailover() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-recovery";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 63);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        String uuid = cluster.getDataNodes().get(3).getDatanodeUuid();
        var origin = shortRetirementAuthorization(ns, file.getId(), block, uuid);
        var old = ns.getDatacenterAsyncNamespace().prepareRetirementCommand(origin);
        interruptQuarantine(uuid, old, "afterDataMove");
        var directory = spare.retiredPairDirectory(block);
        var marker = directory.getParent().getParent().resolve("blk_" + block.getBlockId()
            + ".retirement");
        byte[] markerBytes = java.nio.file.Files.readAllBytes(marker);
        final long expiry = DatacenterAsyncProof.fromBytes(old.getGrant()).getExpiresAt();
        org.apache.hadoop.test.GenericTestUtils.waitFor(
            () -> org.apache.hadoop.util.Time.now() > expiry + 100, 25, 12000);
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        var first = assertInitialRecoveryBarrier(active, origin);
        assertRecoveryCodec(first);
        var survivor = origin.getReservation().getMembers().get(1).getDatanodeUuid();
        markInventoryStale(active,
            active.getBlockManager().getDatanodeManager().getDatanode(survivor));
        assertThrows(IOException.class,
            () -> active.getDatacenterAsyncNamespace().prepareRetirementRecoveryCommand(first));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        finishRecovery(active, first);
        assertStatusPhase(active, origin, DatacenterAsyncRetirementStatus.Phase.QUARANTINED);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        var modified = java.nio.file.Files.getLastModifiedTime(directory.resolve("data"));
        var second = assertRecoveryRefreshAndExpiry(active, first);
        assertRecoveryImageAndFailback(origin, second, directory, marker, markerBytes);
        assertEquals(modified, java.nio.file.Files.getLastModifiedTime(directory.resolve("data")));
        fs = cluster.getFileSystem(0);
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] read = new byte[bytes.length];
          in.readFully(read);
          assertArrayEquals(bytes, read);
        }
      }
    }
  }

  private DatacenterAsyncRetirementRecovery recoveryCandidate(
      DatacenterAsyncRetirementAuthorization origin, long revision, byte[] predecessor,
      DatacenterAsyncRetirementStatus.Response target,
      java.util.List<DatacenterAsyncNamespace.RetirementAttestation> survivors) throws Exception {
    return new DatacenterAsyncRetirementRecovery(origin, revision, predecessor, target,
        survivors.stream().map(DatacenterAsyncNamespace.RetirementAttestation::getInspection)
            .collect(java.util.stream.Collectors.toList()),
        survivors.stream().map(DatacenterAsyncNamespace.RetirementAttestation::getReceipt)
            .collect(java.util.stream.Collectors.toList()));
  }

  private DatacenterAsyncRetirementRecovery assertInitialRecoveryBarrier(FSNamesystem ns,
      DatacenterAsyncRetirementAuthorization origin) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    assertThrows(IOException.class, () -> state.prepareRetirementCommand(origin));
    var target = state.retirementStatus(origin, cluster.getConfiguration(0));
    assertEquals(DatacenterAsyncRetirementStatus.Phase.DATA_MOVED, target.getStatus().getPhase());
    var survivors = state.attestRetirementSurvivors(origin.getReservation(),
        cluster.getConfiguration(0));
    var candidate = recoveryCandidate(origin, 1, origin.digest(), target, survivors);
    long tx = state.committedSnapshot().mutationTxId();
    assertThrows(IOException.class,
        () -> state.authorizeRetirementRecovery(origin, target, survivors, new byte[32]));
    assertEquals(tx, state.committedSnapshot().mutationTxId());
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var hook = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Recovery journal barrier timed out");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
    });
    DatacenterAsyncRetirementRecovery first;
    try {
      var future = executor.submit(() -> state.authorizeRetirementRecovery(origin, target,
          survivors, origin.digest()));
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      ns.readLock(RwLockMode.GLOBAL);
      try {
        assertFalse(future.isDone());
        assertThrows(IOException.class, state::retirementRecoveries);
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "testRecoverySyncBarrier");
      }
      assertThrows(IOException.class, () -> state.prepareRetirementRecoveryCommand(candidate));
      release.countDown();
      first = future.get(30, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(hook);
      executor.shutdownNow();
    }
    assertArrayEquals(candidate.toBytes(), first.toBytes());
    long committed = state.committedSnapshot().mutationTxId();
    assertArrayEquals(first.toBytes(), state.authorizeRetirementRecovery(origin, target,
        survivors, origin.digest()).toBytes());
    assertEquals(committed, state.committedSnapshot().mutationTxId());
    return first;
  }

  private void finishRecovery(FSNamesystem ns, DatacenterAsyncRetirementRecovery recovery)
      throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var request = state.prepareRetirementRecoveryCommand(recovery);
    assertArrayEquals(recovery.digest(), request.getCommand().getAuthorizationDigest());
    assertEquals(recovery.getRevision(), request.getCommand().getRevision());
    assertFalse(java.util.Arrays.equals(recovery.getOrigin().digest(),
        request.getCommand().getAuthorizationDigest()));
    long expiry = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
    assertTrue(expiry <= ns.getBlockManager().getBlockTokenSecretManager()
        .verifyDatacenterAsyncProof(recovery.getTarget().getReceipt(),
            DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT).getExpiresAt());
    for (byte[] proof : recovery.getReceipts()) {
      assertTrue(expiry <= ns.getBlockManager().getBlockTokenSecretManager()
          .verifyDatacenterAsyncProof(proof, DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT)
          .getExpiresAt());
    }
    String uuid = request.getCommand().getTarget().getIntent().getMembers().get(0)
        .getDatanodeUuid();
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
    long tx = state.committedSnapshot().mutationTxId();
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false)) {
      byte[] receipt = rpc.quarantineDatacenterAsyncRetirement(request.toBytes());
      ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(receipt,
          DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT)
          .requireRetirementCommand(request.getCommand());
    }
    assertEquals(tx, state.committedSnapshot().mutationTxId(), "not a terminal commit");
  }

  private DatacenterAsyncRetirementRecovery assertRecoveryRefreshAndExpiry(FSNamesystem ns,
      DatacenterAsyncRetirementRecovery previous) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var origin = previous.getOrigin();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var field = keys.getClass().getDeclaredField("tokenLifetime");
    field.setAccessible(true);
    long lifetime = field.getLong(keys);
    DatacenterAsyncRetirementRecovery next;
    try {
      keys.setTokenLifetime(5000);
      var target = state.retirementStatus(origin, cluster.getConfiguration(0));
      var survivors = state.attestRetirementSurvivors(origin.getReservation(),
          cluster.getConfiguration(0));
      long tx = state.committedSnapshot().mutationTxId();
      assertThrows(IOException.class,
          () -> state.authorizeRetirementRecovery(origin, target, survivors, origin.digest()));
      assertEquals(tx, state.committedSnapshot().mutationTxId());
      next = state.authorizeRetirementRecovery(origin, target, survivors, previous.digest());
    } finally {
      keys.setTokenLifetime(lifetime);
    }
    assertEquals(2, next.getRevision());
    next.requireSuccessor(previous);
    assertArrayEquals(previous.digest(), next.getPredecessor());
    assertThrows(IOException.class, () -> state.prepareRetirementRecoveryCommand(previous));
    finishRecovery(ns, next);
    long expires = DatacenterAsyncProof.fromBytes(next.getTarget().getReceipt()).getExpiresAt();
    for (byte[] proof : next.getReceipts()) {
      expires = Math.max(expires, DatacenterAsyncProof.fromBytes(proof).getExpiresAt());
    }
    final long end = expires;
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> org.apache.hadoop.util.Time.now() > end + 100, 25, 10000);
    assertThrows(IOException.class, () -> state.prepareRetirementRecoveryCommand(next));
    assertArrayEquals(next.toBytes(), state.retirementRecoveries().get(0).toBytes());
    return next;
  }

  private void assertRecoveryImageAndFailback(DatacenterAsyncRetirementAuthorization origin,
      DatacenterAsyncRetirementRecovery previous, java.nio.file.Path directory,
      java.nio.file.Path marker, byte[] markerBytes) throws Exception {
    cluster.rollEditLogAndTail(1);
    cluster.getNamesystem(0).getEditLogTailer().doTailEdits();
    assertArrayEquals(previous.toBytes(), cluster.getNamesystem(0).getDatacenterAsyncNamespace()
        .retirementRecoveries().get(0).toBytes());
    fs.close();
    fs = cluster.getFileSystem(1);
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(1);
    cluster.transitionToActive(1);
    var loaded = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
    assertArrayEquals(previous.toBytes(), loaded.retirementRecoveries().get(0).toBytes());
    assertThrows(IOException.class, () -> loaded.prepareRetirementRecoveryCommand(previous));
    cluster.transitionToStandby(1);
    cluster.transitionToActive(0);
    var ns = cluster.getNamesystem(0);
    awaitStatusAuthority(ns);
    var state = ns.getDatacenterAsyncNamespace();
    var next = state.authorizeRetirementRecovery(origin,
        state.retirementStatus(origin, cluster.getConfiguration(0)),
        state.attestRetirementSurvivors(origin.getReservation(), cluster.getConfiguration(0)),
        previous.digest());
    assertEquals(3, next.getRevision());
    assertTrue(next.getEpoch() > previous.getEpoch());
    next.requireSuccessor(previous);
    finishRecovery(ns, next);
    assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
    assertArrayEquals(origin.toBytes(), state.retirementAuthorizations().get(0).toBytes());
    assertEquals(1, state.preparedRetirements().size());
    assertTrue(java.nio.file.Files.exists(directory.resolve("data")));
    assertTrue(java.nio.file.Files.exists(directory.resolve("meta")));
  }

  private void assertRecoveryCodec(DatacenterAsyncRetirementRecovery value) throws Exception {
    byte[] bytes = value.toBytes();
    assertArrayEquals(bytes, DatacenterAsyncRetirementRecovery.fromBytes(bytes).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementRecovery.fromBytes(
        java.util.Arrays.copyOf(bytes, bytes.length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementRecovery.fromBytes(
        java.util.Arrays.copyOf(bytes, 12)));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementRecovery(value.getOrigin(),
        1, new byte[32], value.getTarget(), value.getSurvivors(), value.getReceipts()));
    var duplicate = new java.util.ArrayList<>(value.getSurvivors());
    duplicate.set(0, duplicate.get(1));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementRecovery(value.getOrigin(),
        1, value.getPredecessor(), value.getTarget(), duplicate, value.getReceipts()));
    value.getPredecessor()[0] ^= 1;
    value.getReceipts().get(0)[0] ^= 1;
    assertArrayEquals(bytes, value.toBytes());
  }

  @Test
  public void testRetirementStatusSurvivesExpiryRestartAndFailoverWithoutMutation()
      throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-status-recovery";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 71);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      deliverForStatus(ns, file.getId(), block, 2);
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        deliverForStatus(ns, file.getId(), block, 3);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        String uuid = cluster.getDataNodes().get(3).getDatanodeUuid();
        var auth = shortRetirementAuthorization(ns, file.getId(), block, uuid);
        var request = state.prepareRetirementCommand(auth);
        var oldQuery = state.prepareRetirementStatusQuery(auth);
        long tx = state.committedSnapshot().mutationTxId();
        assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.PUBLISHED);
        assertThrows(IOException.class, () -> quarantineRpc(uuid, oldQuery));
        var raw = spare.localBlockFile(block);
        interruptQuarantine(uuid, request, "afterMarker");
        var directory = spare.retiredPairDirectory(block);
        assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.PREPARED);
        assertFalse(java.nio.file.Files.exists(directory), "status must not create private paths");
        interruptQuarantine(uuid, request, "afterDataMove");
        assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.DATA_MOVED);
        var marker = directory.getParent().getParent().resolve("blk_" + block.getBlockId()
            + ".retirement");
        byte[] markerBytes = java.nio.file.Files.readAllBytes(marker);
        var modified = java.nio.file.Files.getLastModifiedTime(marker);
        assertStatusPhysicalRefusals(ns, auth, directory, raw, bytes);
        final long expiry = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
        org.apache.hadoop.test.GenericTestUtils.waitFor(
            () -> org.apache.hadoop.util.Time.now() > expiry + 100, 25, 12000);
        assertThrows(IOException.class, () -> state.prepareRetirementCommand(auth));
        assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
        assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.DATA_MOVED);
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        assertEquals(modified, java.nio.file.Files.getLastModifiedTime(marker));
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        assertThrows(IOException.class, () -> retirementStatusRpc(ns, uuid, oldQuery));
        assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.DATA_MOVED);
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class,
            () -> state.retirementStatus(auth, cluster.getConfiguration(0)));
        assertStatusPhase(active, auth, DatacenterAsyncRetirementStatus.Phase.DATA_MOVED);
        assertThrows(IOException.class,
            () -> active.getDatacenterAsyncNamespace().prepareRetirementCommand(auth));
        assertArrayEquals(auth.toBytes(), active.getDatacenterAsyncNamespace()
            .retirementAuthorizations().get(0).toBytes());
        assertArrayEquals(markerBytes, java.nio.file.Files.readAllBytes(marker));
        assertEquals(modified, java.nio.file.Files.getLastModifiedTime(marker));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
        fs.close();
        fs = cluster.getFileSystem(1); // This fixture uses a physical NN client.
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] read = new byte[bytes.length];
          in.readFully(read);
          assertArrayEquals(bytes, read);
        }
      }
    }
  }

  private void deliverForStatus(FSNamesystem ns, long file, ExtendedBlock block, int slot)
      throws Exception {
    String uuid = cluster.getDataNodes().get(slot).getDatanodeUuid();
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
    var state = ns.getDatacenterAsyncNamespace();
    state.dispatchSealedDelivery(state.prepareDelivery(file, block, uuid,
        node.getStorageInfos()[0].getStorageID()), cluster.getConfiguration(0));
  }

  private DatacenterAsyncRetirementAuthorization shortRetirementAuthorization(FSNamesystem ns,
      long file, ExtendedBlock block, String uuid) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var reservation = state.prepareRetirement(state.planExcessCandidate(file, block, uuid));
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var field = keys.getClass().getDeclaredField("tokenLifetime");
    field.setAccessible(true);
    long previous = field.getLong(keys);
    try {
      keys.setTokenLifetime(8000);
      return state.authorizeRetirement(reservation,
          state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
    } finally {
      keys.setTokenLifetime(previous);
    }
  }

  private void interruptQuarantine(String uuid, DatacenterAsyncRetirementCommand.Request request,
      String phase) throws Exception {
    try (var ignored = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.failRetirementAt(phase)) {
      var failure = assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      assertTrue(failure.getMessage().contains("Injected retirement"), failure.toString());
    }
  }

  private DatacenterAsyncRetirementStatus.Response retirementStatusRpc(FSNamesystem ns, String uuid,
      DatacenterAsyncRetirementCommand.Request query) throws Exception {
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false)) {
      return DatacenterAsyncRetirementStatus.Response.fromBytes(
          rpc.getDatacenterAsyncRetirementStatus(query.toBytes()));
    }
  }

  private void assertStatusPhase(FSNamesystem ns, DatacenterAsyncRetirementAuthorization auth,
      DatacenterAsyncRetirementStatus.Phase phase) throws Exception {
    var response = ns.getDatacenterAsyncNamespace().retirementStatus(auth,
        cluster.getConfiguration(0));
    assertEquals(phase, response.getStatus().getPhase());
    assertArrayEquals(auth.digest(), response.getStatus().getCommand().getAuthorizationDigest());
    assertArrayEquals(auth.getTargetFingerprint(), response.getStatus().getCommand()
        .getTargetFingerprint());
    var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
        response.getReceipt(), DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT);
    proof.requireRetirementStatusResult(response.getStatus());
    assertFalse(proof.getClaims().getSync(), "status does not certify quarantine durability");
    assertEquals(ns.getEditLog().getActiveQJMWriterEpoch(), proof.getClaims().getEpoch());
    if (phase != DatacenterAsyncRetirementStatus.Phase.PUBLISHED) {
      assertArrayEquals(auth.digest(), response.getStatus().getFirstAuthorizationDigest());
    }
  }

  private void assertStatusPhysicalRefusals(FSNamesystem ns,
      DatacenterAsyncRetirementAuthorization auth, java.nio.file.Path directory,
      java.nio.file.Path raw, byte[] bytes) throws Exception {
    var block = auth.getReservation().getSource().getIdentity().getBlock();
    var meta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
        block.getBlockName(), block.getGenerationStamp()));
    java.nio.file.Files.move(directory.resolve("data"), raw);
    java.nio.file.Files.move(meta, directory.resolve("meta"));
    assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.META_MOVED);
    java.nio.file.Files.move(directory.resolve("meta"), meta);
    java.nio.file.Files.move(raw, directory.resolve("data"));
    java.nio.file.Files.copy(directory.resolve("data"), raw);
    assertThrows(IOException.class,
        () -> ns.getDatacenterAsyncNamespace().retirementStatus(auth, cluster.getConfiguration(0)));
    assertTrue(java.nio.file.Files.exists(raw));
    java.nio.file.Files.delete(raw); // Deliberate fixture duplicate only.
    byte[] corrupt = bytes.clone();
    corrupt[0] ^= 1;
    java.nio.file.Files.write(directory.resolve("data"), corrupt);
    assertThrows(IOException.class,
        () -> ns.getDatacenterAsyncNamespace().retirementStatus(auth, cluster.getConfiguration(0)));
    java.nio.file.Files.write(directory.resolve("data"), bytes);
    assertStatusPhase(ns, auth, DatacenterAsyncRetirementStatus.Phase.DATA_MOVED);
  }

  private void awaitStatusAuthority(FSNamesystem ns) throws Exception {
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
      try {
        for (var dn : cluster.getDataNodes()) {
          ns.getDatacenterAsyncNamespace().installedFreshWriterBoot(dn.getDatanodeUuid(),
              ns.getEditLog().getActiveQJMWriterEpoch());
        }
        return true;
      } catch (IOException waiting) {
        return false;
      }
    }, 50, 20000);
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
  }

  @Test
  public void testRetirementQuarantineRpcResumesPartialPairAndRejectsConflicts() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0 && spare.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String[] phases = {"afterMarker", "afterDataMove", "afterMetaMove", "afterDirectorySync"};
      for (int i = 0; i < phases.length; i++) {
        assertQuarantineCase(other, spare, phases[i], i);
      }
    }
  }

  private byte[] quarantineRpc(String target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand.Request request)
      throws IOException {
    var ns = cluster.getNamesystem(0);
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(target);
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false)) {
      return rpc.quarantineDatacenterAsyncRetirement(request.toBytes());
    }
  }

  private void assertQuarantineCase(DatacenterAsyncAuthorityTestPeer other,
      DatacenterAsyncAuthorityTestPeer spare, String phase, int index) throws Exception {
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    String path = "/native-retirement-" + index;
    byte[] bytes = new byte[1025];
    java.util.Arrays.fill(bytes, (byte) (97 + index));
    var spareNode = ns.getBlockManager().getDatanodeManager()
        .getDatanode(cluster.getDataNodes().get(3).getDatanodeUuid());
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      spareNode.startDecommission(); // Fixture only: keep original writers deterministic.
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testQuarantineWriterSelection");
    }
    try {
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
    } finally {
      ns.writeLock(RwLockMode.GLOBAL);
      try {
        spareNode.stopDecommission();
      } finally {
        ns.writeUnlock(RwLockMode.GLOBAL, "testQuarantineRestoreSpare");
      }
    }
    var file = ns.getFSDirectory().getINode(path).asFile();
    var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
    var manager = ns.getBlockManager().getDatanodeManager();
    for (int slot : new int[]{2, 3}) {
      String uuid = cluster.getDataNodes().get(slot).getDatanodeUuid();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, uuid,
          manager.getDatanode(uuid).getStorageInfos()[0].getStorageID()),
          cluster.getConfiguration(0));
    }
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    // One case retires a real original writer5, the others imported sealed copy11.
    int targetIndex = index == 2 ? 1 : 3;
    var target = cluster.getDataNodes().get(targetIndex);
    var targetPeer = targetIndex == 1 ? other : spare;
    String uuid = target.getDatanodeUuid();
    var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block, uuid));
    var authorization = state.authorizeRetirement(reservation,
        state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
    var request = state.prepareRetirementCommand(authorization);
    var raw = targetPeer.localBlockFile(block);
    long tx = state.committedSnapshot().mutationTxId();
    if (index == 0) {
      assertQuarantineRejectsInvalidAuthority(ns, uuid, request);
      byte[] damaged = bytes.clone();
      damaged[0] ^= 1;
      java.nio.file.Files.write(raw, damaged);
      assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      assertTrue(targetPeer.localState(block).isFinalized(), "no marker before physical proof");
      java.nio.file.Files.write(raw, bytes);
    }
    long count = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(target);
    try (var ignored = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.failRetirementAt(phase)) {
      var failure = assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      assertTrue(failure.getMessage().contains("Injected retirement"), failure.toString());
    }
    var directory = targetPeer.retiredPairDirectory(block);
    assertThrows(IOException.class, () -> targetPeer.localState(block));
    assertThrows(IOException.class, () -> cancellationRpc(uuid,
        cancellationRequestForTest(ns, request.getCommand()))); // Marker always wins.
    if (index == 1) {
      java.nio.file.Files.copy(directory.resolve("data"), raw);
      assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      assertTrue(java.nio.file.Files.exists(raw));
      assertTrue(java.nio.file.Files.exists(directory.resolve("data")));
      java.nio.file.Files.delete(raw); // Remove only the deliberately injected duplicate.
    }
    if (index == 2) {
      byte[] damaged = bytes.clone();
      damaged[0] ^= 1;
      java.nio.file.Files.write(directory.resolve("data"), damaged);
      assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      java.nio.file.Files.write(directory.resolve("data"), bytes);
    }
    byte[] receipt = quarantineRpc(uuid, request);
    ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(receipt,
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT)
        .requireRetirementCommand(request.getCommand());
    assertStatusPhase(ns, authorization, DatacenterAsyncRetirementStatus.Phase.QUARANTINED);
    var modified = java.nio.file.Files.getLastModifiedTime(directory.resolve("data"));
    quarantineRpc(uuid, request); // Repeat cannot recount or rewrite the moved pair.
    assertEquals(modified, java.nio.file.Files.getLastModifiedTime(directory.resolve("data")));
    assertEquals(count - 1, org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncPrefixPublicationTestPeer.nativeBlockCount(target));
    assertFalse(java.nio.file.Files.exists(raw));
    assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
    org.junit.jupiter.api.Assertions.assertNull(target.getFSDataset().getReplica(pool,
        block.getBlockId()));
    assertEquals(tx, state.committedSnapshot().mutationTxId(), "no premature terminal edit");
    assertArrayEquals(authorization.toBytes(), state.retirementAuthorizations().stream()
        .filter(a -> a.getReservation().getSource().getIdentity().getFileId() == file.getId())
        .findFirst().orElseThrow().toBytes());
    if (index == 3) {
      assertTrue(cluster.restartDataNode(targetIndex));
      cluster.waitActive();
      assertThrows(IOException.class, () -> quarantineRpc(uuid, request));
      assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(directory.resolve("data")));
    }
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
      byte[] read = new byte[bytes.length];
      in.readFully(read);
      assertArrayEquals(bytes, read);
    }
  }

  private void assertQuarantineRejectsInvalidAuthority(FSNamesystem ns, String uuid,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand.Request request)
      throws Exception {
    var command = request.getCommand();
    var scope = command.getTarget();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    byte[] readGrant = keys.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementInspectionGrant(scope), org.apache.hadoop.util.Time.now()
            + 30000);
    assertThrows(IOException.class, () -> quarantineRpc(uuid,
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand.Request(
            command, readGrant)));
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var wrongBoot = new DatacenterAsyncPipelineIntent.Member(member.getDatanodeUuid(),
        member.getStorageId(), java.util.UUID.randomUUID().toString(), member.getRack(),
        member.getDatacenter());
    var changed = DatacenterAsyncPipelineIntent.create(intent.getFileId(), intent.getCapacity(),
        intent.getAuthorityEpoch(), intent.getStreamId(), intent.getAttemptId(),
        intent.getContractDigest(), intent.getReplication(), java.util.List.of(wrongBoot),
        intent.getChecksum());
    var bad = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand(
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection(changed,
            scope.getContentDigest(), scope.getObservation()), command.getAuthorizationDigest(),
        command.getRevision(), command.getTargetFingerprint());
    byte[] validMac = keys.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementQuarantineGrant(bad), org.apache.hadoop.util.Time.now()
            + 30000);
    assertThrows(IOException.class, () -> quarantineRpc(uuid,
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand.Request(
            bad, validMac)));
  }

  @Test
  public void testRetirementTombstoneExcludesNativeReadAndRestartInventory() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-tombstone";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 97);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, remoteUuid,
          manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID()),
          cluster.getConfiguration(0));
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        String spareUuid = spareDn.getDatanodeUuid();
        state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            spareUuid));
        var authorization = state.authorizeRetirement(reservation,
            state.attestRetirement(reservation, cluster.getConfiguration(0)), new byte[32]);
        state.validateLiveRetirementAuthorization(authorization);
        var raw = spare.localBlockFile(block);
        long tx = state.committedSnapshot().mutationTxId();
        // Deliberate local fixture: no DN deletion grant/RPC or physical mover exists yet.
        spare.injectRetirementTombstone(block, reservation.getOperationId(),
            authorization.digest(), authorization.getTargetFingerprint());
        assertThrows(IOException.class, () -> spare.localState(block));
        assertThrows(IOException.class, () -> spareDn.getFSDataset().getBlockInputStream(block, 0));
        assertThrows(IOException.class,
            () -> state.attestRetirement(reservation, cluster.getConfiguration(0)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(raw));
        assertEquals(tx, state.committedSnapshot().mutationTxId());
        assertTrue(cluster.restartDataNode(3));
        cluster.waitActive();
        var restarted = cluster.getDataNodes().get(3);
        assertEquals(null, restarted.getFSDataset().getReplica(pool, block.getBlockId()),
            "Retired native finalized pair must not be re-admitted by startup scan");
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(raw));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var restartedNs = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
        assertArrayEquals(authorization.toBytes(),
            restartedNs.retirementAuthorizations().get(0).toBytes());
        assertArrayEquals(reservation.toBytes(),
            restartedNs.preparedRetirements().get(0).toBytes());
        try (var in = fs.open(new org.apache.hadoop.fs.Path(path))) {
          byte[] read = new byte[bytes.length];
          in.readFully(read);
          assertArrayEquals(bytes, read);
        }
      }
    }
  }

  @Test
  public void testRetirementAuthorizationSyncRevisionExpiryImageAndFailover() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-authorization";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 127);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
        out.hflush();
        var open = ns.getFSDirectory().getINode(path).asFile();
        var version = ns.getExtendedBlock(open.getLastBlock());
        var node = ns.getBlockManager().getDatanodeManager()
            .getDatanode(remoteDn.getDatanodeUuid());
        state.dispatchPrefixDelivery(state.prepareDelivery(open.getId(), version,
            remoteDn.getDatanodeUuid(), node.getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, remoteUuid,
          manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID()),
          cluster.getConfiguration(0));
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        String spareUuid = spareDn.getDatanodeUuid();
        state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            spareUuid));
        assertRetirementAuthorizationLifecycle(ns, reservation);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(other.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
      }
    }
  }

  private DatacenterAsyncRetirementAuthorization authorizeWithDelayedJournal(FSNamesystem ns,
      DatacenterAsyncRetirementReservation reservation,
      java.util.List<DatacenterAsyncNamespace.RetirementAttestation> evidence) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Authorization journal hook timed out");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(() -> state.authorizeRetirement(reservation, evidence,
          new byte[32]));
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      ns.readLock(RwLockMode.GLOBAL);
      try {
        assertFalse(future.isDone());
        assertThrows(IOException.class, state::retirementAuthorizations);
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "testAuthorizationBeforeSync");
      }
      release.countDown();
      return future.get(30, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
      executor.shutdownNow();
    }
  }

  private void assertRetirementAuthorizationLifecycle(FSNamesystem ns,
      DatacenterAsyncRetirementReservation reservation) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    var evidence = state.attestRetirement(reservation, cluster.getConfiguration(0));
    var first = authorizeWithDelayedJournal(ns, reservation, evidence);
    assertEquals(1, first.getRevision());
    state.validateLiveRetirementAuthorization(first);
    assertRetirementCommand(ns, first);
    long tx = state.committedSnapshot().mutationTxId();
    assertArrayEquals(first.toBytes(), state.authorizeRetirement(reservation, evidence,
        new byte[32]).toBytes());
    assertEquals(tx, state.committedSnapshot().mutationTxId());
    var fresh = state.attestRetirement(reservation, cluster.getConfiguration(0));
    assertThrows(IOException.class, () -> state.authorizeRetirement(reservation, fresh,
        new byte[32])); // Stale initial/CAS request cannot silently refresh a revision.
    var changed = changedRetirementTargetFingerprint(ns, fresh);
    IOException refusal = assertThrows(IOException.class, () -> state.authorizeRetirement(
        reservation, changed, first.digest()));
    assertTrue(refusal.getMessage().contains("target state"));
    assertEquals(tx, state.committedSnapshot().mutationTxId());
    String survivor = reservation.getMembers().get(1).getDatanodeUuid();
    markInventoryStale(ns, ns.getBlockManager().getDatanodeManager().getDatanode(survivor));
    assertThrows(IOException.class, () -> state.validateLiveRetirementAuthorization(first));
    assertThrows(IOException.class, () -> state.prepareRetirementCommand(first));
    assertThrows(IOException.class, () -> state.authorizeRetirement(reservation, fresh,
        first.digest()));
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var field = keys.getClass().getDeclaredField("tokenLifetime");
    field.setAccessible(true);
    long lifetime = field.getLong(keys);
    DatacenterAsyncRetirementAuthorization renewed;
    try {
      keys.setTokenLifetime(5000);
      var next = state.attestRetirement(reservation, cluster.getConfiguration(0));
      renewed = state.authorizeRetirement(reservation, next, first.digest());
    } finally {
      keys.setTokenLifetime(lifetime);
    }
    assertEquals(2, renewed.getRevision());
    assertArrayEquals(first.digest(), renewed.getPredecessor());
    assertArrayEquals(first.getTargetFingerprint(), renewed.getTargetFingerprint());
    renewed.requireSuccessor(first);
    state.validateLiveRetirementAuthorization(renewed);
    assertRetirementCommand(ns, renewed);
    assertThrows(IOException.class, () -> state.prepareRetirementCommand(first));
    assertThrows(IOException.class, () -> state.validateLiveRetirementAuthorization(first));
    assertRetirementAuthorizationCodec(renewed);
    long expiry = 0;
    for (byte[] receipt : renewed.getReceipts()) {
      expiry = Math.max(expiry, org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
          .fromBytes(receipt).getExpiresAt());
    }
    final long expiresAt = expiry;
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> org.apache.hadoop.util.Time.now()
        > expiresAt + 100, 25, 10000);
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(
        renewed.getReceipts().get(0), org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT));
    assertThrows(IOException.class, () -> state.validateLiveRetirementAuthorization(renewed));
    assertThrows(IOException.class, () -> state.prepareRetirementCommand(renewed));
    assertArrayEquals(renewed.toBytes(), state.retirementAuthorizations().get(0).toBytes());
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertArrayEquals(renewed.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .retirementAuthorizations().get(0).toBytes());
    assertRetirementAuthorizationRecovery(reservation, renewed);
  }

  private void assertRetirementCommand(FSNamesystem ns,
      DatacenterAsyncRetirementAuthorization value) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    long tx = state.committedSnapshot().mutationTxId();
    var request = state.prepareRetirementCommand(value);
    var command = request.getCommand();
    assertArrayEquals(value.digest(), command.getAuthorizationDigest());
    assertEquals(value.getRevision(), command.getRevision());
    assertArrayEquals(value.getTargetFingerprint(), command.getTargetFingerprint());
    assertArrayEquals(request.toBytes(), org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncRetirementCommand.Request.fromBytes(request.toBytes()).toBytes());
    var member = command.getTarget().getIntent().getMembers().get(0);
    var target = cluster.getDataNodes().stream()
        .filter(dn -> dn.getDatanodeUuid().equals(member.getDatanodeUuid()))
        .findFirst().orElseThrow();
    var proof = target.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        request.getGrant(), DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
    proof.requireRetirementCommand(command);
    var replica = target.getFSDataset().getReplica(pool,
        command.getTarget().getIntent().getCapacity().getBlockId());
    var label = target.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume())
        .read(replica.getBlockId());
    label.requireRetirementCommand(proof, command);
    for (byte[] receipt : value.getReceipts()) {
      assertTrue(proof.getExpiresAt() <= ns.getBlockManager().getBlockTokenSecretManager()
          .verifyDatacenterAsyncProof(receipt,
              DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT).getExpiresAt());
    }
    assertEquals(tx, state.committedSnapshot().mutationTxId(), "grant minting has no edit");
  }

  private java.util.List<DatacenterAsyncNamespace.RetirementAttestation>
      changedRetirementTargetFingerprint(FSNamesystem ns,
      java.util.List<DatacenterAsyncNamespace.RetirementAttestation> evidence) throws Exception {
    var scope = evidence.get(0).getInspection();
    var member = scope.getIntent().getMembers().get(0);
    var node = cluster.getDataNodes().stream()
        .filter(n -> n.getDatanodeUuid().equals(member.getDatanodeUuid()))
        .findFirst().orElseThrow();
    byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.retirementInspectionGrant(
            scope), org.apache.hadoop.util.Time.now() + 30000);
    var worker = node.getBlockPoolTokenSecretManager().get(pool);
    var verified = worker.verifyDatacenterAsyncProof(grant,
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_INSPECTION_GRANT);
    byte[] fingerprint = evidence.get(0).getFingerprint();
    fingerprint[0] ^= 1;
    byte[] receipt = worker.generateDatacenterAsyncRetirementReceipt(
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.retirementStateReceipt(
            scope, fingerprint), verified, org.apache.hadoop.util.Time.now() + 30000);
    var result = new java.util.ArrayList<>(evidence);
    result.set(0, new DatacenterAsyncNamespace.RetirementAttestation(scope, receipt, fingerprint));
    return result; // Synthetic signed negative fact; no disk state was changed.
  }

  private void assertRetirementAuthorizationCodec(DatacenterAsyncRetirementAuthorization value)
      throws Exception {
    byte[] bytes = value.toBytes();
    assertArrayEquals(bytes, DatacenterAsyncRetirementAuthorization.fromBytes(bytes).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementAuthorization.fromBytes(
        java.util.Arrays.copyOf(bytes, bytes.length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementAuthorization.fromBytes(
        java.util.Arrays.copyOf(bytes, 12)));
    var duplicate = new java.util.ArrayList<>(value.getInspections());
    duplicate.set(1, duplicate.get(0));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementAuthorization(
        value.getReservation(), value.getRevision(), value.getPredecessor(), duplicate,
        value.getReceipts()));
    var exposed = value.getReceipts();
    exposed.get(0)[0] ^= 1;
    assertArrayEquals(bytes, value.toBytes());
  }

  private void assertRetirementAuthorizationRecovery(DatacenterAsyncRetirementReservation barrier,
      DatacenterAsyncRetirementAuthorization previous) throws Exception {
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
    assertArrayEquals(previous.toBytes(), loaded.retirementAuthorizations().get(0).toBytes());
    assertThrows(IOException.class, () -> loaded.validateLiveRetirementAuthorization(previous));
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    var ns = cluster.getNamesystem(1);
    var current = ns.getDatacenterAsyncNamespace();
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
      try {
        for (var dn : cluster.getDataNodes()) {
          current.installedFreshWriterBoot(dn.getDatanodeUuid(),
              ns.getEditLog().getActiveQJMWriterEpoch());
        }
        return true;
      } catch (IOException waiting) {
        return false;
      }
    }, 50, 20000);
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    var evidence = current.attestRetirement(barrier, cluster.getConfiguration(1));
    var rebased = current.authorizeRetirement(barrier, evidence, previous.digest());
    assertEquals(3, rebased.getRevision());
    assertTrue(rebased.getEpoch() > previous.getEpoch());
    assertArrayEquals(previous.digest(), rebased.getPredecessor());
    rebased.requireSuccessor(previous);
    current.validateLiveRetirementAuthorization(rebased);
    assertRetirementCommand(ns, rebased);
    assertThrows(IOException.class, () -> current.prepareRetirementCommand(previous));
    assertThrows(IOException.class, () -> loaded.prepareRetirementCommand(rebased));
    assertThrows(IOException.class, () -> current.validateLiveRetirementAuthorization(previous));
    assertArrayEquals(barrier.toBytes(), current.preparedRetirements().get(0).toBytes());
  }

  @Test
  public void testRetirementInspectionUsesNativeRpcPhysicalBytesAndCurrentEpoch() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var secondDn = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondDn, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-physical-inspection";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 113);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, remoteUuid,
          manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID()),
          cluster.getConfiguration(0));
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        String spareUuid = spareDn.getDatanodeUuid();
        state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var reservation = state.prepareRetirement(state.planExcessCandidate(file.getId(), block,
            spareUuid));
        long tx = state.committedSnapshot().mutationTxId();
        var first = state.attestRetirement(reservation, cluster.getConfiguration(0));
        assertRetirementFingerprints(first, block);
        var second = state.attestRetirement(reservation, cluster.getConfiguration(0));
        assertRetirementFingerprints(second, block);
        assertFalse(first.get(0).getInspection().getIntent().getAttemptId().equals(
            second.get(0).getInspection().getIntent().getAttemptId()));
        assertEquals(tx, state.committedSnapshot().mutationTxId(), "inspection has no edit");
        assertRetirementWrongBootOverWire(ns, first.get(0).getInspection());
        var raw = remote.localBlockFile(block);
        byte[] damaged = bytes.clone();
        damaged[0] ^= 1;
        java.nio.file.Files.write(raw, damaged);
        try {
          assertThrows(IOException.class,
              () -> state.attestRetirement(reservation, cluster.getConfiguration(0)));
          assertArrayEquals(reservation.toBytes(), state.preparedRetirements().get(0).toBytes());
        } finally {
          java.nio.file.Files.write(raw, bytes);
        }
        assertRetirementFingerprints(state.attestRetirement(reservation,
            cluster.getConfiguration(0)), block);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        assertThrows(IOException.class,
            () -> state.attestRetirement(reservation, cluster.getConfiguration(0)));
        var active = cluster.getNamesystem(1);
        var current = active.getDatacenterAsyncNamespace();
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            for (var dn : cluster.getDataNodes()) {
              current.installedFreshWriterBoot(dn.getDatanodeUuid(),
                  active.getEditLog().getActiveQJMWriterEpoch());
            }
            return true;
          } catch (IOException notReady) {
            return false;
          }
        }, 50, 20000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var after = current.attestRetirement(reservation, cluster.getConfiguration(1));
        assertRetirementFingerprints(after, block);
        assertTrue(after.get(0).getInspection().getIntent().getAuthorityEpoch()
            > reservation.getEpoch());
        assertArrayEquals(reservation.toBytes(), current.preparedRetirements().get(0).toBytes());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
      }
    }
  }

  private void assertRetirementFingerprints(
      java.util.List<DatacenterAsyncNamespace.RetirementAttestation> evidence, ExtendedBlock block)
      throws Exception {
    assertEquals(4, evidence.size());
    var seen = new java.util.HashSet<String>();
    for (var item : evidence) {
      String uuid = item.getInspection().getIntent().getMembers().get(0).getDatanodeUuid();
      assertTrue(seen.add(uuid));
      var node = cluster.getDataNodes().stream()
          .filter(n -> n.getDatanodeUuid().equals(uuid)).findFirst().orElseThrow();
      var replica = node.getFSDataset().getReplica(pool, block.getBlockId());
      var state = node.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume())
          .read(block.getBlockId());
      assertArrayEquals(DatacenterAsyncRetirementInspection.fingerprint(state.toBytes()),
          item.getFingerprint());
      assertTrue(state.isOriginalSealedWriter() || state.isImportedCopy());
    }
  }

  private void assertRetirementWrongBootOverWire(FSNamesystem ns,
      DatacenterAsyncRetirementInspection inspection) throws Exception {
    var original = inspection.getIntent();
    var member = original.getMembers().get(0);
    var wrong = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
        .Member(
        member.getDatanodeUuid(), member.getStorageId(), java.util.UUID.randomUUID().toString(),
        member.getRack(), member.getDatacenter());
    var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        original.getFileId(), original.getCapacity(), original.getAuthorityEpoch(),
        original.getStreamId(), java.util.UUID.randomUUID().toString(),
        original.getContractDigest(),
        original.getReplication(), java.util.Collections.singletonList(wrong),
        original.getChecksum());
    var scope = new DatacenterAsyncRetirementInspection(intent, inspection.getContentDigest(),
        inspection.getObservation());
    byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.retirementInspectionGrant(
            scope), org.apache.hadoop.util.Time.now() + 30000);
    var request = new DatacenterAsyncRetirementInspection.Request(scope, grant);
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
    var target = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
        .setFrom(node).build();
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(target,
        cluster.getConfiguration(0), 5000, false)) {
      assertThrows(IOException.class,
          () -> rpc.inspectDatacenterAsyncRetirement(request.toBytes()));
    }
  }

  @Test
  public void testRetirementBarrierSyncReplayImageAndFailover() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var firstDn = cluster.getDataNodes().get(0);
    var secondDn = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondDn, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/retirement-barrier";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 109);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
        out.hflush();
        var open = ns.getFSDirectory().getINode(path).asFile();
        var cut = ns.getExtendedBlock(open.getLastBlock());
        var dn = ns.getBlockManager().getDatanodeManager().getDatanode(remoteDn.getDatanodeUuid());
        state.dispatchPrefixDelivery(state.prepareDelivery(open.getId(), cut,
            remoteDn.getDatanodeUuid(), dn.getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      String storage = manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, remoteUuid, storage),
          cluster.getConfiguration(0));
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        String spareUuid = spareDn.getDatanodeUuid();
        state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var candidate = state.planExcessCandidate(file.getId(), block, spareUuid);
        var alternative = state.planExcessCandidate(file.getId(), block,
            secondDn.getDatanodeUuid());
        org.junit.jupiter.api.Assertions.assertNotNull(candidate);
        org.junit.jupiter.api.Assertions.assertNotNull(alternative);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        var oldHook = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
          entered.countDown();
          try {
            if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
              throw new AssertionError("Retirement writer hook timed out");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
          }
        });
        DatacenterAsyncRetirementReservation intent;
        try {
          var future = executor.submit(() -> state.prepareRetirement(candidate));
          assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
          ns.readLock(RwLockMode.GLOBAL); // prepare must release GLOBAL before logSync.
          try {
            assertFalse(future.isDone(), "no result before journal serialization/sync");
            assertThrows(IOException.class, state::preparedRetirements);
          } finally {
            ns.readUnlock(RwLockMode.GLOBAL, "testUncommittedRetirement");
          }
          release.countDown();
          intent = future.get(30, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
          release.countDown();
          DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(oldHook);
          executor.shutdownNow();
        }
        byte[] encoded = intent.toBytes();
        long tx = state.committedSnapshot().mutationTxId();
        assertArrayEquals(encoded, state.prepareRetirement(candidate).toBytes());
        assertEquals(tx, state.committedSnapshot().mutationTxId(),
            "same reservation retry no edit");
        assertThrows(IOException.class, () -> state.prepareRetirement(alternative));
        assertRetirementCodecRejectsMalformed(intent);
        var nextGeneration = new ExtendedBlock(block);
        nextGeneration.setGenerationStamp(block.getGenerationStamp() + 1);
        IOException fencedGeneration = assertThrows(IOException.class, () -> state.prepareDelivery(
            file.getId(), nextGeneration, remoteUuid, storage));
        assertTrue(fencedGeneration.getMessage().contains("Unresolved retirement"));
        assertThrows(IOException.class,
            () -> state.prepareDelivery(file.getId(), block, remoteUuid, storage));
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
            secondDn.getDatanodeUuid()));
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
        assertTrue(fs.mkdirs(new org.apache.hadoop.fs.Path("/unrelated-namespace-progress")));
        cluster.rollEditLogAndTail(0);
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        assertArrayEquals(encoded, cluster.getNamesystem(1).getDatacenterAsyncNamespace()
            .preparedRetirements().get(0).toBytes());
        assertRetirementCheckpointAndFailover(encoded, candidate, file.getId(), block,
            remoteUuid, storage);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(other.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
        assertTrue(firstDn.isDatanodeUp());
      }
    }
  }

  private void assertRetirementCodecRejectsMalformed(DatacenterAsyncRetirementReservation intent)
      throws Exception {
    byte[] encoded = intent.toBytes();
    assertArrayEquals(encoded, DatacenterAsyncRetirementReservation.fromBytes(encoded).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementReservation.fromBytes(
        java.util.Arrays.copyOf(encoded, 12)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementReservation.fromBytes(
            java.util.Arrays.copyOf(encoded, encoded.length + 1)));
    var duplicate = new java.util.ArrayList<>(intent.getMembers());
    duplicate.set(1, duplicate.get(0));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementReservation(
        intent.getSource(), intent.getEpoch(),
            java.util.UUID.randomUUID().toString(), duplicate));
  }

  private void assertRetirementCheckpointAndFailover(byte[] encoded,
      DatacenterAsyncNamespace.ExcessCandidate candidate, long file, ExtendedBlock block,
      String remote, String storage) throws Exception {
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
    assertArrayEquals(encoded, loaded.preparedRetirements().get(0).toBytes());
    assertThrows(IOException.class, () -> loaded.prepareDelivery(file, block, remote, storage));
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    var current = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
    assertArrayEquals(encoded, current.preparedRetirements().get(0).toBytes());
    assertThrows(IOException.class, () -> current.prepareRetirement(candidate));
    org.junit.jupiter.api.Assertions.assertNull(current.planExcessCandidate(file, block, null));
    assertThrows(IOException.class, () -> current.prepareDelivery(file, block, remote, storage));
    org.junit.jupiter.api.Assertions.assertNull(current.nextSealedDelivery());
  }

  @Test
  public void testExcessCandidateUsesFreshSurvivorsAndRejectsFailover() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var firstDn = cluster.getDataNodes().get(0);
    var secondDn = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondDn, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/excess-candidate-only";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 107);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      String remoteStorage = manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID();
      state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, remoteUuid,
          remoteStorage), cluster.getConfiguration(0));
      cluster.triggerBlockReports();
      org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
          null), "RF3 has no spare to remove");
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        String spareUuid = spareDn.getDatanodeUuid();
        state.dispatchSealedDelivery(state.prepareDelivery(file.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID()),
            cluster.getConfiguration(0));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        long tx = state.committedSnapshot().mutationTxId();
        var plan = state.planExcessCandidate(file.getId(), block, spareUuid);
        org.junit.jupiter.api.Assertions.assertNotNull(plan);
        assertEquals(spareUuid, plan.getTarget().getDatanodeUuid());
        assertEquals(3, plan.getSurvivors().size());
        state.revalidateExcessCandidate(plan);
        assertEquals(tx, state.committedSnapshot().mutationTxId(), "planning makes no edit");
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
            firstDn.getDatanodeUuid()), "the only primary rack1 cannot be removed");
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
            remoteUuid), "the only remote cannot be removed");
        var wrong = new ExtendedBlock(block);
        wrong.setNumBytes(block.getNumBytes() + 1);
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), wrong,
            spareUuid));
        markInventoryStale(ns, manager.getDatanode(secondDn.getDatanodeUuid()));
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
            spareUuid), "historical/stale holder is not a survivor");
        assertThrows(IOException.class, () -> state.revalidateExcessCandidate(plan));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var pending = state.prepareDelivery(file.getId(), block, remoteUuid, remoteStorage);
        org.junit.jupiter.api.Assertions.assertNull(state.planExcessCandidate(file.getId(), block,
            spareUuid), "in-flight delivery blocks excess selection");
        state.dispatchSealedDelivery(pending, cluster.getConfiguration(0));
        var beforeFailover = state.planExcessCandidate(file.getId(), block, spareUuid);
        org.junit.jupiter.api.Assertions.assertNotNull(beforeFailover);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(other.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        assertThrows(IOException.class, () -> state.revalidateExcessCandidate(beforeFailover));
        var active = cluster.getNamesystem(1);
        var current = active.getDatacenterAsyncNamespace();
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            long epoch = active.getEditLog().getActiveQJMWriterEpoch();
            for (var dn : cluster.getDataNodes()) {
              current.installedFreshWriterBoot(dn.getDatanodeUuid(), epoch);
            }
            return true;
          } catch (IOException notReady) {
            return false;
          }
        }, 50, 20000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var fresh = current.planExcessCandidate(file.getId(), block, spareUuid);
        org.junit.jupiter.api.Assertions.assertNotNull(fresh);
        assertThrows(IOException.class, () -> current.revalidateExcessCandidate(beforeFailover));
        current.revalidateExcessCandidate(fresh);
        String lostAddress = active.getBlockManager().getDatanodeManager()
            .getDatanode(secondDn.getDatanodeUuid()).getXferAddr();
        cluster.stopDataNode(cluster.getDataNodes().indexOf(secondDn));
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(1), lostAddress);
        assertThrows(IOException.class, () -> current.revalidateExcessCandidate(fresh));
        org.junit.jupiter.api.Assertions.assertNull(current.planExcessCandidate(file.getId(), block,
            spareUuid), "loss of a survivor prevents removing the spare");
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
      }
    }
  }

  @Test
  public void testLiveRemoteDataAndMetadataLossRepairOnSameBoot() throws Exception {
    start(true, 3, true, 8192, false, true, false, 2);
    activateNativePool();
    var firstSource = cluster.getDataNodes().get(0);
    var secondSource = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(secondSource, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/live-remote-loss";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 101);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      String remoteUuid = remoteDn.getDatanodeUuid();
      waitDeliveredCopy(state, remoteUuid);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      String boot = state.installedFreshWriterBoot(remoteUuid,
          ns.getEditLog().getActiveQJMWriterEpoch());
      for (boolean metadata : new boolean[] {false, true}) {
        long revision = remote.localState(block).getRevision();
        var lost = metadata ? org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .FsDatasetTestUtil.getMetaFile(remoteDn.getFSDataset(), pool, block.getLocalBlock())
                .toPath() : remote.localBlockFile(block);
        java.nio.file.Files.delete(lost);
        cluster.triggerBlockReports();
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
        cluster.triggerBlockReports();
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery(),
            "one future report must not cancel accepted delivery observation");
        cluster.triggerBlockReports();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return remote.localState(block).getRevision() > revision
                && java.nio.file.Files.exists(lost) && state.preparedDeliveries().isEmpty();
          } catch (IOException pending) {
            return false;
          }
        }, 50, 30000);
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
        assertEquals(boot, state.installedFreshWriterBoot(remoteUuid,
            ns.getEditLog().getActiveQJMWriterEpoch()));
        assertEquals(1, deliveredCount(state, file.getId()), "same UUID is not a second replica");
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, file.getLastBlock(), true);
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
      }
      long revision = remote.localState(block).getRevision();
      java.nio.file.Files.delete(remote.localBlockFile(block));
      var stopped = stopAndNoticeDead(ns, remoteDn);
      assertTrue(cluster.restartDataNode(stopped));
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        var node = ns.getBlockManager().getDatanodeManager().getDatanode(remoteUuid);
        return node != null && node.isAlive();
      }, 50, 15000);
      var restarted = cluster.getDataNodes().stream()
          .filter(n -> n.getDatanodeUuid().equals(remoteUuid)).findFirst().orElseThrow();
      try (var recovered = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
          restarted, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> recovered.managedEpoch() > 0,
            50, 15000);
        cluster.triggerBlockReports();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return recovered.localState(block).getRevision() > revision
                && state.preparedDeliveries().isEmpty();
          } catch (IOException pending) {
            return false;
          }
        }, 50, 30000);
        assertArrayEquals(bytes,
            java.nio.file.Files.readAllBytes(recovered.localBlockFile(block)));
        assertFalse(boot.equals(state.installedFreshWriterBoot(remoteUuid,
            ns.getEditLog().getActiveQJMWriterEpoch())));
        assertEquals(1, deliveredCount(state, file.getId()));
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        stopAndNoticeDead(ns, firstSource);
        stopAndNoticeDead(ns, secondSource);
        assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path(path)));
        assertTrue(restarted.isDatanodeUp());
      }
    }
  }

  @Test
  public void testLivePrimaryLossNeedsFreshReportsThenRepairsAutomatically() throws Exception {
    start(true, 4, true, 8192, false, true, false, 2);
    activateNativePool();
    var lostDn = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(lostDn, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/live-primary-loss";
      byte[] bytes = new byte[1025];
      java.util.Arrays.fill(bytes, (byte) 97);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var file = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      waitDeliveredCopy(state, remoteDn.getDatanodeUuid());
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> spare.managedEpoch() > 0,
            50, 10000);
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, file.getLastBlock(), true);
        // Actual file loss, with the native map and protected writer label retained.
        java.nio.file.Files.delete(other.localBlockFile(block));
        assertTrue(lostDn.isDatanodeUp());
        cluster.triggerBlockReports();
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery(),
            "first absent report only establishes the floor");
        assertEquals(1, deliveredCount(state, file.getId()));
        cluster.triggerBlockReports();
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery(),
            "one future report might have been in flight at the floor");
        cluster.triggerBlockReports();
        waitDeliveredCopy(state, spareDn.getDatanodeUuid());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
        assertTrue(lostDn.isDatanodeUp());
        assertTrue(state.preparedDeliveries().isEmpty());
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, file.getLastBlock(), true);
        stopAndNoticeDead(ns, cluster.getDataNodes().get(0));
        stopAndNoticeDead(ns, remoteDn);
        assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path(path)));
      }
    }
  }

  @Test
  public void testOriginalUuidRepairAfterRestartCanSendAsImportedCopy() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    var source = cluster.getDataNodes().get(0);
    var original = cluster.getDataNodes().get(1);
    var remoteDn = cluster.getDataNodes().get(2);
    var spareDn = cluster.getDataNodes().get(3);
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(original, pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remoteDn, pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/original-uuid-repair";
      byte[] bytes = new byte[1025];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = (byte) (11 + 43 * i);
      }
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
      }
      var inode = ns.getFSDirectory().getINode(path).asFile();
      var block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      var manager = ns.getBlockManager().getDatanodeManager();
      String remoteUuid = remoteDn.getDatanodeUuid();
      state.dispatchSealedDelivery(state.prepareDelivery(inode.getId(), block, remoteUuid,
          manager.getDatanode(remoteUuid).getStorageInfos()[0].getStorageID()),
          cluster.getConfiguration(0));
      String originalUuid = original.getDatanodeUuid();
      var oldFile = other.localBlockFile(block);
      assertTrue(other.localState(block).isOriginalSealedWriter());
      var originalNode = manager.getDatanode(originalUuid);
      String storage = originalNode.getStorageInfos()[0].getStorageID();
      assertThrows(IOException.class,
          () -> state.prepareDelivery(inode.getId(), block, originalUuid, storage));
      var stopped = stopAndNoticeDead(ns, original);
      // Preserve the writer label but corrupt its finalized pair while offline.
      byte[] damaged = bytes.clone();
      damaged[0] ^= 1;
      java.nio.file.Files.write(oldFile, damaged);
      assertTrue(cluster.restartDataNode(stopped));
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        var node = manager.getDatanode(originalUuid);
        return node != null && node.isAlive();
      }, 50, 15000);
      var restarted = cluster.getDataNodes().stream()
          .filter(n -> n.getDatanodeUuid().equals(originalUuid)).findFirst().orElseThrow();
      try (var repaired = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(restarted, pool);
          var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(spareDn, pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> repaired.managedEpoch() > 0
            && spare.managedEpoch() > 0, 50, 15000);
        var repair = state.prepareDelivery(inode.getId(), block, originalUuid, storage);
        state.dispatchSealedDelivery(repair, cluster.getConfiguration(0));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(repaired.localBlockFile(block)));
        assertTrue(repaired.localState(block).isImportedCopy());
        assertFalse(repaired.localState(block).isOriginalSealedWriter());
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, inode.getLastBlock(), true);
        stopAndNoticeDead(ns, source);
        stopAndNoticeDead(ns, remoteDn);
        String spareUuid = spareDn.getDatanodeUuid();
        var hop = state.prepareDelivery(inode.getId(), block, spareUuid,
            manager.getDatanode(spareUuid).getStorageInfos()[0].getStorageID());
        state.dispatchSealedDelivery(hop, cluster.getConfiguration(0));
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
        assertTrue(state.preparedDeliveries().isEmpty());
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        stopAndNoticeDead(ns, restarted);
        assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path(path)));
      }
    }
  }

  @Test
  public void testNativeSealedRepairRestoresPrimaryRackWithoutLegacyWrite() throws Exception {
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      String path = "/repair-primary-rack";
      byte[] bytes = new byte[1025];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = (byte) (7 + 31 * i);
      }
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixRecord growing;
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
          4096, (short) 3, 4096)) {
        out.write(bytes);
        out.hflush();
        var open = ns.getFSDirectory().getINode(path).asFile();
        growing = state.prefixState(open.getId(), ns.getExtendedBlock(open.getLastBlock()));
      }
      var inode = ns.getFSDirectory().getINode(path).asFile();
      long file = inode.getId();
      var block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      String remoteUuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      var remoteNode = ns.getBlockManager().getDatanodeManager().getDatanode(remoteUuid);
      var delivery = state.prepareDelivery(file, block, remoteUuid,
          remoteNode.getStorageInfos()[0].getStorageID());
      state.dispatchSealedDelivery(delivery, cluster.getConfiguration(0));
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      assertAsyncPlacement(ns, inode.getLastBlock(), true);
      try (var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
          cluster.getDataNodes().get(3), pool)) {
        String spareUuid = cluster.getDataNodes().get(3).getDatanodeUuid();
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            state.installedFreshWriterBoot(spareUuid, ns.getEditLog().getActiveQJMWriterEpoch());
            return spare.managedEpoch() > 0;
          } catch (IOException notReady) {
            return false;
          }
        }, 50, 10000);
        String lostUuid = cluster.getDataNodes().get(1).getDatanodeUuid();
        String lostAddress = ns.getBlockManager().getDatanodeManager()
            .getDatanode(lostUuid).getXferAddr();
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
        assertEquals(0, state.deliveryStatus().get("sealedDeliveryWork"));
        cluster.stopDataNode(1);
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), lostAddress);
        assertAsyncPlacement(ns, inode.getLastBlock(), false);
        var bm = ns.getBlockManager();
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil
            .computeAllPendingWork(bm);
        assertEquals(1, state.deliveryStatus().get("repairHints"));
        assertEquals(0, bm.getPendingReconstructionBlocksCount());
        var repair = state.nextSealedDelivery(1, (slot, length) -> true);
        assertEquals(0, state.deliveryStatus().get("repairHints"));
        assertEquals(spareUuid, repair.getTargetIntent().getMembers().get(0).getDatanodeUuid());
        assertThrows(IOException.class,
            () -> org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt
                .create(growing, null, repair.getTargetIntent()));
        assertEquals("dc1", repair.getTargetIntent().getMembers().get(0).getDatacenter());
        assertEquals("/rack2", repair.getTargetIntent().getMembers().get(0).getRack());
        state.dispatchSealedDelivery(repair, cluster.getConfiguration(0));
        assertTrue(state.preparedDeliveries().isEmpty());
        assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(spare.localBlockFile(block)));
        assertTrue(spare.localState(block).isFinalized());
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertAsyncPlacement(ns, inode.getLastBlock(), true);
        org.junit.jupiter.api.Assertions.assertNull(state.nextSealedDelivery());
        assertEquals(0, state.deliveryStatus().get("sealedDeliveryWork"));
        ns.readLock(RwLockMode.GLOBAL);
        try {
          var record = state.records().get(0);
          var manager = ns.getBlockManager();
          assertEquals(0, record.pendingBytes(manager::getDatacenterAsyncReplicaLocation));
          assertEquals(2, FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes())
              .getLocalCount(), "original pipeline facts must remain immutable");
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "testRepairedInventory");
        }
        ns.readLock(RwLockMode.GLOBAL);
        try {
          assertThrows(IOException.class, () -> ns.getBlockManager().setBlockToken(
              new org.apache.hadoop.hdfs.protocol.LocatedBlock(block,
                    new org.apache.hadoop.hdfs.protocol.DatanodeInfo[0]),
              org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier.AccessMode.WRITE));
        } finally {
          ns.readUnlock(RwLockMode.GLOBAL, "testLegacyWriteStillDenied");
        }
        cluster.rollEditLogAndTail(0);
        cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
        var replayed = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
        assertEquals(2, deliveredCount(replayed, file));
        String sourceAddress = ns.getBlockManager().getDatanodeManager()
            .getDatanode(cluster.getDataNodes().get(0).getDatanodeUuid()).getXferAddr();
        cluster.stopDataNode(0);
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), sourceAddress);
        cluster.stopDataNode(0); // The remaining remote DN; only the repaired primary copy stays.
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), remoteNode.getXferAddr());
        assertArrayEquals(bytes, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
            new org.apache.hadoop.fs.Path(path)));
      }
    }
  }

  @Test
  public void testDirectSpsRefusesProtectedAsyncFileBeforeQueueing() throws Exception {
    externalSpsForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var primary = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> primary.managedEpoch() > 0,
          50, 15000);
      var regular = new Path("/sps-sync-profile");
      try (var out = fs.create(regular, false, 4096, (short) 3, 4096)) {
        out.write(18);
      }
      fs.satisfyStoragePolicy(regular);
      var ns = cluster.getNamesystem(0);
      assertTrue(fs.listXAttrs(regular).contains(XATTR_SATISFY_STORAGE_POLICY));
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var protectedPath = new Path("/sps-protected-async");
      try (var out = fs.create(protectedPath, false, 4096, (short) 3, 4096)) {
        out.write(19);
      }
      long tx = ns.getEditLog().getLastWrittenTxId();
      var refused = assertThrows(IOException.class, () -> fs.satisfyStoragePolicy(protectedPath));
      assertTrue(refused.getMessage().contains("cannot move protected async replicas"));
      assertFalse(fs.listXAttrs(protectedPath).contains(XATTR_SATISFY_STORAGE_POLICY));
      assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
      assertArrayEquals(new byte[]{19},
          org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, protectedPath));
    }
  }

  @Test
  public void testAsyncDecommissionAndMaintenanceWaitForRackRepair() throws Exception {
    adminMonitorForTest = true;
    start(true, 5, true, 8192, false, true, false, 2);
    activateNativePool();
    var datanodes = cluster.getDataNodes();
    var second = datanodes.get(1);
    var remote = datanodes.get(2);
    var spare1 = datanodes.get(3);
    var spare2 = datanodes.get(4);
    try (var primary = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(second, pool);
        var secondary = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(remote, pool)) {
      var ns = cluster.getNamesystem(0);
      var bm = ns.getBlockManager();
      var manager = bm.getDatanodeManager();
      var admin = manager.getDatanodeAdminManager();
      var retiring = manager.getDatanode(datanodes.get(0).getDatanodeUuid());
      var maintenance = manager.getDatanode(second.getDatanodeUuid());
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> primary.managedEpoch() > 0
          && secondary.managedEpoch() > 0, 50, 15000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      Path path = new Path("/async-admin-rack-repair");
      byte[] expected = new byte[1025];
      new java.util.Random(37).nextBytes(expected);
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(expected);
      }
      var state = ns.getDatacenterAsyncNamespace();
      waitDeliveredCopy(state, remote.getDatanodeUuid());
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var block = ns.getExtendedBlock(file.getLastBlock());
      assertAsyncPlacement(ns, file.getLastBlock(), true);
      ns.writeLock(RwLockMode.GLOBAL);
      try {
        admin.startMaintenance(maintenance, Time.now() + 120000);
      } finally {
        ns.writeUnlock(RwLockMode.GLOBAL, "testAsyncMaintenance");
      }
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> maintenance.isInMaintenance()
          || maintenance.getLeavingServiceStatus().getUnderReplicatedBlocks() > 0, 50, 15000);
      assertTrue(maintenance.isEnteringMaintenance(),
          "The last in-service replica on rack2 must be repaired first");
      try (var replacement2 = DatacenterAsyncAuthorityTestPeer
          .activateNativeStorage(spare2, pool)) {
        cluster.triggerHeartbeats();
        waitDeliveredCopy(state, spare2.getDatanodeUuid());
        cluster.triggerBlockReports();
        org.apache.hadoop.test.GenericTestUtils.waitFor(maintenance::isInMaintenance, 50, 15000);
        ns.writeLock(RwLockMode.GLOBAL);
        try {
          admin.startDecommission(retiring);
        } finally {
          ns.writeUnlock(RwLockMode.GLOBAL, "testAsyncDecommission");
        }
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> retiring.isDecommissioned()
            || retiring.getLeavingServiceStatus().getUnderReplicatedBlocks() > 0, 50, 15000);
        assertTrue(retiring.isDecommissionInProgress());
        assertArrayEquals(expected, java.nio.file.Files.readAllBytes(
            replacement2.localBlockFile(block)));
        try (var replacement1 = DatacenterAsyncAuthorityTestPeer
            .activateNativeStorage(spare1, pool)) {
          cluster.triggerHeartbeats();
          waitDeliveredCopy(state, spare1.getDatanodeUuid());
          cluster.triggerBlockReports();
          org.apache.hadoop.test.GenericTestUtils.waitFor(retiring::isDecommissioned, 50, 15000);
          assertAsyncPlacement(ns, file.getLastBlock(), true);
          assertArrayEquals(expected, java.nio.file.Files.readAllBytes(
              replacement1.localBlockFile(block)));
          assertArrayEquals(expected, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
        }
      }
    }
  }

  @Test
  public void testBacklogUsesCurrentReplicasAndRechargesLostRemote() throws Exception {
    start(true, 3, true, 1, false, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var ns = cluster.getNamesystem(0);
      var state = ns.getDatacenterAsyncNamespace();
      for (int i = 0; i < 3; i++) {
        String path = "/current-backlog-" + i;
        try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false,
            4096, (short) 3, 4096)) {
          out.write(new byte[513]);
        }
        long file = ns.getFSDirectory().getINode(path).getId();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return deliveredCount(state, file) == 1;
          } catch (IOException awaitingCredit) {
            return false;
          }
        }, 50, 15000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
      }
      var healthBlock = ns.getBlockManager().getStoredBlock(state.records().get(0)
          .getIdentity().getBlock().getLocalBlock());
      assertAsyncPlacement(ns, healthBlock, true);
      String pending = "/current-backlog-retry";
      String holder = fs.getClient().getClientName();
      var permission = new org.apache.hadoop.fs.permission.PermissionStatus(
          org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
          null, new org.apache.hadoop.fs.permission.FsPermission((short) 0600));
      var stat = ns.startDatacenterAsyncFile(pending, permission, holder, "127.0.0.1",
          EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
          org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      ns.writeLock(RwLockMode.GLOBAL);
      try {
        for (var storage : dn.getStorageInfos()) {
          storage.setBlockContentsStale(true);
        }
      } finally {
        ns.writeUnlock(RwLockMode.GLOBAL, "testStaleInventory");
      }
      assertAsyncPlacement(ns, healthBlock, false);
      assertBacklogRefusesWithoutAllocation(pending, stat.getFileId(), holder);
      assertWriteBacklogSample(ns, 1, 3 * 513, 3);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      String address = dn.getXferAddr();
      var stopped = cluster.stopDataNode(2);
      org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
          cluster.getNameNode(0), address);
      assertAsyncPlacement(ns, healthBlock, false);
      assertBacklogRefusesWithoutAllocation(pending, stat.getFileId(), holder);
      assertWriteBacklogSample(ns, 2, 3 * 513, 3);
      assertTrue(cluster.restartDataNode(stopped));
      cluster.waitActive();
      try (var recovered = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
          cluster.getDataNodes().get(2), pool)) {
        cluster.triggerHeartbeats();
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> recovered.managedEpoch() > 0,
            50, 15000);
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
        assertAsyncPlacement(ns, healthBlock, true);
        var allocated = ns.allocateDatacenterAsyncBlock(pending, stat.getFileId(), holder,
            checksum);
        assertEquals(stat.getFileId(), allocated.reserved().getFileId());
        assertEquals(1, state.allocations().size());
        assertEquals(3, state.records().size());
        assertWriteBacklogSample(ns, 2, 0, 0);
        String primaryUuid = cluster.getDataNodes().get(1).getDatanodeUuid();
        String primaryAddress = ns.getBlockManager().getDatanodeManager()
            .getDatanode(primaryUuid).getXferAddr();
        cluster.stopDataNode(1);
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
            cluster.getNameNode(0), primaryAddress);
        assertAsyncPlacement(ns, healthBlock, false);
      }
    }
  }

  private void assertAsyncPlacement(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo block, boolean expected) {
    var status = org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil
        .asyncPlacementStatus(ns, block);
    assertEquals(expected, status.isPlacementPolicySatisfied(), status.getErrorDescription());
    if (!expected) {
      assertTrue(status.getAdditionalReplicasRequired() > 0);
    }
  }

  private void assertBacklogRefusesWithoutAllocation(String path, long file, String holder)
      throws Exception {
    var ns = cluster.getNamesystem(0);
    var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
        org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
    long graphTx = ns.getDatacenterAsyncNamespace().committedSnapshot().mutationTxId();
    IOException failure = assertThrows(IOException.class,
        () -> ns.allocateDatacenterAsyncBlock(path, file, holder, checksum));
    assertTrue(failure.getMessage().contains("Async backlog capacity exceeded"));
    assertEquals(graphTx, ns.getDatacenterAsyncNamespace().committedSnapshot().mutationTxId());
    assertEquals(0, ns.getFSDirectory().getInode(file).asFile().numBlocks());
    assertTrue(ns.getDatacenterAsyncNamespace().allocations().isEmpty());
  }

  private void assertWriteBacklogSample(FSNamesystem ns, long rejections,
      long bytes, long blocks) throws IOException {
    var status = new com.fasterxml.jackson.databind.ObjectMapper()
        .readTree(ns.collectDatacenterAsyncDelivery());
    assertEquals(rejections, status.path("writeBacklogCapacityRejections").asLong(-1));
    var sample = status.path("writeBacklogBeforeLastAllocation");
    assertTrue(sample.path("sampleTimeMs").asLong() > 0);
    assertTrue(sample.path("graphTxId").asLong() > 0);
    assertEquals(bytes, sample.path("pendingBytes").asLong(-1));
    assertEquals(blocks, sample.path("pendingBlocks").asLong(-1));
    long total = 0;
    for (var dc : sample.path("pendingBytesByDatacenter")) {
      total += dc.asLong();
    }
    assertEquals(bytes, total);
  }

  @Test
  public void testCompletedDeliveryCapacityAndPrefixHistorySurviveRestart() throws Exception {
    preparedLimitForTest = 1;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var state = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      assertEquals(1, state.deliveryStatus().get("maxPreparedAttempts"));
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      try (var out = fs.getClient().createDatacenterAsyncFile("/capacity-pending-control",
          new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3,
          4096, checksum)) {
        out.write(7);
      }
      for (int i = 0; i < 3; i++) {
        assertDeliveryCapacityReleased(remote, i);
      }
      assertEquals(3, state.prefixDeliveryStates().size(), "history must not be discarded");
      cluster.rollEditLogAndTail(0);
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      var standby = cluster.getNamesystem(1).getDatacenterAsyncNamespace();
      assertTrue(standby.preparedDeliveries().isEmpty());
      assertEquals(3, standby.prefixDeliveryStates().size());
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      cluster.triggerHeartbeats();
      long epoch = cluster.getNamesystem(0).getEditLog().getActiveQJMWriterEpoch();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() == epoch
          && other.managedEpoch() == epoch && remote.managedEpoch() == epoch, 50, 15000);
      state = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      assertTrue(state.preparedDeliveries().isEmpty());
      assertEquals(3, state.prefixDeliveryStates().size());
      assertEquals(1, state.deliveryStatus().get("maxPreparedAttempts"));
      fs = cluster.getFileSystem(0);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      assertDeliveryCapacityReleased(remote, 3);
      assertEquals(4, state.prefixDeliveryStates().size());
    }
  }

  private void assertDeliveryCapacityReleased(DatacenterAsyncAuthorityTestPeer remote, int index)
      throws Exception {
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
    String storage = ns.getBlockManager().getDatanodeManager().getDatanode(uuid)
        .getStorageInfos()[0].getStorageID();
    var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
        org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
    String path = "/capacity-prefix-" + index;
    byte[] bytes = new byte[513];
    java.util.Arrays.fill(bytes, (byte) (31 + index));
    long file;
    ExtendedBlock block;
    try (var out = fs.getClient().createDatacenterAsyncFile(path,
        new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
        checksum)) {
      out.write(bytes);
      out.hflush();
      var inode = ns.getFSDirectory().getINode(path).asFile();
      file = inode.getId();
      block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
      var prefix = state.prepareGrowingDelivery(file, block, uuid, storage);
      state.dispatchPrefixDelivery(prefix, cluster.getConfiguration(0));
      assertEquals(1, state.preparedDeliveries().size());
      assertEquals(index + 1, state.prefixDeliveryStates().size());
      var control = ns.getFSDirectory().getINode("/capacity-pending-control").asFile();
      long tx = ns.getEditLog().getLastWrittenTxId();
      assertThrows(IOException.class, () -> state.prepareDelivery(control.getId(),
          ns.getExtendedBlock(control.getLastBlock()), uuid, storage));
      assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
    }
    var sealed = state.prepareDelivery(file, block, uuid, storage);
    state.dispatchSealedDelivery(sealed, cluster.getConfiguration(0));
    assertTrue(state.preparedDeliveries().isEmpty());
    long tx = ns.getEditLog().getLastWrittenTxId();
    state.dispatchSealedDelivery(sealed, cluster.getConfiguration(0));
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId(), "completed retry must not add edits");
    if (index == 0) {
      var fresh = state.prepareDelivery(file, block, uuid, storage);
      assertEquals(1, state.preparedDeliveries().size());
      assertThrows(IOException.class,
          () -> state.dispatchSealedDelivery(sealed, cluster.getConfiguration(0)));
      long pendingTx = ns.getEditLog().getLastWrittenTxId();
      state.dispatchSealedDelivery(fresh, cluster.getConfiguration(0));
      assertTrue(ns.getEditLog().getLastWrittenTxId() > pendingTx,
          "unchanged credit must still journal completion of the fresh attempt");
      assertTrue(state.preparedDeliveries().isEmpty());
    }
    assertEquals(1, deliveredCount(state, file));
    assertArrayEquals(bytes, java.nio.file.Files.readAllBytes(remote.localBlockFile(block)));
  }

  private void assertReleasedStagingPayload(java.nio.file.Path directory) throws Exception {
    org.apache.hadoop.test.GenericTestUtils.waitFor(() ->
        !java.nio.file.Files.exists(directory.resolve("data"))
            && !java.nio.file.Files.exists(directory.resolve("meta")), 10, 5000);
    assertFalse(java.nio.file.Files.exists(directory.resolve("native")));
    assertTrue(java.nio.file.Files.exists(directory.resolve("intent")));
    assertTrue(java.nio.file.Files.exists(directory.resolve("verified")));
  }

  private void assertDeliveryTransportMetrics(long expectedPayload) throws Exception {
    var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
    long payload = 0;
    long framed = 0;
    long waited = 0;
    for (var dn : cluster.getDataNodes()) {
      var info = mapper.readTree(dn.getDatacenterAsyncDeliveryResources());
      assertEquals(1, info.get("maxConcurrentTransfers").asInt());
      assertEquals(262144, info.get("bandwidthBytesPerSecond").asLong());
      assertTrue(info.get("activeTransfers").asInt() <= 1);
      payload += info.get("completedPayloadBytes").asLong();
      framed += info.get("completedFrameBytes").asLong();
      waited += info.get("throttleWaitNanos").asLong();
      assertTrue(info.get("reservedFrameBytes").asLong()
          >= info.get("completedFrameBytes").asLong());
    }
    assertTrue(payload >= expectedPayload);
    assertTrue(framed > payload);
    assertTrue(waited > 0);
    var beans = java.lang.management.ManagementFactory.getPlatformMBeanServer();
    var names = beans.queryNames(new javax.management.ObjectName(
        "Hadoop:service=DataNode,name=DataNodeInfo*"), null);
    assertFalse(names.isEmpty());
    for (var name : names) {
      assertTrue(((String) beans.getAttribute(name, "DatacenterAsyncDeliveryResources"))
          .contains("completedFrameBytes"));
    }
  }

  @Test
  public void testIncomingQuotaCountsVerifiedStagingAcrossDnRestart() throws Exception {
    incomingQuotaForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[8192];
      for (int n = 0; n < data.length; n++) {
        data[n] = (byte) (n * 19 + 3);
      }
      var path = new org.apache.hadoop.fs.Path("/incoming-quota");
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var first = ns.getExtendedBlock(file.getBlocks()[0]);
      var second = ns.getExtendedBlock(file.getBlocks()[1]);
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      String storage = ns.getBlockManager().getDatanodeManager().getDatanode(uuid)
          .getStorageInfos()[0].getStorageID();
      var a = state.prepareDelivery(file.getId(), first, uuid, storage);
      var b = state.prepareDelivery(file.getId(), second, uuid, storage);
      byte[] ga = state.issueDeliveryStageGrant(a, Time.now() + 30000);
      byte[] gb = state.issueDeliveryStageGrant(b, Time.now() + 30000);
      java.nio.file.Path retained;
      try (var stage = remote.openDeliveryStage(a.getTargetIntent(), ga)) {
        retained = stage.getDirectory();
        assertThrows(IOException.class, () -> remote.openDeliveryStage(b.getTargetIntent(), gb));
        byte[] cut = java.util.Arrays.copyOf(data, 4096);
        stage.append(0, cut, deliveryChecksums(a.getTargetIntent().getChecksum(), cut));
        stage.finish(); // Deliberately verified but not published: fixture must remain retained.
        var info = new com.fasterxml.jackson.databind.ObjectMapper().readTree(
            cluster.getDataNodes().get(2).getDatacenterAsyncIncomingResources());
        assertTrue(info.get("activeReservedBytes").asLong() > 8192);
      }
      var full = assertThrows(IOException.class,
          () -> remote.openDeliveryStage(b.getTargetIntent(), gb));
      assertTrue(full.getMessage().contains("quota"));
      assertTrue(java.nio.file.Files.exists(retained.resolve("data")));
      assertTrue(cluster.restartDataNode(2));
      cluster.waitActive();
      awaitStatusAuthority(ns);
      try (var restarted = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
          cluster.getDataNodes().get(2), pool)) {
        var fresh = state.prepareDelivery(file.getId(), second, uuid, storage);
        byte[] grant = state.issueDeliveryStageGrant(fresh, Time.now() + 30000);
        var stillFull = assertThrows(IOException.class,
            () -> restarted.openDeliveryStage(fresh.getTargetIntent(), grant));
        assertTrue(stillFull.getMessage().contains("quota"));
        var info = new com.fasterxml.jackson.databind.ObjectMapper().readTree(
            cluster.getDataNodes().get(2).getDatacenterAsyncIncomingResources());
        assertEquals(0, info.get("activeReceiverScopes").asInt());
        assertEquals(0, info.get("activeReservedBytes").asLong());
        assertTrue(info.get("lastRetainedScanComplete").asBoolean());
        assertTrue(info.get("lastRetainedBytes").asLong() >= 4096);
        assertTrue(info.get("retainedObservedAtMs").asLong() > 0);
        assertEquals(2, state.preparedDeliveries().size());
        assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
      }
    }
  }

  @Test
  public void testPublishedStagingCleanupRecoversDuringQuotaAdmissionAfterDnRestart()
      throws Exception {
    incomingQuotaForTest = true;
    cleanupStagingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      var state = ns.getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[8192];
      for (int n = 0; n < data.length; n++) {
        data[n] = (byte) (n * 19 + 3);
      }
      var path = new org.apache.hadoop.fs.Path("/incoming-quota");
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data);
      }
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      var first = ns.getExtendedBlock(file.getBlocks()[0]);
      var second = ns.getExtendedBlock(file.getBlocks()[1]);
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      String storage = ns.getBlockManager().getDatanodeManager().getDatanode(uuid)
          .getStorageInfos()[0].getStorageID();
      var a = state.prepareDelivery(file.getId(), first, uuid, storage);
      var b = state.prepareDelivery(file.getId(), second, uuid, storage);
      byte[] ga = state.issueDeliveryPublicationGrant(a, Time.now() + 30000);
      byte[] gb = state.issueDeliveryStageGrant(b, Time.now() + 30000);
      java.nio.file.Path retained;
      var stage = remote.openDeliveryStage(a.getTargetIntent(), ga);
      retained = stage.getDirectory();
      try {
        byte[] cut = java.util.Arrays.copyOf(data, 4096);
        stage.append(0, cut, deliveryChecksums(a.getTargetIntent().getChecksum(), cut));
        stage.finish();
        remote.publishDeliveryForTest(stage); // Deliberately lose the result before NN credit.
        try (var fault = DatacenterAsyncAuthorityTestPeer.failPublishedStagingCleanup()) {
          assertThrows(IOException.class, stage::close);
        }
      } finally {
        stage.close();
      }
      assertTrue(java.nio.file.Files.exists(retained.resolve("publication-complete")));
      assertTrue(java.nio.file.Files.exists(retained.resolve("data")));
      assertEquals(0, deliveredCount(state, file.getId()));
      assertTrue(cluster.restartDataNode(2));
      cluster.waitActive();
      awaitStatusAuthority(ns);
      try (var restarted = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
          cluster.getDataNodes().get(2), pool)) {
        var fresh = state.prepareDelivery(file.getId(), second, uuid, storage);
        byte[] grant = state.issueDeliveryStageGrant(fresh, Time.now() + 30000);
        try (var admitted = restarted.openDeliveryStage(fresh.getTargetIntent(), grant)) {
          assertFalse(java.nio.file.Files.exists(retained));
        }
        assertFalse(java.nio.file.Files.exists(retained));
        assertArrayEquals(java.util.Arrays.copyOf(data, 4096),
            java.nio.file.Files.readAllBytes(restarted.localBlockFile(first)));
        var info = new com.fasterxml.jackson.databind.ObjectMapper().readTree(
            cluster.getDataNodes().get(2).getDatacenterAsyncIncomingResources());
        assertEquals(0, info.get("activeReceiverScopes").asInt());
        assertEquals(0, info.get("activeReservedBytes").asLong());
        assertTrue(info.get("lastRetainedScanComplete").asBoolean());
        assertEquals(1, info.get("recoveredPublishedStages").asInt());
        assertEquals(1, info.get("compactedPublishedStages").asInt());
        assertTrue(info.get("retainedObservedAtMs").asLong() > 0);
        assertEquals(2, state.preparedDeliveries().size());
        var nativeCopy = restarted.localBlockFile(first);
        var originalTime = java.nio.file.Files.getLastModifiedTime(nativeCopy);
        var retry = state.prepareDelivery(file.getId(), first, uuid, storage);
        state.dispatchSealedDelivery(retry, cluster.getConfiguration(0));
        assertEquals(originalTime, java.nio.file.Files.getLastModifiedTime(nativeCopy));
        assertEquals(1, deliveredCount(state, file.getId()));
        assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
      }
    }
  }

  @Test
  public void testAuthenticatedWriterFreezeRpcWaitsDrainAndBindsExactNonce() throws Exception {
    writerFreezeForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-freeze-wire");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      AutoCloseable held = null;
      var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
      try {
        out.write(new byte[513]);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file.getId(), holder,
            block, java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = uuid.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
        var dn = cluster.getDataNodes().stream().filter(n -> n.getDatanodeUuid().equals(uuid))
            .findFirst().orElseThrow();
        var request = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
            block, uuid, 30);
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterFreeze(path.toString(),
            file.getId(), "wrong-holder", block, uuid, 30));
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            target, cluster.getConfiguration(0), 10000, false)) {
          dn.getConf().setBoolean("dfs.datanode.datacenter.async.writer.freeze.enabled", false);
          assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(request.toBytes()));
          dn.getConf().setBoolean("dfs.datanode.datacenter.async.writer.freeze.enabled", true);
          assertWriterFreezeBadRequestsRefused(ns, rpc, request);
          held = selected.retainPacketWriter(block.getBlockId());
          var timeout = assertThrows(IOException.class,
              () -> rpc.freezeDatacenterAsyncWriter(request.toBytes()));
          assertTrue(timeout.getMessage().contains("has not drained"));
          var longWait = ns.prepareDatacenterAsyncWriterFreeze(path.toString(),
              file.getId(), holder,
              block, uuid, 5000);
          var future = executor.submit(() -> rpc.freezeDatacenterAsyncWriter(longWait.toBytes()));
          org.apache.hadoop.test.GenericTestUtils.waitFor(
              () -> selected.writerFreezeAvailable() == 0, 10, 5000);
          var busy = assertThrows(IOException.class,
              () -> rpc.freezeDatacenterAsyncWriter(request.toBytes()));
          assertTrue(busy.getMessage().contains("concurrency exhausted"));
          assertThrows(java.util.concurrent.TimeoutException.class,
              () -> future.get(30, java.util.concurrent.TimeUnit.MILLISECONDS));
          held.close();
          held = null;
          byte[] receipt = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
          ns.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
              longWait, receipt);
          byte[] retry = rpc.freezeDatacenterAsyncWriter(longWait.toBytes());
          ns.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
              longWait, retry); // Lost result retry: no new WRITE, credit or head edit.
          var fresh = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
              block, uuid, 5000);
          assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterDrain(path.toString(),
              file.getId(), holder, block, fresh, receipt));
          assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterDrain(path.toString(),
              file.getId(), "wrong-holder", block, longWait, receipt));
          var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
              receipt, DatacenterAsyncProof.Purpose.WRITER_DRAINED_RECEIPT);
          assertFalse(proof.getClaims().getSync());
          assertThrows(IOException.class, () -> proof.requirePacketWriter(longWait.getCommand()
              .getIntent(), uuid, longWait.getCommand().getReceiver().getStorageId(),
              longWait.getCommand().getBoot()));
          assertTrue(ns.getDatacenterAsyncNamespace().records().isEmpty());
          assertEquals(513, java.nio.file.Files.size(selected.localBlockFile(block)));
          assertArrayEquals(head.toBytes(), ns.getDatacenterAsyncNamespace()
              .writerRecovery(file.getId(), block).toBytes());
          assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
              .issueInitialWriterGrant(head.getSource(), false, Time.now() + 30000));
        }
      } finally {
        if (held != null) {
          held.close();
        }
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
        try {
          out.close();
        } catch (IOException expected) {
          // No successor WRITE is enabled by drain receipt29.
        }
      }
    }
  }

  private void assertWriterFreezeBadRequestsRefused(FSNamesystem ns,
      org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB rpc,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request request)
      throws Exception {
    var command = request.getCommand();
    byte[] bad = request.getGrant();
    bad[bad.length - 1] ^= 1;
    var corrupt = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze
        .Request(command, bad);
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(corrupt.toBytes()));
    byte[] hash = command.getHeadDigest();
    hash[0] ^= 1;
    var changed = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
        command.getIntent(), hash, command.getOperationId(), command.getEpoch(),
        command.getReceiver(), command.getBoot(), command.getObservation(),
        java.util.UUID.randomUUID().toString(), command.getWaitMillis());
    var forged = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze
        .Request(changed, request.getGrant());
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(forged.toBytes()));
    byte[] wrongRole = ns.getBlockManager().getBlockTokenSecretManager()
        .generateDatacenterAsyncProof(
        DatacenterAsyncProof.sourceInspectionGrant(command.getIntent(), command.getEpoch(), false),
            Time.now() + 30000);
    var wrong = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze
        .Request(command, wrongRole);
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(wrong.toBytes()));
    byte[] trailing = java.util.Arrays.copyOf(request.toBytes(), request.toBytes().length + 1);
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(trailing));
  }

  @Test
  public void testRebootBarrierBeforeAnyDrainPreservesDataAndExcludesCurrentWriter()
      throws Exception {
    writerFreezeForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-reboot-before-freeze");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] data = new byte[513];
        for (int n = 0; n < data.length; n++) {
          data[n] = (byte) (n * 29 + 3);
        }
        out.write(data);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file.getId(), holder,
            block, java.util.UUID.randomUUID().toString(), 513, 1025);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = uuid.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var oldPacket = selected.activePacketRequest(block.getBlockId());
        var original = selected.localBlockFile(block);
        var metadata = original.getParent().resolve(org.apache.hadoop.hdfs.server.datanode
            .DatanodeUtil.getMetaName(block.getBlockName(), block.getGenerationStamp()));
        byte[] originalMeta = java.nio.file.Files.readAllBytes(metadata);
        var same = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
            block, uuid, 5000); // Do NOT execute: old writer is active when DN stops.
        assertFalse(same.getCommand().isRebootFenced());
        assertEquals(1, java.nio.ByteBuffer.wrap(same.getCommand().toBytes()).getInt(4));
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        var restartedDn = cluster.getDataNodes().stream()
            .filter(dn -> dn.getDatanodeUuid().equals(uuid)).findFirst().orElseThrow();
        try (var restarted = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(restartedDn,
            pool)) {
          assertThrows(IOException.class, () -> restarted.replayPacketAdmission(oldPacket));
          var request = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
              block, uuid, 5000);
          assertTrue(request.getCommand().isRebootFenced());
          assertEquals(2, java.nio.ByteBuffer.wrap(request.getCommand().toBytes()).getInt(4));
          assertArrayEquals(same.getCommand().getIntent().toBytes(),
              request.getCommand().getIntent().toBytes());
          byte[] mislabeled = request.getCommand().toBytes();
          java.nio.ByteBuffer.wrap(mislabeled).putInt(4, 1);
          assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterFreeze.fromBytes(mislabeled));
          var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
          try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
              target, cluster.getConfiguration(0), 10000, false)) {
            assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(same.toBytes()));
            // Test-only valid master capability seeds a current context, not native DATA/NN state.
            try (var current = holdCurrentWriterForRebootTest(ns, head, request, restarted)) {
              var refusal = assertThrows(IOException.class,
                  () -> rpc.freezeDatacenterAsyncWriter(request.toBytes()));
              assertTrue(refusal.getMessage().contains("Current incarnation writer exists"));
              current.check(); // Reboot command must NOT cancel the different current context.
            }
            byte[] receipt = rpc.freezeDatacenterAsyncWriter(request.toBytes());
            ns.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
                request, receipt);
            byte[] retry = rpc.freezeDatacenterAsyncWriter(request.toBytes());
            ns.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
                request, retry);
          }
          qualifyFrozenWriterPhysicalInspection(restartedDn, head,
              request.getCommand().getReceiver().getStorageId(), original, metadata, data);
          assertArrayEquals(data, java.nio.file.Files.readAllBytes(original));
          assertArrayEquals(originalMeta, java.nio.file.Files.readAllBytes(metadata));
          assertThrows(IOException.class, () -> restarted.localBlockFile(block));
          assertTrue(ns.getDatacenterAsyncNamespace().records().isEmpty());
          assertArrayEquals(head.toBytes(), ns.getDatacenterAsyncNamespace()
              .writerRecovery(file.getId(), block).toBytes());
          assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
              .issueInitialWriterGrant(head.getSource(), false, Time.now() + 30000));
        }
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Barrier outcome does not publish raw pending bytes or resume the stream.
        }
      }
    }
  }

  private void qualifyFrozenWriterPhysicalInspection(
      org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      String storage, java.nio.file.Path dataFile, java.nio.file.Path metaFile, byte[] data)
      throws Exception {
    byte[] meta = java.nio.file.Files.readAllBytes(metaFile);
    var dataTime = java.nio.file.Files.getLastModifiedTime(dataFile);
    var metaTime = java.nio.file.Files.getLastModifiedTime(metaFile);
    assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256").digest(data),
        org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
            .DatacenterAsyncPrefixPublicationTestPeer.inspectFrozenWriter(dn, head, storage, 513));
    assertEquals(dataTime, java.nio.file.Files.getLastModifiedTime(dataFile));
    assertEquals(metaTime, java.nio.file.Files.getLastModifiedTime(metaFile));
    for (long cut : new long[]{0, 512, 514, 1026}) {
      assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
          .DatacenterAsyncPrefixPublicationTestPeer.inspectFrozenWriter(dn, head, storage, cut));
    }
    byte[] larger = java.util.Arrays.copyOf(data, 1025);
    for (int n = 513; n < larger.length; n++) {
      larger[n] = (byte) (n * 17);
    }
    var checksum = head.getSource().getPipelineIntent().getChecksum();
    var bytes = new java.io.ByteArrayOutputStream();
    try (var sums = new java.io.DataOutputStream(bytes)) {
      sums.writeShort(org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader
          .DATACENTER_ASYNC_VERSION);
      checksum.writeHeader(sums);
      for (int n = 0; n < larger.length; n += checksum.getBytesPerChecksum()) {
        checksum.reset();
        checksum.update(larger, n, Math.min(checksum.getBytesPerChecksum(), larger.length - n));
        sums.writeInt((int) checksum.getValue());
      }
    }
    try {
      // TEST-ONLY raw tail and matching CRC; no live writer/persisted successor is installed.
      java.nio.file.Files.write(dataFile, larger);
      java.nio.file.Files.write(metaFile, bytes.toByteArray());
      for (int cut : new int[]{513, 1025}) {
        assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256").digest(
            java.util.Arrays.copyOf(larger, cut)), org.apache.hadoop.hdfs.server.datanode
            .fsdataset.impl.DatacenterAsyncPrefixPublicationTestPeer.inspectFrozenWriter(
                dn, head, storage, cut));
      }
      larger[700] ^= 1;
      java.nio.file.Files.write(dataFile, larger);
      assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
          .DatacenterAsyncPrefixPublicationTestPeer.inspectFrozenWriter(dn, head, storage, 513));
    } finally {
      java.nio.file.Files.write(dataFile, data);
      java.nio.file.Files.write(metaFile, meta);
    }
  }

  private org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext
      holdCurrentWriterForRebootTest(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request request,
      DatacenterAsyncAuthorityTestPeer receiver) throws Exception {
    var source = head.getSource().getPipelineIntent();
    var members = new java.util.ArrayList<DatacenterAsyncPipelineIntent.Member>();
    for (var old : source.getMembers()) {
      String boot = old.getDatanodeUuid().equals(
          request.getCommand().getReceiver().getDatanodeUuid())
          ? request.getCommand().getBoot() : old.getBootId();
      members.add(new DatacenterAsyncPipelineIntent.Member(old.getDatanodeUuid(),
          old.getStorageId(), boot, old.getRack(), old.getDatacenter()));
    }
    var current = DatacenterAsyncPipelineIntent.create(source.getFileId(), source.getCapacity(),
        request.getCommand().getEpoch(), java.util.UUID.randomUUID().toString(),
        java.util.UUID.randomUUID().toString(), source.getContractDigest(), source.getReplication(),
        members, source.getChecksum());
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    long deadline = Time.now() + 30000;
    var token = keys.generateDatacenterAsyncTransportToken(
        org.apache.hadoop.security.UserGroupInformation.getCurrentUser().getShortUserName(),
        current, deadline);
    byte[] grant = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeAttemptGrant(
        current, false), deadline);
    var targets = new org.apache.hadoop.hdfs.protocol.DatanodeInfo[members.size()];
    for (int n = 0; n < targets.length; n++) {
      targets[n] = ns.getBlockManager().getDatanodeManager()
          .getDatanode(members.get(n).getDatanodeUuid());
    }
    return receiver.holdPacketAdmission(DatacenterAsyncAuthorityTestPeer.packetRequest(current,
        token, grant, "qualification-current-writer", targets));
  }

  @Test
  public void testWriterFreezeReauthorizesAfterHaAndAfterDnRestart() throws Exception {
    writerFreezeForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-freeze-ha");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        out.write(new byte[513]);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file.getId(), holder,
            block, java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
        var request = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
            block, uuid, 5000);
        byte[] first;
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            target, cluster.getConfiguration(0), 10000, false)) {
          first = rpc.freezeDatacenterAsyncWriter(request.toBytes());
        }
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterDrain(
            path.toString(), file.getId(), holder, block, request, first));
        var fresh = active.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(), holder,
            block, uuid, 5000);
        assertTrue(fresh.getCommand().getEpoch() > request.getCommand().getEpoch());
        assertArrayEquals(request.getCommand().getIntent().toBytes(),
            fresh.getCommand().getIntent().toBytes());
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            target, cluster.getConfiguration(0), 10000, false)) {
          assertThrows(IOException.class,
              () -> rpc.freezeDatacenterAsyncWriter(request.toBytes()));
          byte[] receipt = rpc.freezeDatacenterAsyncWriter(fresh.toBytes());
          active.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
              fresh, receipt);
        }
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        var reboot = active.prepareDatacenterAsyncWriterFreeze(path.toString(), file.getId(),
            holder, block, uuid, 5000);
        assertTrue(reboot.getCommand().isRebootFenced());
        assertFalse(fresh.getCommand().isRebootFenced());
        assertFalse(reboot.getCommand().getBoot().equals(fresh.getCommand().getBoot()));
        assertArrayEquals(fresh.getCommand().getIntent().toBytes(),
            reboot.getCommand().getIntent().toBytes());
        var rebootTarget = active.getBlockManager().getDatanodeManager().getDatanode(uuid);
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            rebootTarget, cluster.getConfiguration(1), 10000, false)) {
          assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriter(fresh.toBytes()));
          byte[] receipt = rpc.freezeDatacenterAsyncWriter(reboot.toBytes());
          active.verifyDatacenterAsyncWriterDrain(path.toString(), file.getId(), holder, block,
              reboot, receipt);
        }
        assertArrayEquals(head.toBytes(), active.getDatacenterAsyncNamespace()
            .writerRecovery(file.getId(), block).toBytes());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // No writable successor is installed by either barrier mode.
        }
      }
    }
  }

  private static final class WriterEvidenceForTests {
    private final java.util.List<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Request> requests = new java.util.ArrayList<>();
    private final java.util.List<byte[]> responses = new java.util.ArrayList<>();
  }

  private WriterEvidenceForTests collectWriterEvidence(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head)
      throws Exception {
    var evidence = new WriterEvidenceForTests();
    long file = head.getSource().getFileId();
    var block = head.getSource().getAllocatedBlock();
    if (resumedWriterOverWire) {
      freezeWriterPipelineViaRpc(ns, path, holder, head);
    }
    for (var member : head.getSource().getPipelineIntent().getMembers()) {
      if (!resumedWriterOverWire) {
        var barrier = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder, block,
            member.getDatanodeUuid(), 5000);
        var target = ns.getBlockManager().getDatanodeManager()
            .getDatanode(member.getDatanodeUuid());
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            target, cluster.getConfiguration(0), 10000, false)) {
          ns.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block, barrier,
              rpc.freezeDatacenterAsyncWriter(barrier.toBytes()), 0);
        }
      }
      var request = ns.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder, block,
          member.getDatanodeUuid(), head.getAcknowledged());
      evidence.requests.add(request);
      evidence.responses.add(callWriterInspection(ns, request));
    }
    return evidence;
  }

  private void freezeWriterPipelineViaRpc(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head)
      throws Exception {
    long file = head.getSource().getFileId();
    var block = head.getSource().getAllocatedBlock();
    String operation = head.getOperationId();
    var source = head.getSource().getPipelineIntent();
    var rpc = fs.getClient().getNamenode();
    var state = ns.getDatacenterAsyncNamespace();
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriterPipeline(
        path.toString(), file, holder + "-other", block, operation));
    assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriterPipeline(
        path.toString(), file, holder, block, java.util.UUID.randomUUID().toString()));
    assertTrue(state.writerBarriers(file, block).isEmpty());
    var second = cluster.getDataNodes().get(writerNodeIndex(source.getMembers().get(1)
        .getDatanodeUuid()));
    String freezeEnabled = "dfs.datanode.datacenter.async.writer.freeze.enabled";
    second.getConf().setBoolean(freezeEnabled, false);
    try {
      assertThrows(IOException.class, () -> rpc.freezeDatacenterAsyncWriterPipeline(
          path.toString(), file, holder, block, operation));
    } finally {
      second.getConf().setBoolean(freezeEnabled, true);
    }
    var partial = state.writerBarriers(file, block);
    assertEquals(1, partial.size());
    assertEquals(1, partial.get(0).getRevision());
    rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), file, holder, block, operation);
    var complete = state.writerBarriers(file, block);
    assertEquals(2, complete.size());
    assertEquals(1, complete.get(1).getRevision());
    assertArrayEquals(partial.get(0).toBytes(), complete.get(0).toBytes());
    long tx = ns.getEditLog().getLastWrittenTxId();
    rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), file, holder, block, operation);
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
      preparePublicationSuccessor(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head)
      throws Exception {
    var source = head.getSource();
    long file = source.getFileId();
    var block = source.getAllocatedBlock();
    String attempt = java.util.UUID.randomUUID().toString();
    if (!resumedWriterOverWire) {
      var inspected = collectWriterEvidence(ns, path, holder, head);
      return ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder, block,
          attempt, inspected.requests, inspected.responses);
    }
    String operation = head.getOperationId();
    var rpc = fs.getClient().getNamenode();
    assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterSuccessor(
        path.toString(), file, holder, block, operation, attempt)); // No committed freeze.
    freezeWriterPipelineViaRpc(ns, path, holder, head);
    var state = ns.getDatacenterAsyncNamespace();
    long before = ns.getEditLog().getLastWrittenTxId();
    var tail = source.getPipelineIntent().getMembers().get(1);
    var second = cluster.getDataNodes().get(writerNodeIndex(tail.getDatanodeUuid()));
    String freezeEnabled = "dfs.datanode.datacenter.async.writer.freeze.enabled";
    second.getConf().setBoolean(freezeEnabled, false);
    try {
      assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterSuccessor(
          path.toString(), file, holder, block, operation, attempt));
    } finally {
      second.getConf().setBoolean(freezeEnabled, true);
    }
    assertTrue(state.writerSuccessor(file, block) == null);
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    rpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder, block, operation,
        attempt);
    var decision = state.writerSuccessor(file, block);
    assertEquals(head.getAcknowledged(), decision.getCut());
    assertTrue(decision.getTarget().getAllocatedBlock().getGenerationStamp()
        > block.getGenerationStamp());
    long committed = ns.getEditLog().getLastWrittenTxId();
    assertTrue(committed > before && ns.getEditLog().getSyncTxId() >= committed);
    rpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder, block, operation,
        attempt);
    assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterSuccessor(
        path.toString(), file, holder, block, operation, java.util.UUID.randomUUID().toString()));
    assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
    return decision;
  }

  private static final class WriterPreparedForTests {
    private final java.util.List<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterTransitionCommand.Request> requests = new java.util.ArrayList<>();
    private final java.util.List<byte[]> receipts = new java.util.ArrayList<>();
  }

  private WriterPreparedForTests collectWriterPrepared(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision)
      throws Exception {
    var result = new WriterPreparedForTests();
    var source = decision.getHead().getSource();
    for (var member : decision.getTarget().getPipelineIntent().getMembers()) {
      var request = ns.prepareDatacenterAsyncWriterTransition(path.toString(), source.getFileId(),
          holder, source.getAllocatedBlock(), member.getDatanodeUuid(), 5000);
      result.requests.add(request);
      result.receipts.add(callWriterPrepare(ns, request));
    }
    return result;
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
      preparePublicationTarget(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision)
      throws Exception {
    var source = decision.getHead().getSource();
    long file = source.getFileId();
    var block = source.getAllocatedBlock();
    if (!resumedWriterOverWire) {
      var prepared = collectWriterPrepared(ns, path, holder, decision);
      return ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
          prepared.requests, prepared.receipts);
    }

    String operation = decision.getHead().getOperationId();
    var intent = decision.getTarget().getPipelineIntent();
    String attempt = intent.getAttemptId();
    var rpc = fs.getClient().getNamenode();
    var state = ns.getDatacenterAsyncNamespace();
    var head = intent.getMembers().get(0);
    var tail = intent.getMembers().get(1);
    var headPeer = writerPeer(head.getDatanodeUuid());
    var store = headPeer.writerTransitionStore(head.getStorageId());
    assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterTarget(
        path.toString(), file, holder, block, operation, java.util.UUID.randomUUID().toString()));
    long before = ns.getEditLog().getLastWrittenTxId();
    var second = cluster.getDataNodes().get(writerNodeIndex(tail.getDatanodeUuid()));
    String enabled = "dfs.datanode.datacenter.async.writer.transition.enabled";
    second.getConf().setBoolean(enabled, false);
    try {
      assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterTarget(
          path.toString(), file, holder, block, operation, attempt));
    } finally {
      second.getConf().setBoolean(enabled, true);
    }
    byte[] prepared = store.readWriterTransition(block.getBlockId()).toBytes();
    assertFalse(headPeer.reportsReplica(block.getBlockId()));
    assertTrue(state.writerTarget(file, block) == null);
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    rpc.prepareDatacenterAsyncWriterTarget(path.toString(), file, holder, block, operation,
        attempt);
    var target = state.writerTarget(file, block);
    assertEquals(1, target.getRevision());
    assertArrayEquals(prepared, store.readWriterTransition(block.getBlockId()).toBytes());
    assertFalse(writerPeer(tail.getDatanodeUuid()).reportsReplica(block.getBlockId()));
    long committed = ns.getEditLog().getLastWrittenTxId();
    assertEquals(before + 1, committed);
    assertTrue(ns.getEditLog().getSyncTxId() >= committed);
    rpc.prepareDatacenterAsyncWriterTarget(path.toString(), file, holder, block, operation,
        attempt);
    assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
    return target;
  }

  @Test
  public void testOrdinaryAsyncOutputRecoversBeforeFirstAck() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      assertFirstAckRecovery(ns, new Path("/ordinary-async-first-ack"));
      assertFirstAckRecovery(ns, new Path("/ordinary-async-first-ack-next"));
    }
  }

  private void assertFirstAckRecovery(FSNamesystem ns, Path path) throws Exception {
    var original = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    var lost = new java.util.concurrent.atomic.AtomicBoolean();
    var data = new byte[513];
    new java.util.Random(21L).nextBytes(data);
    var source = new java.util.concurrent.atomic.AtomicReference<ExtendedBlock>();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void delaySendingAckToUpstream(String upstream) throws IOException {
            if (lost.compareAndSet(false, true)) {
              var file = ns.getFSDirectory().getINode(path.toString()).asFile();
              source.set(new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock())));
              throw new IOException("Test loss of the first pipeline acknowledgment");
            }
          }
        });
    try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
      out.write(data);
      out.hsync();
      assertRecoveredWriterCheckpoint(ns, path, data.length, 18);
    } finally {
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(original);
    }
    assertTrue(lost.get());
    var file = ns.getFSDirectory().getINode(path.toString()).asFile();
    var successor = ns.getDatacenterAsyncNamespace().writerSuccessor(file.getId(),
        source.get());
    assertEquals(0, successor.getHead().getAcknowledged());
    assertEquals(0, successor.getCut());
    assertTrue(file.getLastBlock().getGenerationStamp() > source.get().getGenerationStamp());
    try (var in = fs.open(path)) {
      assertArrayEquals(data, in.readAllBytes());
    }
  }

  @Test
  public void testSecondWriterPublicationSurvivesImageAndFailover() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-second-recovery-intent");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        var original = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
        var lost = new java.util.concurrent.atomic.AtomicBoolean();
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
            new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
              @Override
              public void delaySendingAckToUpstream(String upstream) throws IOException {
                if (lost.compareAndSet(false, true)) {
                  throw new IOException("Test first recovery before a second recovery intent");
                }
              }
            });
        try {
          out.write(new byte[513]);
          out.hsync();
        } finally {
          org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(original);
        }
        assertTrue(lost.get());
        assertSecondRecoveryIntent(ns, path);
      } finally {
        try {
          out.close();
        } catch (IOException pending) {
          // The fixture intentionally leaves the second recovery uncompleted.
        }
      }
    }
  }

  private void assertSecondRecoveryIntent(FSNamesystem ns, Path path) throws Exception {
    var file = ns.getFSDirectory().getINode(path.toString()).asFile();
    long id = file.getId();
    var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
    var state = ns.getDatacenterAsyncNamespace();
    var prefix = state.prefixState(id, block);
    assertEquals(513, prefix.toProto().getDurableLength());
    String holder = fs.getClient().getClientName();
    String operation = java.util.UUID.randomUUID().toString();
    assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterRecovery(
        path.toString(), id, holder, block, operation, 512, 513));
    var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), id, holder, block,
        operation, 513, 520);
    assertArrayEquals(prefix.toBytes(), head.getPrefix().toBytes());
    assertSecondWriterFrozen(ns, path, holder, block, head);
    String attempt = java.util.UUID.randomUUID().toString();
    var rpc = fs.getClient().getNamenode();
    rpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), id, holder, block, operation,
        attempt);
    var decision = state.writerSuccessor(id, block);
    assertTrue(decision.getTarget().getAllocatedBlock().getGenerationStamp()
        > block.getGenerationStamp());
    assertEquals(block.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
    assertEquals(513, decision.getCut());
    assertArrayEquals(prefix.toProto().getVisibleDigest().toByteArray(),
        decision.getContentDigest());
    assertSecondWriterPrepare(ns, path, holder, block, decision);
    rpc.prepareDatacenterAsyncWriterTarget(path.toString(), id, holder, block, operation,
        attempt);
    var target = state.writerTarget(id, block);
    assertEquals(1, target.getRevision());
    assertEquals(block.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterAdoptedAt("afterRename")) {
      assertThrows(IOException.class, () -> rpc.adoptDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, operation, attempt));
    }
    assertTrue(state.writerOutcome(id, block) == null);
    rpc.adoptDatacenterAsyncWriterTarget(path.toString(), id, holder, block, operation, attempt);
    var outcome = state.writerOutcome(id, block);
    assertArrayEquals(target.toBytes(), outcome.getTarget().toBytes());
    assertEquals(block.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
    var version = target.getTarget().getAllocatedBlock();
    var limits = new org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog
        .Limits(65536, 32, java.util.Map.of("dc2", 65536L));
    long debt = state.recoverBacklog(limits, (v, u, d) -> null).getPendingBytes();
    assertTrue(debt > 0);
    long space = fs.getContentSummary(path).getSpaceConsumed();
    rpc.migrateDatacenterAsyncWriter(path.toString(), id, holder, block, operation, attempt);
    assertSecondMigration(state, id, block, version, outcome, limits, debt);
    assertEquals(version.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
    assertEquals(513, file.getLastBlock().getNumBytes());
    assertEquals(space, fs.getContentSummary(path).getSpaceConsumed());
    assertSecondWriterPublication(ns, path, holder, block, version, outcome);
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    state.saveImage(image, layout);
    assertEquals(21, java.nio.ByteBuffer.wrap(image.toByteArray()).getInt(4));
    var loaded = new DatacenterAsyncNamespace(ns);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(head.toBytes(), loaded.writerRecovery(id, block).toBytes());
    int expectedBarriers = head.getSource().getPipelineIntent().getMembers().size();
    assertEquals(expectedBarriers, loaded.writerBarriers(id, block).size());
    assertArrayEquals(decision.toBytes(), loaded.writerSuccessor(id, block).toBytes());
    assertArrayEquals(target.toBytes(), loaded.writerTarget(id, block).toBytes());
    assertArrayEquals(outcome.toBytes(), loaded.writerOutcome(id, block).toBytes());
    assertArrayEquals(outcome.toBytes(), loaded.recordedWriterReady(id, block).outcome().toBytes());
    assertSecondMigration(loaded, id, block, version, outcome, limits, debt);
    cluster.rollEditLogAndTail(0);
    var standby = cluster.getNamesystem(1);
    standby.getEditLogTailer().doTailEdits();
    assertArrayEquals(head.toBytes(),
        standby.getDatacenterAsyncNamespace().writerRecovery(id, block).toBytes());
    assertEquals(expectedBarriers,
        standby.getDatacenterAsyncNamespace().writerBarriers(id, block).size());
    assertArrayEquals(decision.toBytes(),
        standby.getDatacenterAsyncNamespace().writerSuccessor(id, block).toBytes());
    assertArrayEquals(target.toBytes(),
        standby.getDatacenterAsyncNamespace().writerTarget(id, block).toBytes());
    assertArrayEquals(outcome.toBytes(),
        standby.getDatacenterAsyncNamespace().writerOutcome(id, block).toBytes());
    assertSecondMigration(standby.getDatacenterAsyncNamespace(), id, block, version, outcome,
        limits, debt);
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    long before = standby.getEditLog().getLastWrittenTxId();
    var retry = standby.prepareDatacenterAsyncWriterRecovery(path.toString(), id, holder, block,
        operation, 513, 520);
    assertArrayEquals(head.toBytes(), retry.toBytes());
    try (var promoted = cluster.getFileSystem(1)) {
      var promotedRpc = promoted.getClient().getNamenode();
      promotedRpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), id, holder, block,
          operation, attempt);
      promotedRpc.prepareDatacenterAsyncWriterTarget(path.toString(), id, holder, block,
          operation, attempt);
      promotedRpc.adoptDatacenterAsyncWriterTarget(path.toString(), id, holder, block, operation,
          attempt);
      promotedRpc.migrateDatacenterAsyncWriter(path.toString(), id, holder, block, operation,
          attempt);
      String differentAttempt = java.util.UUID.randomUUID().toString();
      assertThrows(IOException.class, () -> promotedRpc.prepareDatacenterAsyncWriterSuccessor(
          path.toString(), id, holder, block, operation, differentAttempt));
    }
    assertArrayEquals(decision.toBytes(),
        standby.getDatacenterAsyncNamespace().writerSuccessor(id, block).toBytes());
    assertEquals(before, standby.getEditLog().getLastWrittenTxId());
  }

  private void assertSecondWriterPublication(FSNamesystem ns, Path path, String holder,
      ExtendedBlock source, ExtendedBlock version,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome)
      throws Exception {
    var decision = outcome.getTarget().getDecision();
    long id = decision.getHead().getSource().getFileId();
    var member = outcome.getTarget().getTarget().getPipelineIntent().getMembers().get(0);
    var selected = writerPeer(member.getDatanodeUuid());
    var store = selected.writerTransitionStore(member.getStorageId());
    var old = store.writerCutPiece(source.getBlockId(), source.getGenerationStamp(), false);
    byte[] data = java.nio.file.Files.readAllBytes(old);
    var rpc = fs.getClient().getNamenode();
    String operation = decision.getHead().getOperationId();
    String attempt = outcome.getTarget().getTarget().getPipelineIntent().getAttemptId();
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterInstallCutData")) {
      var failure = assertThrows(IOException.class, () -> rpc.publishDatacenterAsyncWriter(
          path.toString(), id, holder, source, operation, attempt));
      assertTrue(failure.getMessage().contains("afterInstallCutData"));
    }
    assertTrue(ns.getDatacenterAsyncNamespace().recordedWriterReady(id, source) == null);
    byte[] encoded = rpc.publishDatacenterAsyncWriter(path.toString(), id, holder, source,
        operation, attempt);
    try (var in = new java.io.DataInputStream(new java.io.ByteArrayInputStream(encoded))) {
      var resume = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
          .readDelimitedFrom(in);
      assertTrue(resume.isResume());
      assertEquals(version.getGenerationStamp(), resume.getIntent().getCapacity()
          .getGenerationStamp());
      assertEquals(decision.getCut(), resume.getResumeOffset());
    }
    var refusal = assertThrows(IOException.class, () -> store.requireCurrentResumedWriterForFreeze(
        decision.getHead().getSource().getPipelineIntent()));
    assertTrue(refusal.getMessage().contains("freeze requires the selected generation"));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(old));
    var installed = selected.localBlockFile(version);
    assertFalse(old.equals(installed));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(installed));
    assertArrayEquals(outcome.toBytes(), store.readCurrentWriterResume(source.getBlockId())
        .getMigration().toBytes());
  }

  private void assertSecondMigration(DatacenterAsyncNamespace state, long file,
      ExtendedBlock source, ExtendedBlock version,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Limits limits,
      long debt) throws IOException {
    assertArrayEquals(outcome.toBytes(), state.writerActivation(file, source).toBytes());
    assertTrue(state.prefixState(file, source) == null);
    assertTrue(state.prefixState(file, version).isAdoptionPrefix());
    assertEquals(1, state.allocations().size());
    assertEquals(debt, state.recoverBacklog(limits, (v, u, d) -> null).getPendingBytes());
  }

  private void assertSecondWriterPrepare(FSNamesystem ns, Path path, String holder,
      ExtendedBlock block, org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterSuccessor decision) throws Exception {
    var member = decision.getHead().getSource().getPipelineIntent().getMembers().get(0);
    String uuid = member.getDatanodeUuid();
    long id = decision.getHead().getSource().getFileId();
    var selected = writerPeer(uuid);
    var store = selected.writerTransitionStore(member.getStorageId());
    byte[] originalPrepare = store.readWriterTransition(block.getBlockId()).toBytes();
    var raw = selected.localBlockFile(block);
    var meta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
        .getMetaName(block.getBlockName(), block.getGenerationStamp()));
    byte[] data = java.nio.file.Files.readAllBytes(raw);
    byte[] metadata = java.nio.file.Files.readAllBytes(meta);
    var request = ns.prepareDatacenterAsyncWriterTransition(
        path.toString(), id, holder, block, uuid, 5000);
    byte[] corrupt = data.clone();
    corrupt[0] ^= 1;
    java.nio.file.Files.write(raw, corrupt);
    try {
      assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
    } finally {
      java.nio.file.Files.write(raw, data);
    }
    assertEquals(raw, selected.localBlockFile(block));
    try (var failure = DatacenterAsyncAuthorityTestPeer.failWriterTransitionAt("afterRename")) {
      assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
    }
    byte[] receipt = callWriterPrepare(ns, request);
    assertThrows(IOException.class, () -> selected.localBlockFile(block));
    byte[] marker = ns.verifyDatacenterAsyncWriterPrepared(path.toString(), id, holder, block,
        request, receipt);
    var resume = assertThrows(IOException.class,
        () -> store.readCurrentWriterResume(block.getBlockId()));
    assertTrue(resume.getMessage().contains("fenced by a successor PREPARE"));
    assertArrayEquals(originalPrepare, store.readWriterTransition(block.getBlockId()).toBytes());
    int index = cluster.getDataNodes().indexOf(cluster.getDataNodes().stream()
        .filter(dn -> dn.getDatanodeUuid().equals(uuid)).findFirst().orElseThrow());
    assertTrue(cluster.restartDataNode(index));
    cluster.waitActive(0);
    awaitStatusAuthority(ns);
    assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
    var reboot = ns.prepareDatacenterAsyncWriterTransition(
        path.toString(), id, holder, block, uuid, 5000);
    assertArrayEquals(marker, ns.verifyDatacenterAsyncWriterPrepared(path.toString(), id, holder,
        block, reboot, callWriterPrepare(ns, reboot)));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
    assertArrayEquals(metadata, java.nio.file.Files.readAllBytes(meta));
  }

  private void assertSecondWriterFrozen(FSNamesystem ns, Path path, String holder,
      ExtendedBlock block, org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterRecovery head) throws Exception {
    var intent = head.getSource().getPipelineIntent();
    long id = intent.getFileId();
    var member = intent.getMembers().get(0);
    var selected = writerPeer(member.getDatanodeUuid());
    var old = selected.activePacketRequest(block.getBlockId());
    byte[] data = java.nio.file.Files.readAllBytes(selected.localBlockFile(block));
    var rpc = fs.getClient().getNamenode();
    rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), id, holder, block,
        head.getOperationId());
    var state = ns.getDatacenterAsyncNamespace();
    assertEquals(intent.getMembers().size(), state.writerBarriers(id, block).size());
    var denied = assertThrows(IOException.class, () -> selected.replayPacketAdmission(old));
    assertTrue(denied.getMessage().contains("locally frozen"));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(selected.localBlockFile(block)));
    long txid = ns.getEditLog().getLastWrittenTxId();
    rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), id, holder, block,
        head.getOperationId());
    assertEquals(txid, ns.getEditLog().getLastWrittenTxId());
    assertSecondWriterInspection(ns, path, holder, block, head);
  }

  private void assertSecondWriterInspection(FSNamesystem ns, Path path, String holder,
      ExtendedBlock block, org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterRecovery head) throws Exception {
    var intent = head.getSource().getPipelineIntent();
    long id = intent.getFileId();
    var requests = new java.util.ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Request>();
    var responses = new java.util.ArrayList<byte[]>();
    for (var member : intent.getMembers()) {
      String uuid = member.getDatanodeUuid();
      var request = ns.prepareDatacenterAsyncWriterInspection(
          path.toString(), id, holder, block, uuid, 513);
      var replica = writerPeer(uuid).localBlockFile(block);
      byte[] before = java.nio.file.Files.readAllBytes(replica);
      byte[] response = callWriterInspection(ns, request);
      var result = ns.verifyDatacenterAsyncWriterInspection(path.toString(), id, holder,
          block, request, response);
      assertEquals(513, result.getPhysicalLength());
      assertArrayEquals(head.getPrefix().toProto().getVisibleDigest().toByteArray(),
          result.getContentDigest());
      assertArrayEquals(before, java.nio.file.Files.readAllBytes(replica));
      requests.add(request);
      responses.add(response);
      if (requests.size() == 1) {
        byte[] corrupt = before.clone();
        corrupt[0] ^= 1;
        java.nio.file.Files.write(replica, corrupt);
        try {
          assertThrows(IOException.class, () -> callWriterInspection(ns, request));
        } finally {
          java.nio.file.Files.write(replica, before);
        }
      }
    }
    assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterSuccessor(
        path.toString(), id, holder, block, java.util.UUID.randomUUID().toString(),
        requests.subList(1, requests.size()), responses.subList(1, responses.size())));
    assertTrue(ns.getDatacenterAsyncNamespace().writerSuccessor(id, block) == null);
  }

  @Test
  public void testOrdinaryAsyncOutputRecoversUnacknowledgedPacket() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    prefixReadRoutingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/ordinary-async-recovery");
      byte[] data = new byte[520];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (i * 19);
      }
      var original = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
      var originalClient = org.apache.hadoop.hdfs.DFSClientFaultInjector.get();
      var lost = new java.util.concurrent.atomic.AtomicBoolean();
      var lostClose = new java.util.concurrent.atomic.AtomicBoolean();
      long sourceGs;
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data, 0, 513);
        out.hsync();
        sourceGs = ns.getFSDirectory().getINode(path.toString()).asFile()
            .getLastBlock().getGenerationStamp();
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
            new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
              @Override
              public void delaySendingAckToUpstream(String upstream) throws IOException {
                if (lost.compareAndSet(false, true)) {
                  throw new IOException("Test loss of original pipeline acknowledgment");
                }
              }
            });
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        var lifetime = keys.getClass().getDeclaredField("tokenLifetime");
        lifetime.setAccessible(true);
        long originalLifetime = lifetime.getLong(keys);
        long resumeLifetime = 8000;
        keys.setTokenLifetime(resumeLifetime);
        try {
          out.write(data, 513, data.length - 513);
          out.hsync();
        } finally {
          keys.setTokenLifetime(originalLifetime);
        }
        assertRecoveredWriterCheckpoint(ns, path, data.length, 18);
        assertRecoveredWriterPrefixDelivery(ns, path, remote, data);
        // Let both the resume capability and its transport token expire before close.
        Thread.sleep(resumeLifetime + 100);
        org.apache.hadoop.hdfs.DFSClientFaultInjector.set(
            new org.apache.hadoop.hdfs.DFSClientFaultInjector() {
              @Override
              public boolean failPacket() {
                return lostClose.compareAndSet(false, true);
              }
            });
      } finally {
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(original);
        org.apache.hadoop.hdfs.DFSClientFaultInjector.set(originalClient);
      }
      assertTrue(lost.get());
      assertTrue(lostClose.get());
      var sealed = ns.getFSDirectory().getINode(path.toString()).asFile();
      assertFalse(sealed.isUnderConstruction());
      assertEquals(data.length, sealed.computeFileSize());
      assertTrue(sealed.getLastBlock().getGenerationStamp() > sourceGs);
      cluster.triggerBlockReports();
      try (var in = fs.open(path)) {
        byte[] actual = new byte[data.length];
        in.readFully(actual);
        assertArrayEquals(data, actual);
        assertEquals(-1, in.read());
      }
      assertRecoveredWriterDelivery(ns, sealed, remote, data);
    }
  }

  @Test
  public void testWriterReplacementAdoptsImportedReplicaAndMigrates()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var first = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/replace-writer-member");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] data = new byte[513];
        java.util.Arrays.fill(data, (byte) 37);
        out.write(data);
        out.hsync();
        assertWriterReplacementDecision(ns, path, data);
      } finally {
        try {
          out.close();
        } catch (IOException pending) {
          // The fixture leaves the replacement without a writable target.
        }
      }
    }
  }

  private void assertWriterReplacementDecision(FSNamesystem ns, Path path, byte[] data)
      throws Exception {
    var decision = prepareWriterReplacement(ns, path);
    var head = decision.getHead();
    var block = head.getSource().getAllocatedBlock();
    long id = head.getSource().getFileId();
    String operation = head.getOperationId();
    String attempt = decision.getTarget().getPipelineIntent().getAttemptId();
    String holder = fs.getClient().getClientName();
    var state = ns.getDatacenterAsyncNamespace();
    var file = ns.getFSDirectory().getINode(path.toString()).asFile();
    assertReplacementPrefixCopy(ns, path, holder, decision, data);
    assertEquals(decision.getTarget().getAllocatedBlock().getGenerationStamp(),
        file.getLastBlock().getGenerationStamp());
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    state.saveImage(image, layout);
    var loaded = new DatacenterAsyncNamespace(ns);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(decision.toBytes(), loaded.writerSuccessor(id, block).toBytes());
    assertArrayEquals(state.writerTarget(id, block).toBytes(),
        loaded.writerTarget(id, block).toBytes());
    assertArrayEquals(state.writerActivation(id, block).toBytes(),
        loaded.writerActivation(id, block).toBytes());
    cluster.rollEditLogAndTail(0);
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    var active = cluster.getNamesystem(1);
    long txid = active.getEditLog().getLastWrittenTxId();
    try (var promoted = cluster.getFileSystem(1)) {
      promoted.getClient().getNamenode().prepareDatacenterAsyncWriterSuccessor(
          path.toString(), id, holder, block, operation, attempt);
    }
    assertArrayEquals(decision.toBytes(),
        active.getDatacenterAsyncNamespace().writerSuccessor(id, block).toBytes());
    assertArrayEquals(state.writerTarget(id, block).toBytes(),
        active.getDatacenterAsyncNamespace().writerTarget(id, block).toBytes());
    assertArrayEquals(state.writerActivation(id, block).toBytes(),
        active.getDatacenterAsyncNamespace().writerActivation(id, block).toBytes());
    assertEquals(txid, active.getEditLog().getLastWrittenTxId());
    try (var promoted = cluster.getFileSystem(1)) {
      var denial = assertThrows(IOException.class, () ->
          promoted.getClient().getNamenode().publishDatacenterAsyncWriter(
              path.toString(), id, holder, block, operation, attempt));
      assertTrue(denial.getMessage().contains("current migration"), denial.getMessage());
    }
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
      prepareWriterReplacement(FSNamesystem ns, Path path) throws Exception {
    var file = ns.getFSDirectory().getINode(path.toString()).asFile();
    long id = file.getId();
    var block = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
    var state = ns.getDatacenterAsyncNamespace();
    var prefix = state.prefixState(id, block);
    var old = prefix.getReservation().getPipelineIntent().getMembers();
    var lost = old.stream().filter(m -> m.getRack().equals("/rack2")).findFirst().orElseThrow();
    var survivor = old.stream().filter(m -> m.getRack().equals("/rack1"))
        .findFirst().orElseThrow();
    String holder = fs.getClient().getClientName();
    String operation = java.util.UUID.randomUUID().toString();
    String attempt = java.util.UUID.randomUUID().toString();
    var rpc = fs.getClient().getNamenode();
    rpc.beginDatacenterAsyncWriterRecovery(path.toString(), id, holder, block, operation,
        513, 520);
    int index = writerNodeIndex(lost.getDatanodeUuid());
    var stopped = cluster.getDataNodes().get(index).getDatanodeId();
    cluster.stopDataNode(index);
    org.apache.hadoop.hdfs.DFSTestUtil.setDatanodeDead(NameNodeAdapter.getDatanode(ns, stopped));
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil
        .checkHeartbeat(ns.getBlockManager());
    rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), id, holder, block, operation);
    rpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), id, holder, block, operation,
        attempt);
    var decision = state.writerSuccessor(id, block);
    assertTrue(decision.isReplacement());
    assertEquals(1, decision.inspectedMemberCount());
    assertEquals(513, decision.getCut());
    assertArrayEquals(prefix.toProto().getDurableDigest().toByteArray(),
        decision.getContentDigest());
    var selected = decision.getTarget().getPipelineIntent().getMembers();
    assertEquals(survivor.getDatanodeUuid(), selected.get(0).getDatanodeUuid());
    assertEquals("/rack2", selected.get(1).getRack());
    assertFalse(lost.getDatanodeUuid().equals(selected.get(1).getDatanodeUuid()));
    assertEquals(block.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
    return decision;
  }

  private enum ReplacementAdoptionStage {
    PREPARED, PARTIAL, COMMITTED, MIGRATED, PUBLISHING, READY, ADMITTED
  }

  @Test
  public void testPreparedWriterReplacementRefreshesAfterFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.PREPARED);
  }

  @Test
  public void testPreparedWriterReplacementRefreshesAfterDataNodeRestart() throws Exception {
    assertPreparedWriterReplacementRefresh(false, ReplacementAdoptionStage.PREPARED);
  }

  @Test
  public void testPartiallyAdoptedWriterReplacementRefreshesAfterFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.PARTIAL);
  }

  @Test
  public void testCommittedWriterReplacementAdoptionRefreshesAfterFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.COMMITTED);
  }

  @Test
  public void testMigratedWriterReplacementRefreshesAfterFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.MIGRATED);
  }

  @Test
  public void testReplacementPublicationResumesAfterFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.PUBLISHING);
  }

  @Test
  public void testReplacementPublicationResumesAfterDataNodeRestart() throws Exception {
    assertPreparedWriterReplacementRefresh(false, ReplacementAdoptionStage.PUBLISHING);
  }

  @Test
  public void testReplacementPublicationResponseLostBeforeFailover() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.READY);
  }

  @Test
  public void testReplacementPublicationCannotReopenAdmittedWriter() throws Exception {
    assertPreparedWriterReplacementRefresh(true, ReplacementAdoptionStage.ADMITTED);
  }

  private void assertPreparedWriterReplacementRefresh(boolean failover,
      ReplacementAdoptionStage adoptionStage) throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var first = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/prepared-replacement-refresh");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        out.write(new byte[513]);
        out.hsync();
        var decision = prepareWriterReplacement(ns, path);
        assertPreparedReplacementRefresh(ns, path, decision, failover, adoptionStage);
      } finally {
        try {
          out.close();
        } catch (IOException pending) {
          // Recovery is driven through the individual namespace RPCs in this test.
        }
      }
    }
  }

  private void assertPreparedReplacementRefresh(FSNamesystem ns, Path path,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      boolean failover, ReplacementAdoptionStage adoptionStage) throws Exception {
    var head = decision.getHead();
    var block = head.getSource().getAllocatedBlock();
    long id = head.getSource().getFileId();
    String operation = head.getOperationId();
    String attempt = decision.getTarget().getPipelineIntent().getAttemptId();
    String holder = fs.getClient().getClientName();
    fs.getClient().getNamenode().prepareDatacenterAsyncWriterTarget(
        path.toString(), id, holder, block, operation, attempt);
    var previous = ns.getDatacenterAsyncNamespace().writerTarget(id, block);
    boolean publishing = adoptionStage == ReplacementAdoptionStage.PUBLISHING;
    boolean admitted = adoptionStage == ReplacementAdoptionStage.ADMITTED;
    boolean ready = adoptionStage == ReplacementAdoptionStage.READY || admitted;
    int rebootIndex = publishing ? 0 : decision.inspectedMemberCount();
    var member = previous.getTarget().getPipelineIntent().getMembers().get(rebootIndex);
    var stale = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), id, holder,
        block, previous, member.getDatanodeUuid());

    if (adoptionStage == ReplacementAdoptionStage.PARTIAL) {
      adoptFirstReplacementMember(ns, path, holder, previous);
    } else if (adoptionStage == ReplacementAdoptionStage.COMMITTED
        || adoptionStage == ReplacementAdoptionStage.MIGRATED || publishing || ready) {
      fs.getClient().getNamenode().adoptDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, operation, attempt);
    }
    boolean migrated = adoptionStage == ReplacementAdoptionStage.MIGRATED || publishing || ready;
    if (migrated) {
      fs.getClient().getNamenode().migrateDatacenterAsyncWriter(
          path.toString(), id, holder, block, operation, attempt);
    }
    if (publishing) {
      interruptReplacementPublication(path, holder, decision);
    } else if (ready) {
      byte[] response = fs.getClient().getNamenode().publishDatacenterAsyncWriter(
          path.toString(), id, holder, block, operation, attempt);
      if (admitted) {
        openReplacementWriter(ns, response);
      }
    }
    var oldState = ns.getDatacenterAsyncNamespace();
    var committed = oldState.writerOutcome(id, block);
    assertEquals(migrated || adoptionStage == ReplacementAdoptionStage.COMMITTED,
        committed != null);
    var migration = oldState.writerActivation(id, block);
    assertEquals(migrated, migration != null);
    assertEquals(ready, oldState.recordedWriterReady(id, block) != null);
    int activeIndex = 0;
    if (failover) {
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      activeIndex = 1;
    } else {
      assertTrue(cluster.restartDataNode(writerNodeIndex(member.getDatanodeUuid())));
      cluster.waitActive(0);
    }
    var active = cluster.getNamesystem(activeIndex);
    awaitStatusAuthority(active);
    if (!failover) {
      assertThrows(IOException.class,
          () -> writerPeer(member.getDatanodeUuid()).beginWriterAdoption(stale));
    }
    var state = active.getDatacenterAsyncNamespace();
    try (var promoted = cluster.getFileSystem(activeIndex)) {
      var rpc = promoted.getClient().getNamenode();
      assertArrayEquals(previous.toBytes(), state.writerTarget(id, block).toBytes());
      if (committed == null) {
        assertThrows(IOException.class, () -> rpc.adoptDatacenterAsyncWriterTarget(
            path.toString(), id, holder, block, operation, attempt));
      } else {
        assertArrayEquals(committed.toBytes(), state.writerOutcome(id, block).toBytes());
        if (migrated) {
          assertArrayEquals(migration.toBytes(), state.writerActivation(id, block).toBytes());
          assertThrows(IOException.class, () -> rpc.publishDatacenterAsyncWriter(
              path.toString(), id, holder, block, operation, attempt));
        } else {
          assertThrows(IOException.class, () -> rpc.migrateDatacenterAsyncWriter(
              path.toString(), id, holder, block, operation, attempt));
        }
      }
      long beforeRefresh = active.getEditLog().getLastWrittenTxId();
      rpc.beginDatacenterAsyncWriterRecovery(path.toString(), id, holder, block, operation,
          head.getAcknowledged(), head.getSent());
      rpc.freezeDatacenterAsyncWriterPipeline(path.toString(), id, holder, block, operation);
      rpc.prepareDatacenterAsyncWriterSuccessor(path.toString(), id, holder, block, operation,
          attempt);
      assertEquals(beforeRefresh, active.getEditLog().getLastWrittenTxId());
      rpc.prepareDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, operation, attempt);
      var refreshed = state.writerTarget(id, block);
      assertEquals(previous.getRevision() + 1, refreshed.getRevision());
      if (failover) {
        assertTrue(previous.getEpoch() < refreshed.getEpoch());
      } else {
        assertEquals(previous.getEpoch(), refreshed.getEpoch());
        var rebooted = refreshed.getTarget().getPipelineIntent().getMembers().get(rebootIndex);
        assertEquals(member.getDatanodeUuid(), rebooted.getDatanodeUuid());
        assertEquals(member.getStorageId(), rebooted.getStorageId());
        assertFalse(member.getBootId().equals(rebooted.getBootId()));
      }
      assertTrue(previous.sameMarkers(refreshed));
      assertArrayEquals(decision.toBytes(), refreshed.getDecision().toBytes());
      long txid = active.getEditLog().getLastWrittenTxId();
      rpc.prepareDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, operation, attempt);
      assertEquals(txid, active.getEditLog().getLastWrittenTxId());
      if (admitted) {
        var failure = assertThrows(IOException.class, () -> rpc.adoptDatacenterAsyncWriterTarget(
            path.toString(), id, holder, block, operation, attempt));
        assertTrue(failure.getMessage().contains("cannot reopen an admitted writer"),
            failure.getMessage());
        assertArrayEquals(committed.toBytes(), state.writerOutcome(id, block).toBytes());
        assertArrayEquals(committed.toBytes(),
            state.recordedWriterReady(id, block).outcome().toBytes());
        return;
      }
      rpc.adoptDatacenterAsyncWriterTarget(path.toString(), id, holder, block, operation, attempt);
      var outcome = state.writerOutcome(id, block);
      assertArrayEquals(refreshed.toBytes(), outcome.getTarget().toBytes());
      if (committed != null) {
        assertEquals(committed.getTarget().getRevision(), outcome.getPreviousRevision());
        committed.requireForwardPhysicalLineage(outcome);
      }
      long beforeMigration = active.getEditLog().getLastWrittenTxId();
      rpc.migrateDatacenterAsyncWriter(path.toString(), id, holder, block, operation, attempt);
      if (migrated) {
        assertEquals(beforeMigration, active.getEditLog().getLastWrittenTxId());
        assertArrayEquals(migration.toBytes(), state.writerActivation(id, block).toBytes());
      }
      byte[] encoded = rpc.publishDatacenterAsyncWriter(path.toString(), id, holder, block,
          operation, attempt);
      var resume = decodeReplacementResume(encoded);
      assertTrue(resume.isResume());
      assertEquals(decision.getCut(), resume.getResumeOffset());
      assertArrayEquals(refreshed.getTarget().getPipelineIntent().toBytes(),
          resume.getIntent().toBytes());
      assertArrayEquals(outcome.toBytes(),
          state.recordedWriterReady(id, block).outcome().toBytes());
    }
  }

  private org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
      decodeReplacementResume(byte[] response) throws IOException {
    return org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
        .readDelimitedFrom(new java.io.DataInputStream(new java.io.ByteArrayInputStream(response)));
  }

  private void openReplacementWriter(FSNamesystem ns, byte[] response) throws IOException {
    var request = decodeReplacementResume(response);
    var intent = request.getIntent();
    var member = intent.getMembers().get(0);
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
    try (var socket = new java.net.Socket()) {
      org.apache.hadoop.net.NetUtils.connect(socket,
          org.apache.hadoop.net.NetUtils.createSocketAddr(dn.getXferAddr()), 5000);
      socket.setSoTimeout(10000);
      var out = new java.io.DataOutputStream(socket.getOutputStream());
      var in = new java.io.DataInputStream(socket.getInputStream());
      new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(out)
          .writeDatacenterAsyncBlock(request);
      assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto.parseFrom(
              org.apache.hadoop.hdfs.protocolPB.PBHelperClient.vintPrefixed(in)).getStatus());
    }
    var store = writerPeer(member.getDatanodeUuid()).writerTransitionStore(member.getStorageId());
    assertEquals(request.getResumeOffset(),
        store.readWriterProgress(intent.getCapacity().getBlockId()).getBlock().getNumBytes());
  }

  private void interruptReplacementPublication(Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision)
      throws Exception {
    var head = decision.getHead();
    var source = head.getSource();
    var intent = decision.getTarget().getPipelineIntent();
    var rpc = fs.getClient().getNamenode();
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterInstallCutData")) {
      var failure = assertThrows(IOException.class, () -> rpc.publishDatacenterAsyncWriter(
          path.toString(), source.getFileId(), holder, source.getAllocatedBlock(),
          head.getOperationId(), intent.getAttemptId()));
      assertTrue(failure.getMessage().contains("afterInstallCutData"), failure.getMessage());
    }
    var member = intent.getMembers().get(0);
    var store = writerPeer(member.getDatanodeUuid()).writerTransitionStore(member.getStorageId());
    var block = intent.getCapacity();
    long id = block.getBlockId();
    long stamp = block.getGenerationStamp();
    var data = store.writerCutPiece(id, stamp, false);
    assertTrue(java.nio.file.Files.isRegularFile(data));
    assertFalse(data.equals(store.writerCutStagingPath(id, stamp, false)));
    assertTrue(java.nio.file.Files.isRegularFile(store.writerCutStagingPath(id, stamp, true)));
  }

  private void adoptFirstReplacementMember(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var source = target.getDecision().getHead().getSource();
    var block = source.getAllocatedBlock();
    var member = target.getTarget().getPipelineIntent().getMembers().get(0);
    var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), source.getFileId(),
        holder, block, target, member.getDatanodeUuid());
    var survivor = writerPeer(member.getDatanodeUuid());
    survivor.beginWriterAdoption(request);
    survivor.commitWriterAdoption(request);
    var state = ns.getDatacenterAsyncNamespace();
    assertTrue(state.writerOutcome(source.getFileId(), block) == null);
    assertTrue(survivor.writerTransitionStore(member.getStorageId()).hasWriterAdoptedState(block));
    var spare = target.getTarget().getPipelineIntent().getMembers()
        .get(target.getDecision().inspectedMemberCount());
    var sparePeer = writerPeer(spare.getDatanodeUuid());
    var spareStore = sparePeer.writerTransitionStore(spare.getStorageId());
    var spareRequest = ns.prepareDatacenterAsyncWriterAdoption(path.toString(),
        source.getFileId(), holder, block, target, spare.getDatanodeUuid());
    sparePeer.beginWriterAdoption(spareRequest);
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterImportedMetadataMove")) {
      var pending = assertThrows(IOException.class, () -> sparePeer.commitWriterAdoption(
          spareRequest));
      assertTrue(pending.getMessage().contains("afterImportedMetadataMove"), pending.getMessage());
    }
    var retained = spareStore.writerImportedSourceDirectory(block);
    assertTrue(java.nio.file.Files.isRegularFile(retained.resolve(
        org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(block.getBlockName(),
            block.getGenerationStamp()))));
    assertFalse(java.nio.file.Files.exists(retained.resolve(block.getBlockName())));
    assertFalse(spareStore.hasWriterAdoptedState(block));
  }

  private void assertReplacementPrefixCopy(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      byte[] data) throws Exception {
    var head = decision.getHead();
    var block = head.getSource().getAllocatedBlock();
    block.setNumBytes(decision.getCut());
    long id = head.getSource().getFileId();
    var pipeline = decision.getTarget().getPipelineIntent();
    var survivor = writerPeer(pipeline.getMembers().get(0).getDatanodeUuid());
    var spare = writerPeer(pipeline.getMembers().get(1).getDatanodeUuid());
    var source = survivor.localBlockFile(block);
    var rpc = fs.getClient().getNamenode();
    var corrupt = data.clone();
    corrupt[0] ^= 1;
    java.nio.file.Files.write(source, corrupt);
    try {
      assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId()));
    } finally {
      java.nio.file.Files.write(source, data);
    }
    assertThrows(IOException.class, () -> spare.localBlockFile(block));
    var state = ns.getDatacenterAsyncNamespace();
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterTransitionAt("afterRename")) {
      var pending = assertThrows(IOException.class, () -> rpc.prepareDatacenterAsyncWriterTarget(
          path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId()));
      assertTrue(pending.getMessage().contains("Injected production writer transition failure"));
    }
    assertTrue(state.writerTarget(id, block) == null);
    rpc.prepareDatacenterAsyncWriterTarget(
        path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId());
    long before = ns.getEditLog().getLastWrittenTxId();
    var target = state.writerTarget(id, block);
    var member = pipeline.getMembers().get(1);
    var store = spare.writerTransitionStore(member.getStorageId());
    var marker = store.readWriterTransition(block);
    assertTrue(marker.getSource().isImportedPrefix());
    assertArrayEquals(decision.getContentDigest(), marker.getSource().getDurableHash());
    assertArrayEquals(target.markerFor(member.getDatanodeUuid()),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
            .hash(marker.toBytes()));
    assertThrows(IOException.class, () -> spare.localBlockFile(block));
    rpc.prepareDatacenterAsyncWriterTarget(
        path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId());
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    assertTrue(state.preparedDeliveries().isEmpty());
    var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), id, holder,
        block, target, member.getDatanodeUuid());
    spare.beginWriterAdoption(request);
    var retained = store.writerImportedSourceDirectory(block);
    var retainedData = retained.resolve(block.getBlockName());
    var retainedMeta = retained.resolve(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
        .getMetaName(block.getBlockName(), block.getGenerationStamp()));
    var dn = cluster.getDataNodes().get(writerNodeIndex(member.getDatanodeUuid()));
    java.nio.file.Path finalizedDirectory;
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      var volume = (org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsVolumeImpl)
          java.util.stream.StreamSupport.stream(volumes.spliterator(), false)
              .filter(candidate -> member.getStorageId().equals(candidate.getStorageID()))
              .findFirst().orElseThrow();
      finalizedDirectory = volume.getFinalizedDir(pool).toPath();
      assertImportedWriterPairMove(spare, request, store, finalizedDirectory, block,
          retainedData, retainedMeta);
    }
    spare.beginWriterAdoption(request);
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterMetadataRename")) {
      assertThrows(IOException.class, () -> spare.commitWriterAdoption(request));
    }
    assertFalse(store.hasWriterAdoptedState(block));
    rpc.adoptDatacenterAsyncWriterTarget(
        path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId());
    var adopted = store.readWriterAdoptedState(block);
    assertTrue(adopted.getPlan().getMarker().getSource().isImportedPrefix());
    assertEquals(data.length, adopted.getDataLength());
    assertArrayEquals(decision.getContentDigest(), adopted.getDataHash());
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(retainedData));
    assertTrue(java.nio.file.Files.isRegularFile(retainedMeta));
    var nativePair = org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.idToBlockDir(
        finalizedDirectory.toFile(), block.getBlockId()).toPath();
    assertTrue(java.nio.file.Files.notExists(nativePair.resolve(retainedData.getFileName())));
    assertTrue(java.nio.file.Files.notExists(nativePair.resolve(retainedMeta.getFileName())));
    assertTrue(state.writerOutcome(id, block) != null);
    rpc.migrateDatacenterAsyncWriter(
        path.toString(), id, holder, block, head.getOperationId(), pipeline.getAttemptId());
    assertTrue(state.writerActivation(id, block) != null);
  }

  private void assertImportedWriterPairMove(DatacenterAsyncAuthorityTestPeer spare,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
          request, org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      java.nio.file.Path nativeDir, ExtendedBlock block, java.nio.file.Path retainedData,
      java.nio.file.Path retainedMeta) throws Exception {
    var rbwDir = nativeDir.resolveSibling("rbw");
    long originalBytes = store.writerTransitionReplicaBytes(rbwDir, nativeDir);
    assertFalse(java.nio.file.Files.exists(retainedData));
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterImportedMetadataMove")) {
      assertThrows(IOException.class, () -> spare.commitWriterAdoption(request));
    }
    assertTrue(java.nio.file.Files.isRegularFile(retainedMeta));
    assertFalse(java.nio.file.Files.exists(retainedData));
    assertFalse(store.hasWriterAdoptedState(block));
    assertEquals(originalBytes, store.writerTransitionReplicaBytes(rbwDir, nativeDir));
  }

  private enum ReplacementScenario {
    NONE, BEFORE_RESUME_RESPONSE, AFTER_CHECKPOINT, BEFORE_FIRST_CHECKPOINT,
    FAILOVER_WITH_FIRST_ACK_LOSS, RESTART_WITH_FIRST_ACK_LOSS
  }

  @Test
  public void testOrdinaryAsyncOutputReplacesUnavailableDataNode() throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(ReplacementScenario.NONE);
  }

  @Test
  public void testOrdinaryAsyncOutputRetriesReplacementAfterFailover() throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(
        ReplacementScenario.BEFORE_RESUME_RESPONSE);
  }

  @Test
  public void testOrdinaryAsyncOutputRecoversReplacementAfterCheckpointFailover()
      throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(ReplacementScenario.AFTER_CHECKPOINT);
  }

  @Test
  public void testOrdinaryAsyncOutputRecoversReplacementBeforeFirstCheckpoint() throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(
        ReplacementScenario.BEFORE_FIRST_CHECKPOINT);
  }

  @Test
  public void testOrdinaryAsyncOutputLosesFirstReplacementAckAcrossFailover() throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(
        ReplacementScenario.FAILOVER_WITH_FIRST_ACK_LOSS);
  }

  @Test
  public void testOrdinaryAsyncOutputLosesFirstReplacementAckAcrossDataNodeRestart()
      throws Exception {
    assertOrdinaryAsyncOutputReplacesUnavailableDataNode(
        ReplacementScenario.RESTART_WITH_FIRST_ACK_LOSS);
  }

  private void assertOrdinaryAsyncOutputReplacesUnavailableDataNode(ReplacementScenario scenario)
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 4, true, 8192, false, false, false, 2);
    activateNativePool();
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var spare = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      boolean failoverDuringAck = scenario == ReplacementScenario.FAILOVER_WITH_FIRST_ACK_LOSS;
      boolean restartAfterAckLoss = scenario == ReplacementScenario.RESTART_WITH_FIRST_ACK_LOSS;
      boolean losesFirstAck = scenario == ReplacementScenario.BEFORE_FIRST_CHECKPOINT
          || failoverDuringAck || restartAfterAckLoss;
      boolean switchesActive = scenario == ReplacementScenario.BEFORE_RESUME_RESPONSE
          || scenario == ReplacementScenario.AFTER_CHECKPOINT || failoverDuringAck;
      if (switchesActive) {
        fs.close();
        fs = org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.configureFailoverFs(cluster,
            cluster.getConfiguration(0));
      }
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/ordinary-async-writer-replacement");
      String remoteUuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      byte[] data = new byte[scenario == ReplacementScenario.AFTER_CHECKPOINT ? 561 : 537];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (i * 17 + 3);
      }
      var state = ns.getDatacenterAsyncNamespace();
      String replacementUuid;
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data, 0, 513);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var source = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
        var prefix = state.prefixState(file.getId(), source);
        var old = prefix.getReservation().getPipelineIntent().getMembers();
        var lost = old.stream().filter(m -> m.getRack().equals("/rack2"))
            .findFirst().orElseThrow();
        if (scenario == ReplacementScenario.BEFORE_RESUME_RESPONSE) {
          state.setBeforeWriterResumeResponseForTests(() -> failoverBeforeWriterResume(
              state, file.getId(), source));
        }
        stopAsyncWriterMember(ns, lost.getDatanodeUuid());

        if (restartAfterAckLoss) {
          restartReplacementBeforeRecovery(out, data, ns, file.getId(), source);
        } else if (losesFirstAck) {
          loseFirstReplacementAck(out, data, failoverDuringAck ? this::promoteWriterStandby
              : () -> { });
        } else {
          out.write(data, 513, 24);
          out.hsync();
        }
        var active = cluster.getNamesystem(
            scenario == ReplacementScenario.BEFORE_RESUME_RESPONSE || failoverDuringAck ? 1 : 0);
        var recovered = active.getDatacenterAsyncNamespace();
        var currentFile = active.getFSDirectory().getInode(file.getId()).asFile();
        var decision = recovered.writerSuccessor(file.getId(), source);
        if (scenario == ReplacementScenario.BEFORE_RESUME_RESPONSE) {
          assertEquals(2, recovered.writerTarget(file.getId(), source).getRevision());
        }
        assertTrue(decision.isReplacement());
        assertEquals(513, decision.getCut());
        assertEquals(source.getBlockId(), currentFile.getLastBlock().getBlockId());
        assertTrue(currentFile.getLastBlock().getGenerationStamp() > source.getGenerationStamp());
        var members = decision.getTarget().getPipelineIntent().getMembers();
        assertEquals("/rack2", members.get(members.size() - 1).getRack());
        replacementUuid = members.get(members.size() - 1).getDatanodeUuid();
        assertFalse(members.stream().anyMatch(m -> m.getDatanodeUuid()
            .equals(lost.getDatanodeUuid())));
        assertTrue(recovered.recordedWriterReady(file.getId(), source) != null);
        if (scenario == ReplacementScenario.AFTER_CHECKPOINT) {
          continueReplacementAfterCheckpoint(out, path, active, currentFile, data);
        } else if (losesFirstAck) {
          var replaced = decision.getTarget().getAllocatedBlock();
          var retry = recovered.writerSuccessor(file.getId(), replaced);
          assertEquals(513, retry.getCut());
          assertEquals(data.length, retry.getHead().getSent());
          assertTrue(retry.getHead().getPrefix().isAdoptionPrefix());
          if (failoverDuringAck) {
            assertTrue(retry.getHead().getEpoch() > decision.getEpoch());
          } else if (restartAfterAckLoss) {
            assertEquals(decision.getEpoch(), retry.getEpoch());
            var refreshed = retry.getTarget().getPipelineIntent().getMembers().get(1);
            assertEquals(replacementUuid, refreshed.getDatanodeUuid());
            assertEquals(members.get(1).getStorageId(), refreshed.getStorageId());
            assertFalse(members.get(1).getBootId().equals(refreshed.getBootId()));
          }
          assertEquals(retry.getTarget().getAllocatedBlock().getGenerationStamp(),
              currentFile.getLastBlock().getGenerationStamp());
          assertRecoveredWriterCheckpoint(active, path, data.length, 21);
        }
      } finally {
        state.setBeforeWriterResumeResponseForTests(null);
      }
      var active = cluster.getNamesystem(switchesActive ? 1 : 0);
      var sealed = active.getFSDirectory().getINode(path.toString()).asFile();
      assertFalse(sealed.isUnderConstruction());
      assertEquals(1, sealed.numBlocks());
      assertEquals(data.length, sealed.computeFileSize());
      var version = active.getExtendedBlock(sealed.getLastBlock());
      assertArrayEquals(data, writerPeer(replacementUuid).readNativeBlock(version));
      cluster.triggerBlockReports();
      try (var in = fs.open(path)) {
        byte[] actual = new byte[data.length];
        in.readFully(actual);
        assertArrayEquals(data, actual);
        assertEquals(-1, in.read());
      }
      if (scenario == ReplacementScenario.NONE) {
        assertRecoveredWriterDelivery(ns, sealed, remote, remoteUuid, data);
      }
    }
  }

  private void restartReplacementBeforeRecovery(org.apache.hadoop.fs.FSDataOutputStream out,
      byte[] data, FSNamesystem ns, long file, ExtendedBlock source) throws Exception {
    var previous = org.apache.hadoop.hdfs.DFSClientFaultInjector.get();
    var firstAckDropped = new java.util.concurrent.atomic.AtomicBoolean();
    var restarted = new java.util.concurrent.atomic.AtomicBoolean();
    var hook = new org.apache.hadoop.hdfs.DFSClientFaultInjector() {
      @Override
      public void beforeDatacenterAsyncWriterRecovery() throws IOException {
        if (firstAckDropped.compareAndSet(true, false)) {
          var state = ns.getDatacenterAsyncNamespace();
          var ready = state.recordedWriterReady(file, source);
          assertTrue(ready != null);
          var members = ready.outcome().getTarget().getTarget().getPipelineIntent().getMembers();
          String uuid = members.get(members.size() - 1).getDatanodeUuid();
          assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
          try {
            awaitStatusAuthority(ns);
          } catch (Exception failure) {
            throw new IOException("Replacement DataNode did not resume authority", failure);
          }
          restarted.set(true);
        }
      }
    };
    org.apache.hadoop.hdfs.DFSClientFaultInjector.set(hook);
    try {
      loseFirstReplacementAck(out, data, () -> firstAckDropped.set(true));
      assertTrue(restarted.get());
    } finally {
      org.apache.hadoop.hdfs.DFSClientFaultInjector.set(previous);
    }
  }

  private void loseFirstReplacementAck(org.apache.hadoop.fs.FSDataOutputStream out, byte[] data,
      org.apache.hadoop.util.functional.RunnableRaisingIOE beforeDrop) throws Exception {
    var previous = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    var pending = new java.util.concurrent.atomic.AtomicBoolean(true);
    var action = new java.util.concurrent.FutureTask<Void>(() -> {
      beforeDrop.apply();
      return null;
    });
    // Construct on the test thread so newly started NN services belong to its thread group.
    var control = new Thread(action, "replacement-ack-test-control");
    control.setDaemon(true);
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void delaySendingAckToUpstream(String upstream) throws IOException {
            if (pending.compareAndSet(true, false)) {
              control.start();
              try {
                action.get(20, java.util.concurrent.TimeUnit.SECONDS);
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted before dropping replacement acknowledgment",
                    interrupted);
              } catch (java.util.concurrent.ExecutionException
                  | java.util.concurrent.TimeoutException failure) {
                throw new IOException("Replacement acknowledgment fault setup failed", failure);
              }
              throw new IOException("Test loss of first acknowledgment on replacement pipeline");
            }
          }
        });
    try {
      out.write(data, 513, data.length - 513);
      out.hsync();
      assertFalse(pending.get());
      assertTrue(action.isDone());
      action.get();
    } finally {
      action.cancel(true);
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
    }
  }

  private void continueReplacementAfterCheckpoint(org.apache.hadoop.fs.FSDataOutputStream out,
      Path path, FSNamesystem active, INodeFile file, byte[] data) throws Exception {
    int checkpoint = 537;
    var source = active.getExtendedBlock(file.getLastBlock());
    assertRecoveredWriterCheckpoint(active, path, checkpoint, 18);
    cluster.rollEditLogAndTail(0);
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    var promoted = cluster.getNamesystem(1);
    awaitStatusAuthority(promoted);
    out.write(data, checkpoint, data.length - checkpoint);
    out.hsync();
    var current = promoted.getFSDirectory().getInode(file.getId()).asFile().getLastBlock();
    assertEquals(source.getBlockId(), current.getBlockId());
    assertTrue(current.getGenerationStamp() > source.getGenerationStamp());
    var decision = promoted.getDatacenterAsyncNamespace().writerSuccessor(file.getId(), source);
    assertEquals(checkpoint, decision.getCut());
    assertRecoveredWriterCheckpoint(promoted, path, data.length, 21);
  }

  private void promoteWriterStandby() throws IOException {
    try {
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
    } catch (Exception failure) {
      throw new IOException("Unable to switch NameNode during writer recovery test", failure);
    }
  }

  private void failoverBeforeWriterResume(DatacenterAsyncNamespace state, long file,
      ExtendedBlock source) throws IOException {
    assertTrue(state.recordedWriterReady(file, source) != null);
    try {
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      awaitStatusAuthority(cluster.getNamesystem(1));
    } catch (Exception failure) {
      throw new IOException("Unable to switch NameNode before writer resume response", failure);
    }
    throw new org.apache.hadoop.ipc.StandbyException("Test lost resume response at failover");
  }

  private void stopAsyncWriterMember(FSNamesystem ns, String uuid) throws IOException {
    int index = writerNodeIndex(uuid);
    var dn = cluster.getDataNodes().get(index);
    org.apache.hadoop.hdfs.server.datanode.DataNodeTestUtils.setHeartbeatsDisabledForTests(
        dn, true);
    org.apache.hadoop.hdfs.DFSTestUtil.setDatanodeDead(
        NameNodeAdapter.getDatanode(ns, dn.getDatanodeId()));
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil
        .checkHeartbeat(ns.getBlockManager());
    cluster.stopDataNode(index);
  }

  @Test
  public void testOrdinaryAsyncOutputRecoversTwiceThenSealsAndDelivers() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var parent = new Path("/ordinary-async-recovery-twice");
      var path = new Path(parent, "file");
      var data = new byte[537];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (i * 17 + 3);
      }
      var injector = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
      var loseNext = new java.util.concurrent.atomic.AtomicBoolean();
      var losses = new java.util.concurrent.atomic.AtomicInteger();
      var predecessors = new java.util.ArrayList<ExtendedBlock>();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
          new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
            @Override
            public void delaySendingAckToUpstream(String upstream) throws IOException {
              if (loseNext.compareAndSet(true, false)) {
                losses.incrementAndGet();
                throw new IOException("Test loss of pipeline acknowledgment");
              }
            }
          });
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(data, 0, 513);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        long block = file.getLastBlock().getBlockId();
        long stamp = file.getLastBlock().getGenerationStamp();
        int offset = 513;
        int imageVersion = 18;
        for (int length : new int[]{11, 13}) {
          predecessors.add(new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock())));
          loseNext.set(true);
          out.write(data, offset, length);
          offset += length;
          out.hsync();
          assertFalse(loseNext.get());
          assertEquals(block, file.getLastBlock().getBlockId());
          assertTrue(file.getLastBlock().getGenerationStamp() > stamp);
          stamp = file.getLastBlock().getGenerationStamp();
          assertRecoveredWriterCheckpoint(ns, path, offset, imageVersion);
          imageVersion = 21;
        }
      } finally {
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(injector);
      }
      assertEquals(2, losses.get());
      var file = ns.getFSDirectory().getINode(path.toString()).asFile();
      assertFalse(file.isUnderConstruction());
      assertEquals(1, file.numBlocks());
      assertEquals(data.length, file.computeFileSize());
      cluster.triggerBlockReports();
      try (var in = fs.open(path)) {
        byte[] actual = new byte[data.length];
        in.readFully(actual);
        assertArrayEquals(data, actual);
        assertEquals(-1, in.read());
      }
      assertRecoveredWriterDelivery(ns, file, remote, data);
      var version = new ExtendedBlock(ns.getExtendedBlock(file.getLastBlock()));
      byte[] delivered = ns.getDatacenterAsyncNamespace().records().get(0).toBytes();
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      assertTrue(cluster.restartDataNode(2));
      cluster.waitActive(1);
      awaitStatusAuthority(cluster.getNamesystem(1));
      assertArrayEquals(data, writerPeer(cluster.getDataNodes().get(2).getDatanodeUuid())
          .readNativeBlock(version));
      assertArrayEquals(delivered,
          cluster.getNamesystem(1).getDatacenterAsyncNamespace().records().get(0).toBytes());
      assertRecoveredSnapshotDelete(parent, path, file.getId(), version, predecessors, data);
    }
  }

  private void assertRecoveredSnapshotDelete(Path parent, Path path, long fileId,
      ExtendedBlock block, List<ExtendedBlock> predecessors, byte[] data) throws Exception {
    var active = cluster.getNamesystem(1);
    var standby = cluster.getNamesystem(0);
    var state = active.getDatacenterAsyncNamespace();
    var tail = standby.getDatacenterAsyncNamespace();
    var manager = active.getBlockManager().getDatanodeManager();
    var target = manager.getDatanode(cluster.getDataNodes().get(2).getDatanodeUuid());
    var attempt = state.prepareDelivery(fileId, block, target.getDatanodeUuid(),
        target.getStorageInfos()[0].getStorageID());
    var command = sealedCommandForTest(active, attempt, target);
    var source = manager.getDatanode(
        attempt.getReservation().getPipelineIntent().getMembers().get(0).getDatanodeUuid());
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        source, cluster.getConfiguration(1), 10000, false)) {
      receipt = rpc.deliverDatacenterAsyncSealed(command.toBytes());
    }

    try (var promoted = cluster.getFileSystem(1)) {
      promoted.allowSnapshot(parent);
      var retained = promoted.createSnapshot(parent, "retained");
      assertTrue(promoted.delete(path, false));
      try (var in = promoted.open(new Path(retained, path.getName()))) {
        assertArrayEquals(data, in.readAllBytes());
      }
      assertEquals(1, state.preparedDeliveries().size());
      cluster.rollEditLogAndTail(1);
      standby.getEditLogTailer().doTailEdits();
      assertEquals(1, tail.preparedDeliveries().size());
      for (var predecessor : predecessors) {
        assertTrue(tail.writerRecovery(fileId, predecessor) != null);
      }

      promoted.deleteSnapshot(parent, "retained");
    }
    long before = active.getEditLog().getLastWrittenTxId();
    var failure = assertThrows(IOException.class,
        () -> state.commitDeliveredSeal(attempt, receipt));
    assertTrue(failure.getMessage().contains("No current committed delivery"));
    assertEquals(before, active.getEditLog().getLastWrittenTxId());
    cluster.rollEditLogAndTail(1);
    standby.getEditLogTailer().doTailEdits();
    for (var namespace : List.of(state, tail)) {
      assertTrue(namespace.records().isEmpty());
      assertTrue(namespace.preparedDeliveries().isEmpty());
      for (var predecessor : predecessors) {
        assertTrue(namespace.writerRecovery(fileId, predecessor) == null);
        assertTrue(namespace.writerSuccessor(fileId, predecessor) == null);
        assertTrue(namespace.writerBarriers(fileId, predecessor).isEmpty());
      }
    }
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    tail.saveImage(image, layout);
    var loaded = new DatacenterAsyncNamespace(standby);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    loaded.validateLoadedImage(true, true);
    assertTrue(loaded.records().isEmpty());
  }

  private void assertRecoveredWriterPrefixDelivery(FSNamesystem active, Path path,
      DatacenterAsyncAuthorityTestPeer remote, byte[] expected) throws Exception {
    var file = active.getFSDirectory().getINode(path.toString()).asFile();
    var version = active.getExtendedBlock(file.getLastBlock());
    var state = active.getDatacenterAsyncNamespace();
    var uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
    var node = active.getBlockManager().getDatanodeManager().getDatanode(uuid);
    var attempt = state.prepareGrowingDelivery(file.getId(), version, uuid,
        node.getStorageInfos()[0].getStorageID());
    var client = fs.getClient().getNamenode();
    assertEquals(-1, client.getBlockLocations(path.toString(), 0, expected.length, true)
        .getLastLocatedBlock().getConfirmedAsyncReadLength());
    var credit = state.dispatchPrefixDelivery(attempt, cluster.getConfiguration(0));
    assertEquals(expected.length, credit.getAttempt().getBlock().getNumBytes());
    remote.openReadRange(version, 0, expected.length);
    assertThrows(IOException.class, () -> remote.openReadRange(version, expected.length, 1));
    assertArrayEquals(expected, java.nio.file.Files.readAllBytes(remote.localBlockFile(version)));
    var ordinary = client.getBlockLocations(path.toString(), 0, expected.length)
        .getLastLocatedBlock();
    assertEquals(-1, ordinary.getConfirmedAsyncReadLength());
    var routed = client.getBlockLocations(path.toString(), 0, expected.length, true)
        .getLastLocatedBlock();
    assertEquals(expected.length, routed.getConfirmedAsyncReadLength());
    assertEquals(ordinary.getLocations().length + 1, routed.getLocations().length);
    assertTrue(java.util.Arrays.stream(routed.getLocations())
        .anyMatch(location -> uuid.equals(location.getDatanodeUuid())));
    fs.getConf().setBoolean("dfs.client.datacenter.async.prefix.read.routing.enabled", true);
    try (var in = fs.open(path)) {
      assertArrayEquals(expected, in.readAllBytes());
    } finally {
      fs.getConf().unset("dfs.client.datacenter.async.prefix.read.routing.enabled");
    }
    assertTrue(file.isUnderConstruction());
  }

  private void assertRecoveredWriterDelivery(FSNamesystem active, INodeFile file,
      DatacenterAsyncAuthorityTestPeer remote, byte[] expected) throws Exception {
    assertRecoveredWriterDelivery(active, file, remote,
        cluster.getDataNodes().get(2).getDatanodeUuid(), expected);
  }

  private void assertRecoveredWriterDelivery(FSNamesystem active, INodeFile file,
      DatacenterAsyncAuthorityTestPeer remote, String uuid, byte[] expected) throws Exception {
    var block = active.getExtendedBlock(file.getLastBlock());
    var state = active.getDatacenterAsyncNamespace();
    var node = active.getBlockManager().getDatanodeManager().getDatanode(uuid);
    var attempt = state.prepareDelivery(file.getId(), block, uuid,
        node.getStorageInfos()[0].getStorageID());
    var delivered = state.dispatchSealedDelivery(attempt, cluster.getConfiguration(0));
    assertArrayEquals(expected, remote.readNativeBlock(block));
    assertArrayEquals(delivered.toBytes(), state.records().get(0).toBytes());
    long tx = active.getEditLog().getLastWrittenTxId();
    assertArrayEquals(delivered.toBytes(),
        state.dispatchSealedDelivery(attempt, cluster.getConfiguration(0)).toBytes());
    assertEquals(tx, active.getEditLog().getLastWrittenTxId());
    cluster.rollEditLogAndTail(0);
    var standby = cluster.getNamesystem(1);
    standby.getEditLogTailer().doTailEdits();
    assertArrayEquals(delivered.toBytes(),
        standby.getDatacenterAsyncNamespace().records().get(0).toBytes());
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    state.saveImage(image, layout);
    var loaded = new DatacenterAsyncNamespace(active);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(delivered.toBytes(), loaded.records().get(0).toBytes());
  }

  private void assertRecoveredWriterCheckpoint(FSNamesystem active, Path path, long length,
      int imageVersion) throws IOException {
    var file = active.getFSDirectory().getINode(path.toString()).asFile();
    var block = active.getExtendedBlock(file.getLastBlock());
    var state = active.getDatacenterAsyncNamespace();
    var prefix = state.prefixState(file.getId(), block);
    assertEquals(length, prefix.toProto().getDurableLength());
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    state.saveImage(image, layout);
    assertEquals(imageVersion, java.nio.ByteBuffer.wrap(image.toByteArray()).getInt(4));
    var loaded = new DatacenterAsyncNamespace(active);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(prefix.toBytes(), loaded.prefixState(file.getId(), block).toBytes());
  }

  @Test
  public void testNativeResumedPipelineAppendsAtPartialChecksumAndSeals() throws Exception {
    resumedWriterOverWire = true;
    asyncEditLoggingForTest = false;
    verifyPublicationAndResumedWriter();
  }

  @Test
  public void testPublicationIntentNeedsMigratedAllCurrentMembersAndRetainsFenceAfterRestart()
      throws Exception {
    verifyPublicationAndResumedWriter();
  }

  private void verifyPublicationAndResumedWriter()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-publication-intent");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] payload = new byte[513];
        java.util.Arrays.fill(payload, (byte) 73);
        out.write(payload);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, resumedWriterOverWire ? 520 : 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = writerPeer(uuid);
        // The local native map is still present before production prepare withdraws it.
        var raw = selected.localBlockFile(block);
        var decision = preparePublicationSuccessor(ns, path, holder, head);
        var target = preparePublicationTarget(ns, path, holder, decision);
        if (resumedWriterOverWire) {
          adoptPublicationTargetViaRpc(ns, path, holder, target);
        } else {
          adoptEveryTarget(ns, path, holder, target);
        }
        var all = collectEveryAdoptedEvidence(ns, path, holder, target);
        var outcome = resumedWriterOverWire ? ns.getDatacenterAsyncNamespace()
            .writerOutcome(file, block) : ns.commitDatacenterAsyncWriterAdoptionOutcome(
                path.toString(), file, holder, block, 0, all);
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, uuid, all)); // Outcome23 is not migration24.
        if (resumedWriterOverWire) {
          migratePublicationTargetViaRpc(ns, path, holder, outcome);
        } else {
          ns.activateDatacenterAsyncWriter(path.toString(), file, holder, block, outcome, all);
        }
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, "wrong-owner", block, uuid, all));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, "unknown-dn", all));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, uuid, all.subList(0, 1)));
        var duplicate = new java.util.ArrayList<>(all);
        duplicate.set(1, all.get(0));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, uuid, duplicate));
        long tx = ns.getEditLog().getLastWrittenTxId();
        var grant = ns.prepareDatacenterAsyncWriterPublication(path.toString(), file, holder,
            block, uuid, all);
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        assertPublicationCommandDomains(ns, grant);
        String storage = grant.getCommand().getScope().getReceiver().getStorageId();
        var store = selected.writerTransitionStore(storage);
        byte[] adopted = store.readWriterAdoptedState(block.getBlockId()).toBytes();
        var directory = raw.getParent().getParent().resolve(
            org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncStorageLayout.ROOT)
            .resolve("replicas");
        var original = directory.resolve(block.getBlockName() + ".state");
        byte[] originalState = java.nio.file.Files.readAllBytes(original);
        var oldAdoption = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, target, uuid);
        assertPublicationIntentIo(selected, store, grant, raw, original, originalState);
        assertPreparedWriterHidden(selected, target.getTarget().getAllocatedBlock(), 513);
        assertThrows(IOException.class, () -> selected.commitWriterAdoption(oldAdoption));
        assertArrayEquals(adopted, store.readWriterAdoptedState(block.getBlockId()).toBytes());
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(target.getTarget(), false, Time.now() + 30000));
        byte[] frozen = store.readWriterPublicationIntent(block.getBlockId()).toBytes();
        assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var restarted = writerPeer(uuid);
        assertTrue(restarted.preparedWriter(block.getBlockId()) == null);
        assertFalse(restarted.reportsReplica(block.getBlockId()));
        var retained = restarted.writerTransitionStore(storage);
        assertArrayEquals(frozen, retained.readWriterPublicationIntent(block.getBlockId())
            .toBytes());
        assertThrows(IOException.class, () -> restarted.beginWriterPublication(grant));
        assertThrows(IOException.class, () -> restarted.localBlockFile(block));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, uuid, all)); // New boot requires refresh.
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterPublication(
            path.toString(), file, holder, block, uuid, all)); // No history-as-live after HA.
        assertThrows(IOException.class, () -> restarted.beginWriterPublication(grant));
        assertArrayEquals(frozen, retained.readWriterPublicationIntent(block.getBlockId())
            .toBytes());
        assertPublicationForwardAfterHa(active, path, holder, target, uuid, frozen);
        assertArrayEquals(originalState, java.nio.file.Files.readAllBytes(original));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // PREPARED publication intent is not writer STATE/map publication or packet WRITE.
        }
      }
    }
  }

  private static void assertPreparedWriterHidden(DatacenterAsyncAuthorityTestPeer peer,
      ExtendedBlock expected, long cut) throws IOException {
    var replica = peer.preparedWriter(expected.getBlockId());
    assertTrue(replica != null);
    assertEquals(expected.getBlockId(), replica.getBlockId());
    assertEquals(expected.getGenerationStamp(), replica.getGenerationStamp());
    assertEquals(cut, replica.getBytesAcked());
    assertEquals(cut, replica.getBytesOnDisk());
    assertThrows(IOException.class, () -> peer.localBlockFile(expected));
    assertFalse(peer.reportsReplica(expected.getBlockId()));
  }

  private void assertPublicationForwardAfterHa(FSNamesystem active, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target,
      String uuid, byte[] oldIntent) throws Exception {
    var source = target.getDecision().getHead().getSource();
    var block = source.getAllocatedBlock();
    long file = source.getFileId();
    var observed = collectEveryAdoptedEvidence(active, path, holder, target);
    var next = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
        block, target.getRevision(), observed);
    var adoption = active.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
        block, next, uuid);
    var selected = writerPeer(uuid);
    var store = selected.writerTransitionStore(adoption.getCommand().getScope()
        .getReceiver().getStorageId());
    long id = block.getBlockId();
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterAdoptedAt("afterRename")) {
      assertThrows(IOException.class, () -> selected.commitWriterAdoption(adoption));
    }
    // New adopted STATE and the previous intent must coexist after an interrupted refresh.
    assertEquals(next.getRevision(), store.readWriterAdoptedState(id).getPlan().getTarget()
        .getRevision());
    assertArrayEquals(oldIntent, store.readWriterPublicationIntent(id).toBytes());
    assertTrue(store.hasWriterTransition(id));
    assertThrows(IOException.class, () -> selected.localBlockFile(block));
    adoptEveryTarget(active, path, holder, next);
    assertTrue(selected.preparedWriter(id) == null);
    var fresh = collectEveryAdoptedEvidence(active, path, holder, next);
    var accepted = active.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(), file, holder,
        block, target.getRevision(), fresh);
    var command = active.prepareDatacenterAsyncWriterPublication(path.toString(), file, holder,
        block, uuid, fresh);
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterPublicationAt("afterFileSync")) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(command));
    }
    assertArrayEquals(oldIntent, store.readWriterPublicationIntent(id).toBytes());
    var installedState = store.writerCutDataPath(id).resolveSibling("blk_" + id
        + ".writer-installed-state");
    byte[] previousInstalled = java.nio.file.Files.readAllBytes(installedState);
    byte[] ready = selected.beginWriterPublication(command);
    assertFalse(java.util.Arrays.equals(previousInstalled,
        java.nio.file.Files.readAllBytes(installedState)));
    byte[] binding = assertWriterReadyReceipt(active, command, ready,
        store.readWriterPublicationIntent(id).toBytes());
    assertArrayEquals(binding, assertWriterReadyReceipt(active, command,
        selected.beginWriterPublication(command), store.readWriterPublicationIntent(id).toBytes()));
    var otherCommand = active.prepareDatacenterAsyncWriterPublication(path.toString(),
        file, holder, block, uuid, fresh);
    var keys = active.getBlockManager().getBlockTokenSecretManager();
    var parsedReady = keys.verifyDatacenterAsyncProof(ready,
        DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT);
    assertThrows(IOException.class, () -> parsedReady.requireWriterReady(
        otherCommand.getCommand(), binding));
    byte[] changed = binding.clone();
    changed[0] ^= 1;
    assertThrows(IOException.class,
        () -> parsedReady.requireWriterReady(command.getCommand(), changed));
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(ready,
        DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT));
    assertPreparedWriterHidden(selected, next.getTarget().getAllocatedBlock(),
        next.getDecision().getCut());
    assertArrayEquals(accepted.toBytes(), store.readWriterPublicationIntent(id).getMigration()
        .toBytes());
    assertThrows(IOException.class, () -> selected.commitWriterAdoption(adoption));
    assertThrows(IOException.class, () -> selected.localBlockFile(block));
    assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
        .issueInitialWriterGrant(next.getTarget(), false, Time.now() + 30000));
    assertAllWriterReady(active, path, holder, accepted, fresh);
  }

  private void assertAllWriterReady(FSNamesystem active, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence> fresh) throws Exception {
    var source = outcome.getTarget().getDecision().getHead().getSource();
    long file = source.getFileId();
    var block = source.getAllocatedBlock();
    var requests = new java.util.ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request>();
    var receipts = new java.util.ArrayList<byte[]>();
    for (var member : outcome.getTarget().getTarget().getPipelineIntent().getMembers()) {
      var uuid = member.getDatanodeUuid();
      var request = active.prepareDatacenterAsyncWriterPublication(path.toString(),
          file, holder, block, uuid, fresh);
      requests.add(request);
      receipts.add(requestWriterPublication(active, request));
    }
    var ns = active.getDatacenterAsyncNamespace();
    long before = active.getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterReady(
        path.toString(), file, holder, block, requests.subList(0, 1), receipts.subList(0, 1),
        fresh.subList(0, 1)));
    var duplicate = new java.util.ArrayList<>(requests);
    duplicate.set(1, requests.get(0));
    assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterReady(
        path.toString(), file, holder, block, duplicate, receipts, fresh));
    var wrong = new java.util.ArrayList<>(receipts);
    wrong.set(0, receipts.get(1));
    assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterReady(
        path.toString(), file, holder, block, requests, wrong, fresh));
    assertTrue(ns.recordedWriterReady(file, block) == null);
    assertEquals(before, active.getEditLog().getLastWrittenTxId());

    assertThrows(IOException.class, () -> active.issueDatacenterAsyncWriterActivationGrants(
        path.toString(), file, holder, block, requests, receipts, fresh));
    assertThrows(IOException.class, () -> active.issueDatacenterAsyncWriterResumeGrants(
        path.toString(), file, holder, block, requests, receipts, fresh));
    var ready = active.commitDatacenterAsyncWriterReady(
        path.toString(), file, holder, block, requests, receipts, fresh);
    long tx = active.getEditLog().getLastWrittenTxId();
    assertTrue(tx > before && active.getEditLog().getSyncTxId() >= tx);
    assertArrayEquals(ready.toBytes(), active.commitDatacenterAsyncWriterReady(
        path.toString(), file, holder, block, requests, receipts, fresh).toBytes());
    assertEquals(tx, active.getEditLog().getLastWrittenTxId());
    assertArrayEquals(outcome.toBytes(), ready.outcome().toBytes());

    var resume = active.issueDatacenterAsyncWriterResumeGrants(
        path.toString(), file, holder, block, requests, receipts, fresh);
    var grants = active.issueDatacenterAsyncWriterActivationGrants(
        path.toString(), file, holder, block, requests, receipts, fresh);
    assertEquals(requests.size(), grants.size());
    var keys = active.getBlockManager().getBlockTokenSecretManager();
    for (int n = 0; n < grants.size(); n++) {
      var proof = keys.verifyDatacenterAsyncProof(grants.get(n),
          DatacenterAsyncProof.Purpose.WRITER_ACTIVATION_GRANT);
      var reply = keys.verifyDatacenterAsyncProof(receipts.get(n),
          DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT);
      proof.requireWriterActivation(requests.get(n).getCommand(),
          reply.getClaims().getContentDigest());
      var publication = requests.get(n);
      var command = publication.getCommand();
      var other = requests.get((n + 1) % grants.size()).getCommand();
      assertThrows(IOException.class, () -> proof.requireWriterActivation(other,
          reply.getClaims().getContentDigest()));
      byte[] grant = grants.get(n);
      var memberPeer = writerPeer(command.getScope().getReceiver().getDatanodeUuid());
      assertFalse(memberPeer.reportsReplica(block.getBlockId()));
      var resumeRequest = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterPublicationCommand.Request(command, resume.get(n));
      assertThrows(IOException.class, () -> persistWriterResume(active, resumeRequest));
      var wrongReceiver = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterPublicationCommand.Request(other, grant);
      assertWrongPublicationReceiver(active, command.getScope().getReceiver().getDatanodeUuid(),
          wrongReceiver);
      assertThrows(IOException.class, () -> activateWriterReplica(active, publication));
      assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(grant,
          DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT));
      var activation = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterPublicationCommand.Request(command, grant);
      var replica = memberPeer.preparedWriter(block.getBlockId());
      var metadata = replica.getMetaFile().toPath();
      byte[] original = java.nio.file.Files.readAllBytes(metadata);
      byte[] changed = original.clone();
      changed[changed.length - 1] ^= 1;
      java.nio.file.Files.write(metadata, changed);
      try {
        assertThrows(IOException.class, () -> activateWriterReplica(active, activation));
        assertEquals("null", memberPeer.nativeReplica(block.getBlockId()));
        assertFalse(memberPeer.reportsReplica(block.getBlockId()));
      } finally {
        java.nio.file.Files.write(metadata, original);
      }
      activateWriterReplica(active, activation);
      activateWriterReplica(active, activation);
      assertTrue(memberPeer.nativeReplica(block.getBlockId()).contains("RBW"));
      assertFalse(memberPeer.reportsReplica(block.getBlockId()));
      var store = memberPeer.writerTransitionStore(command.getScope().getReceiver().getStorageId());
      long id = block.getBlockId();
      byte[] oldState = store.readWriterAdoptedState(id).getPlan().getMarker()
          .getSource().toBytes();
      assertThrows(IOException.class, () -> persistWriterResume(active, activation));
      assertThrows(IOException.class, () -> store.readCurrentWriterResume(id));
      if (n == 0) {
        try (var failed = DatacenterAsyncAuthorityTestPeer.failWriterResumeAfterRename()) {
          var problem = assertThrows(IOException.class,
              () -> persistWriterResume(active, resumeRequest));
          assertTrue(problem.getMessage().contains("failure after rename"));
          // Same retry only forces the directory. A second rename would fail here.
          persistWriterResume(active, resumeRequest);
        }
      } else {
        persistWriterResume(active, resumeRequest);
      }
      assertArrayEquals(outcome.toBytes(), store.readCurrentWriterResume(id)
          .getMigration().toBytes());
      assertArrayEquals(oldState, store.readWriterAdoptedState(id).getPlan().getMarker()
          .getSource().toBytes());
      assertFalse(memberPeer.reportsReplica(id));
      keys.verifyDatacenterAsyncProof(requestWriterPublication(active, publication),
          DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT)
          .requireWriterReady(command, reply.getClaims().getContentDigest());
    }
    assertThrows(IOException.class, () -> active.issueDatacenterAsyncWriterActivationGrants(
        path.toString(), file, holder, block, requests, wrong, fresh));
    assertThrows(IOException.class, () -> active.issueDatacenterAsyncWriterResumeGrants(
        path.toString(), file, holder, block, requests, wrong, fresh));
    assertWriterResumeGrants(outcome, keys, resume, receipts);
    var finalized = verifyResumedWriterSeal(active, path, holder, outcome, resume);
    assertEquals(tx, active.getEditLog().getLastWrittenTxId());

    cluster.rollEditLogAndTail(1);
    var standby = cluster.getNamesystem(0);
    standby.getEditLogTailer().doTailEdits();
    assertArrayEquals(ready.toBytes(), standby.getDatacenterAsyncNamespace()
        .recordedWriterReady(file, block).toBytes());
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    ns.saveImage(image, layout);
    assertEquals(16, java.nio.ByteBuffer.wrap(image.toByteArray()).getInt(4));
    var loaded = new DatacenterAsyncNamespace(active);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(ready.toBytes(), loaded.recordedWriterReady(file, block).toBytes());
    assertThrows(IOException.class, () -> ns.issueInitialWriterGrant(
        outcome.getTarget().getTarget(), false, Time.now() + 30000));

    var promoted = assertJournaledSuccessorSeal(active, path, holder, outcome, finalized);
    if (!resumedWriterOverWire) {
      assertWriterResumeAfterRestart(promoted, outcome, requests.get(0).getCommand(),
          resume.get(0));
    }
  }

  private void assertWrongPublicationReceiver(FSNamesystem ns, String receiver,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request) throws IOException {
    if (!resumedWriterOverWire) {
      assertThrows(IOException.class, () -> writerPeer(receiver).activateWriter(request));
      return;
    }
    try (var rpc = writerControlRpc(ns, receiver)) {
      assertThrows(IOException.class,
          () -> rpc.activateDatacenterAsyncWriterReplica(request.toBytes()));
    }
  }

  private byte[] requestWriterPublication(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request) throws IOException {
    String uuid = request.getCommand().getScope().getReceiver().getDatanodeUuid();
    if (!resumedWriterOverWire) {
      return writerPeer(uuid).beginWriterPublication(request);
    }
    try (var rpc = writerControlRpc(ns, uuid)) {
      return rpc.beginDatacenterAsyncWriterPublication(request.toBytes());
    }
  }

  private void activateWriterReplica(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request) throws IOException {
    String uuid = request.getCommand().getScope().getReceiver().getDatanodeUuid();
    if (!resumedWriterOverWire) {
      writerPeer(uuid).activateWriter(request);
      return;
    }
    try (var rpc = writerControlRpc(ns, uuid)) {
      rpc.activateDatacenterAsyncWriterReplica(request.toBytes());
    }
  }

  private void persistWriterResume(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request) throws IOException {
    String uuid = request.getCommand().getScope().getReceiver().getDatanodeUuid();
    if (!resumedWriterOverWire) {
      writerPeer(uuid).persistWriterResume(request);
      return;
    }
    try (var rpc = writerControlRpc(ns, uuid)) {
      rpc.persistDatacenterAsyncWriterResume(request.toBytes());
    }
  }

  private SealedWriterEvidence verifyResumedWriterSeal(FSNamesystem active, Path path,
      String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      java.util.List<byte[]> resume) throws Exception {
    var decision = outcome.getTarget().getDecision();
    var exact = outcome.getTarget().getTarget().getPipelineIntent().getCapacity();
    exact.setNumBytes(decision.getCut());
    var finalized = resumedWriterOverWire ? appendResumedBlock(active, outcome, resume, exact)
        : new SealedWriterEvidence(exact, decision.getContentDigest(),
            assertNativeResumedWriterAdmission(active, outcome, resume));
    assertSuccessorSealEvidence(active, path, holder, outcome, finalized);
    return finalized;
  }

  private FSNamesystem assertJournaledSuccessorSeal(FSNamesystem active, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      SealedWriterEvidence finalized) throws Exception {
    var source = outcome.getTarget().getDecision().getHead().getSource();
    var exact = finalized.block();
    var receipts = finalized.receipts();
    long file = source.getFileId();
    var origin = source.getAllocatedBlock();
    String boundary = java.util.UUID.randomUUID().toString();
    var log = active.getEditLog();
    long before = log.getLastWrittenTxId();
    assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterSuccessorSeal(
        path.toString(), file, holder, origin, exact, boundary, receipts.subList(0, 1)));
    assertEquals(before, log.getLastWrittenTxId());

    if (resumedWriterOverWire) {
      assertSuccessorSealRpcCommit(path, file, holder, origin, boundary, finalized);
      log = active.getEditLog();
    } else {
      active.commitDatacenterAsyncWriterSuccessorSeal(path.toString(), file, holder, origin,
          exact, boundary, receipts);
    }
    var seal = active.getDatacenterAsyncNamespace().records().get(0);
    long tx = log.getLastWrittenTxId();
    assertEquals(before + 1, tx);
    assertTrue(log.getSyncTxId() >= tx);
    assertTrue(active.getBlockManager().getStoredBlock(exact.getLocalBlock()).isComplete());
    assertEquals(exact.getNumBytes(), seal.getDurablePrefix());
    assertArrayEquals(finalized.digest(), seal.getDurableDigest());
    assertArrayEquals(seal.toBytes(), active.commitDatacenterAsyncWriterSuccessorSeal(
        path.toString(), file, holder, origin, exact, boundary, java.util.List.of()).toBytes());
    assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterSuccessorSeal(
        path.toString(), file, holder, origin, exact, java.util.UUID.randomUUID().toString(),
        receipts));
    assertEquals(tx, log.getLastWrittenTxId());

    cluster.rollEditLogAndTail(1);
    var standby = cluster.getNamesystem(0);
    standby.getEditLogTailer().doTailEdits();
    assertTrue(standby.getBlockManager().getStoredBlock(exact.getLocalBlock()).isComplete());
    assertArrayEquals(seal.toBytes(),
        standby.getDatacenterAsyncNamespace().records().get(0).toBytes());
    cluster.transitionToStandby(1);
    cluster.transitionToActive(0);
    long promotedBeforeRetry = standby.getEditLog().getLastWrittenTxId();
    if (resumedWriterOverWire) {
      var rpc = fs.getClient().getNamenode();
      rpc.commitDatacenterAsyncWriterSuccessorSeal(path.toString(), file, holder, origin, exact,
          boundary, java.util.List.of());
      assertEquals(promotedBeforeRetry, standby.getEditLog().getLastWrittenTxId());
      assertTrue(rpc.completeDatacenterAsyncFile(path.toString(), file, holder, exact));
    } else {
      assertArrayEquals(seal.toBytes(), standby.commitDatacenterAsyncWriterSuccessorSeal(
          path.toString(), file, holder, origin, exact, boundary, java.util.List.of()).toBytes());
      assertEquals(promotedBeforeRetry, standby.getEditLog().getLastWrittenTxId());
      assertTrue(standby.completeDatacenterAsyncFile(path.toString(), file, holder, exact));
    }
    assertFalse(standby.getFSDirectory().getInode(file).asFile().isUnderConstruction());
    var image = new java.io.ByteArrayOutputStream();
    int layout = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    var ns = standby.getDatacenterAsyncNamespace();
    ns.saveImage(image, layout);
    assertEquals(17, java.nio.ByteBuffer.wrap(image.toByteArray()).getInt(4));
    var loaded = new DatacenterAsyncNamespace(standby);
    loaded.loadImage(new java.io.ByteArrayInputStream(image.toByteArray()), layout);
    assertArrayEquals(seal.toBytes(), loaded.records().get(0).toBytes());
    assertArrayEquals(outcome.toBytes(),
        loaded.recordedWriterReady(file, origin).outcome().toBytes());
    loaded.validateFileForClose(standby.getFSDirectory().getInode(file).asFile());
    return standby;
  }

  private void assertSuccessorSealRpcCommit(Path path, long file, String holder,
      ExtendedBlock origin, String boundary, SealedWriterEvidence finalized) throws Exception {
    var exact = finalized.block();
    var receipts = finalized.receipts();
    var standby = fs.getClient().getNamenode();
    var standbyError = assertThrows(org.apache.hadoop.ipc.RemoteException.class,
        () -> standby.commitDatacenterAsyncWriterSuccessorSeal(path.toString(), file, holder,
            origin, exact, boundary, receipts));
    assertEquals(org.apache.hadoop.ipc.StandbyException.class.getName(),
        standbyError.getClassName());

    var nn = cluster.getNameNode(1);
    var uri = java.net.URI.create("hdfs://" + org.apache.hadoop.net.NetUtils
        .getHostPortString(nn.getNameNodeAddress()));
    try (var client = new org.apache.hadoop.hdfs.DFSClient(uri, cluster.getConfiguration(1))) {
      var rpc = client.getNamenode();
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncWriterSuccessorSeal(
          path.toString(), file, holder, origin, exact, boundary, java.util.List.of()));
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncWriterSuccessorSeal(
          path.toString(), file, holder + "-other", origin, exact, boundary, receipts));
      assertThrows(IOException.class, () -> rpc.commitDatacenterAsyncWriterSuccessorSeal(
          path.toString(), file, holder, origin, exact, "bad", receipts));
      var log = NameNodeAdapterMockitoUtil.spyOnEditLog(nn);
      assertFalse(log instanceof FSEditLogAsync);
      var entered = new java.util.concurrent.CountDownLatch(1);
      var release = new java.util.concurrent.CountDownLatch(1);
      org.mockito.Mockito.doAnswer(call -> {
        entered.countDown();
        assertTrue(release.await(20, java.util.concurrent.TimeUnit.SECONDS));
        return call.callRealMethod();
      }).when(log).logSync();
      var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
      try {
        var commit = executor.submit(() -> {
          rpc.commitDatacenterAsyncWriterSuccessorSeal(path.toString(), file, holder, origin,
              exact, boundary, receipts);
          return null;
        });
        assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
        assertFalse(commit.isDone());
        var pending = assertThrows(org.apache.hadoop.ipc.RemoteException.class,
            () -> rpc.commitDatacenterAsyncWriterSuccessorSeal(path.toString(), file, holder,
                origin, exact, boundary, java.util.List.of()));
        assertEquals(org.apache.hadoop.ipc.RetriableException.class.getName(),
            pending.getClassName());
        release.countDown();
        commit.get(10, java.util.concurrent.TimeUnit.SECONDS);
      } finally {
        release.countDown();
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
      }
    }
  }

  private java.util.List<byte[]> assertNativeResumedWriterAdmission(FSNamesystem active,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      java.util.List<byte[]> grants) throws Exception {
    var target = outcome.getTarget();
    var finalized = new java.util.ArrayList<byte[]>();
    var intent = target.getTarget().getPipelineIntent();
    long cut = target.getDecision().getCut();
    var keys = active.getBlockManager().getBlockTokenSecretManager();
    var token = keys.generateDatacenterAsyncTransportToken("writer", intent, Time.now() + 30000);
    var targets = new org.apache.hadoop.hdfs.protocol.DatanodeInfo[intent.getMembers().size()];
    for (int n = 0; n < targets.length; n++) {
      targets[n] = active.getBlockManager().getDatanodeManager()
          .getDatanode(intent.getMembers().get(n).getDatanodeUuid());
    }
    var receiver = writerPeer(targets[0].getDatanodeUuid());
    var request = DatacenterAsyncAuthorityTestPeer.resumePacketRequest(
        intent, token, grants, targets, cut);
    var moved = DatacenterAsyncAuthorityTestPeer.resumePacketRequest(
        intent, token, grants, targets, cut + 1);
    assertThrows(IOException.class, () -> receiver.holdPacketAdmission(moved));
    try (var admitted = receiver.holdPacketAdmission(request)) {
      admitted.check();
      assertEquals(cut, admitted.getRequest().getResumeOffset());
      assertThrows(IOException.class, () -> receiver.holdPacketAdmission(request));
      try (var io = admitted.lockIo()) {
        assertThrows(IOException.class, () -> admitted.beforePacket(cut, 1, 1, false));
      }
      assertFalse(receiver.reportsReplica(intent.getCapacity().getBlockId()));
    }
    try (var retry = receiver.holdPacketAdmission(request)) {
      retry.check();
      var data = receiver.localBlockFile(intent.getCapacity());
      byte[] before = java.nio.file.Files.readAllBytes(data);
      long deadline = Time.now() + 30000;
      byte[] inspect = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.sourceInspectionGrant(
          intent, intent.getAuthorityEpoch(), true), deadline);
      String boundary = java.util.UUID.randomUUID().toString();
      assertThrows(IOException.class,
          () -> receiver.checkpointRecoveredReceiver(retry, inspect, boundary, deadline));
      try (var opened = receiver.openRecoveredReceiver(retry)) {
        assertThrows(IOException.class, () -> {
          try (var duplicate = receiver.openRecoveredReceiver(retry)) {
            throw new AssertionError("A second receiver opened the same admitted RBW");
          }
        });
        assertArrayEquals(before, java.nio.file.Files.readAllBytes(data));
        byte[] confirmed = receiver.checkpointRecoveredReceiver(retry, inspect, boundary, deadline);
        assertArrayEquals(target.getDecision().getContentDigest(), confirmed);
        assertArrayEquals(confirmed,
            receiver.checkpointRecoveredReceiver(retry, inspect, boundary, deadline));
        assertWriterProgress(receiver, outcome);
        assertRecoveredSeal(receiver, retry, outcome);
        var exact = intent.getCapacity();
        exact.setNumBytes(cut);
        assertThrows(IOException.class, () -> receiver.successorReceipt(grants.get(0), exact));
        receiver.placeRecoveredReceiver(retry);
        finalized.add(receiver.successorReceipt(grants.get(0), exact));
      }
    }
    var downstream = request.getWrite().toBuilder()
        .setStorageId(intent.getMembers().get(1).getStorageId())
        .clearTargets().clearTargetStorageIds().clearTargetStorageTypes().build();
    var tail = writerPeer(targets[1].getDatanodeUuid());
    var tailRequest = request.forwardTo(downstream, targets[1].getDatanodeUuid());
    try (var context = tail.holdPacketAdmission(tailRequest);
        var streams = tail.openRecoveredReceiver(context)) {
      var block = intent.getCapacity();
      block.setNumBytes(cut);
      byte[] expected = java.nio.file.Files.readAllBytes(tail.localBlockFile(block));
      tail.sealRecoveredReceiver(context, cut);
      tail.placeRecoveredReceiver(context);
      tail.placeRecoveredReceiver(context);
      assertFinalizedRecoveredReplica(tail, block, expected);
      assertThrows(IOException.class, () -> tail.successorReceipt(grants.get(0), block));
      finalized.add(tail.successorReceipt(grants.get(1), block));
    }
    return finalized;
  }

  private record SealedWriterEvidence(ExtendedBlock block, byte[] digest,
      java.util.List<byte[]> receipts) {
  }

  private SealedWriterEvidence appendResumedBlock(FSNamesystem active,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      java.util.List<byte[]> grants, ExtendedBlock block) throws Exception {
    var intent = outcome.getTarget().getTarget().getPipelineIntent();
    var targets = new org.apache.hadoop.hdfs.protocol.DatanodeInfo[intent.getMembers().size()];
    for (int i = 0; i < targets.length; i++) {
      targets[i] = active.getBlockManager().getDatanodeManager()
          .getDatanode(intent.getMembers().get(i).getDatanodeUuid());
    }
    var request = networkResumeHeader(active, outcome, block);
    var token = org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convert(
        request.getWrite().getHeader().getBaseHeader().getToken());
    int cut = Math.toIntExact(block.getNumBytes());
    assertEquals(cut, request.getResumeOffset());
    assertEquals(grants.size(), request.getResumeGrants().size());
    var networkGrants = request.getResumeGrants();
    var first = intent.getMembers().get(0);
    assertThrows(IOException.class, () -> fetchSuccessorReceipt(targets[0], block, token,
        networkGrants.get(0), first.getStorageId()), "An open RBW cannot issue FINALIZED evidence");
    byte[] original = java.nio.file.Files.readAllBytes(
        writerPeer(targets[0].getDatanodeUuid()).localBlockFile(block));
    assertEquals(cut, original.length);
    var checksum = intent.getChecksum();
    int chunkStart = cut - cut % checksum.getBytesPerChecksum();
    assertTrue(chunkStart < cut);
    byte[] expected = java.util.Arrays.copyOf(original, cut + 7);
    java.util.Arrays.fill(expected, cut, expected.length, (byte) 42);
    byte[] altered = expected.clone();
    altered[chunkStart] ^= 1;
    sendResumedPackets(targets[0], request, checksum, altered, chunkStart, false);
    for (var target : targets) {
      var dn = writerPeer(target.getDatanodeUuid());
      org.apache.hadoop.test.GenericTestUtils.waitFor(
          () -> resumedPacketWriterDrained(dn, block.getBlockId()), 20, 5000);
      assertArrayEquals(original, java.nio.file.Files.readAllBytes(dn.localBlockFile(block)));
    }
    sendResumedPackets(targets[0], request, checksum, expected, chunkStart, true);
    block.setNumBytes(expected.length);
    var receipts = new java.util.ArrayList<byte[]>();
    for (int i = 0; i < targets.length; i++) {
      var dn = writerPeer(targets[i].getDatanodeUuid());
      assertFinalizedRecoveredReplica(dn, block, expected);
      if (i == 1) { // The head in this fixture uses the legacy DATA directory.
        assertGenerationWriterRecords(
            dn.writerTransitionStore(intent.getMembers().get(i).getStorageId()), block);
      }
      receipts.add(fetchSuccessorReceipt(targets[i], block, token, networkGrants.get(i),
          intent.getMembers().get(i).getStorageId()));
    }
    var shortBlock = new ExtendedBlock(block);
    shortBlock.setNumBytes(block.getNumBytes() - 1);
    assertThrows(IOException.class, () -> fetchSuccessorReceipt(targets[0], shortBlock, token,
        networkGrants.get(0), first.getStorageId()));
    var invalid = new org.apache.hadoop.security.token.Token<
        org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier>(
        token.getIdentifier(), new byte[]{1}, token.getKind(), token.getService());
    assertThrows(IOException.class, () -> fetchSuccessorReceipt(targets[0], block, invalid,
        networkGrants.get(0), first.getStorageId()));
    return new SealedWriterEvidence(block, MessageDigest.getInstance("SHA-256").digest(expected),
        receipts);
  }

  private byte[] fetchSuccessorReceipt(org.apache.hadoop.hdfs.protocol.DatanodeInfo target,
      ExtendedBlock block, org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs
          .security.token.block.BlockTokenIdentifier> token, byte[] grant, String storage)
      throws IOException {
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncPrefixRequest
        .createFinalizedSuccessor(block, token, grant, target.getDatanodeUuid(), storage);
    return fs.getClient().checkpointDatacenterAsyncPrefix(target, request);
  }

  private org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
      networkResumeHeader(FSNamesystem active,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      ExtendedBlock block) throws IOException {
    var target = outcome.getTarget();
    var head = target.getDecision().getHead();
    var source = head.getSource();
    String path = active.getFSDirectory().getInode(source.getFileId()).getFullPathName();
    String holder = fs.getClient().getClientName();
    long before = active.getEditLog().getLastWrittenTxId();
    byte[] header;
    try (var promoted = cluster.getFileSystem(1)) {
      header = promoted.getClient().getNamenode().publishDatacenterAsyncWriter(path,
          source.getFileId(), holder, source.getAllocatedBlock(), head.getOperationId(),
          target.getTarget().getPipelineIntent().getAttemptId());
    }
    assertEquals(before, active.getEditLog().getLastWrittenTxId());
    try (var in = new java.io.DataInputStream(new java.io.ByteArrayInputStream(header))) {
      var result = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
          .readDelimitedFrom(in);
      assertEquals(-1, in.read());
      assertEquals(block, org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convert(
          result.getWrite().getHeader().getBaseHeader().getBlock()));
      return result;
    }
  }

  private boolean resumedPacketWriterDrained(DatacenterAsyncAuthorityTestPeer dn, long id) {
    try {
      dn.packetWriterReferences(id);
      return false;
    } catch (IOException absent) {
      return true;
    }
  }

  private void sendResumedPackets(org.apache.hadoop.hdfs.protocol.DatanodeInfo head,
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest request,
      org.apache.hadoop.util.DataChecksum checksum, byte[] expected, int chunkStart, boolean valid)
      throws IOException {
    try (var socket = new java.net.Socket()) {
      org.apache.hadoop.net.NetUtils.connect(socket,
          org.apache.hadoop.net.NetUtils.createSocketAddr(head.getXferAddr()), 5000);
      socket.setSoTimeout(10000);
      var out = new java.io.DataOutputStream(socket.getOutputStream());
      var in = new java.io.DataInputStream(socket.getInputStream());
      new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(out)
          .writeDatacenterAsyncBlock(request);
      assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto.parseFrom(
              org.apache.hadoop.hdfs.protocolPB.PBHelperClient.vintPrefixed(in)).getStatus());
      byte[] append = java.util.Arrays.copyOfRange(expected, chunkStart, expected.length);
      if (!valid) {
        writeNativeQualificationPacket(out, checksum, chunkStart, 0, append, false);
        assertEquals(-1, in.read(), "Altered recovered overlap must close without an ACK");
        return;
      }
      sendNativeQualificationPacket(out, in, checksum, chunkStart, 0, append, false);
      sendNativeQualificationPacket(out, in, checksum, expected.length, 1, new byte[0], true);
    }
  }

  private static void assertSuccessorSealEvidence(FSNamesystem active, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      SealedWriterEvidence finalized) throws IOException {
    var target = outcome.getTarget();
    var source = target.getDecision().getHead().getSource();
    long fileId = source.getFileId();
    var origin = source.getAllocatedBlock();
    var block = finalized.block();
    var receipts = finalized.receipts();
    assertArrayEquals(finalized.digest(),
        active.verifyDatacenterAsyncWriterFinalizedReceipts(path.toString(), fileId, holder,
            origin, block, receipts));
    assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterFinalizedReceipts(
        path.toString(), fileId, holder, origin, block, receipts.subList(0, 1)));
    var reordered = java.util.List.of(receipts.get(1), receipts.get(0));
    assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterFinalizedReceipts(
        path.toString(), fileId, holder, origin, block, reordered));
    var wrongLength = new ExtendedBlock(block);
    wrongLength.setNumBytes(block.getNumBytes() + 1);
    assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterFinalizedReceipts(
        path.toString(), fileId, holder, origin, wrongLength, receipts));
    var keys = active.getBlockManager().getBlockTokenSecretManager();
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(receipts.get(0),
        DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT));
  }

  private static void assertFinalizedRecoveredReplica(DatacenterAsyncAuthorityTestPeer dn,
      ExtendedBlock block, byte[] expected) throws IOException {
    long id = block.getBlockId();
    assertTrue(dn.nativeReplica(id).contains("FINALIZED"));
    assertTrue(dn.reportsFinalizedReplica(block));
    assertArrayEquals(expected, dn.readNativeBlock(block));
    assertTrue(dn.localBlockFile(block).toString().contains("/finalized/"));
  }

  private static void assertRecoveredSeal(DatacenterAsyncAuthorityTestPeer receiver,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome)
      throws Exception {
    var target = outcome.getTarget();
    long cut = target.getDecision().getCut();
    var intent = target.getTarget().getPipelineIntent();
    var block = intent.getCapacity();
    long id = block.getBlockId();
    String storage = intent.getMembers().get(0).getStorageId();
    var store = receiver.writerTransitionStore(storage);
    var data = receiver.localBlockFile(block);
    byte[] original = java.nio.file.Files.readAllBytes(data);
    assertThrows(IOException.class, () -> receiver.sealRecoveredReceiver(context, cut - 1));
    assertFalse(store.readWriterProgress(id).isFinalized());

    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterProgressAfterRename()) {
      var failed = assertThrows(IOException.class,
          () -> receiver.sealRecoveredReceiver(context, cut));
      assertTrue(failed.getMessage().contains("seal failure after rename"));
      receiver.sealRecoveredReceiver(context, cut);
    }
    var sealed = store.readWriterProgress(id);
    assertTrue(sealed.isFinalized());
    assertEquals(4, sealed.getRevision());
    assertEquals(cut, sealed.getDurablePrefix());
    assertEquals(cut, sealed.getVisiblePrefix());
    assertArrayEquals(target.getDecision().getContentDigest(), sealed.getDurableHash());
    assertArrayEquals(original, java.nio.file.Files.readAllBytes(data));
    assertFalse(receiver.reportsReplica(id));
    assertThrows(IOException.class, () -> receiver.checkpointWriterProgress(storage, id, cut,
        sealed.getVisibleHash(), true, java.util.UUID.randomUUID().toString()));

    var volume = receiver.preparedWriter(id).getVolume();
    var rbw = java.nio.file.Path.of(volume.getBaseURI()).resolve("current")
        .resolve(block.getBlockPoolId()).resolve("current").resolve("rbw");
    long accounted = store.writerTransitionReplicaBytes(rbw);
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterPlacementAfterMetadataMove()) {
      var failed = assertThrows(IOException.class, () -> receiver.placeRecoveredReceiver(context));
      assertTrue(failed.getMessage().contains("placement failure after metadata move"));
    }
    assertFalse(store.isWriterPlacementComplete(id));
    var journal = store.writerCutDataPath(id)
        .resolveSibling("blk_" + id + ".writer-final-placement");
    assertEquals(accounted + java.nio.file.Files.size(journal),
        store.writerTransitionReplicaBytes(rbw));
    assertTrue(java.nio.file.Files.exists(data));
    assertFalse(receiver.reportsReplica(id));
    assertThrows(IOException.class, () -> receiver.readNativeBlock(sealed.getBlock()));
  }

  private static void assertGenerationWriterRecords(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      ExtendedBlock version) throws IOException {
    long block = version.getBlockId();
    var staged = store.writerCutDataPath(block);
    var root = staged.getParent();
    var install = staged.resolveSibling("blk_" + block + ".writer-install")
        .resolve("gs_" + version.getGenerationStamp());
    var resume = install.resolve("blk_" + block + ".writer-resume-state");
    var progress = install.resolve("blk_" + block + ".writer-progress");
    assertTrue(java.nio.file.Files.isRegularFile(resume));
    var before = store.readWriterProgress(block).toBytes();
    var legacy = root.resolve(progress.getFileName());
    java.nio.file.Files.copy(progress, legacy);
    try {
      assertThrows(IOException.class, () -> store.readWriterProgress(block));
      java.nio.file.Files.delete(progress);
      assertArrayEquals(before, store.readWriterProgress(block).toBytes());
    } finally {
      if (java.nio.file.Files.exists(progress)) {
        java.nio.file.Files.delete(legacy);
      } else {
        java.nio.file.Files.move(legacy, progress);
      }
    }
  }

  private static void assertWriterProgress(DatacenterAsyncAuthorityTestPeer receiver,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome)
      throws Exception {
    var target = outcome.getTarget();
    var intent = target.getTarget().getPipelineIntent();
    var member = intent.getMembers().get(0);
    long id = intent.getCapacity().getBlockId();
    String storage = member.getStorageId();
    long cut = target.getDecision().getCut();
    byte[] digest = target.getDecision().getContentDigest();
    var store = receiver.writerTransitionStore(storage);
    var initial = store.readWriterProgress(id);
    assertEquals(2, initial.getRevision());
    assertEquals(cut, initial.getVisiblePrefix());
    assertEquals(cut, initial.getDurablePrefix());
    assertArrayEquals(digest, initial.getVisibleHash());
    assertEquals(intent.getCapacity().getGenerationStamp(),
        initial.getBlock().getGenerationStamp());
    String operation = java.util.UUID.randomUUID().toString();
    assertThrows(IOException.class, () -> receiver.checkpointWriterProgress(storage,
        id, cut - 1, digest, true, operation));
    assertThrows(IOException.class, () -> receiver.checkpointWriterProgress(storage,
        id, cut + 1, digest, true, operation));
    byte[] wrong = digest.clone();
    wrong[0] ^= 1;
    assertThrows(IOException.class, () -> receiver.checkpointWriterProgress(storage,
        id, cut, wrong, true, operation));
    receiver.checkpointWriterProgress(storage, id, cut, digest, true, operation);
    var saved = store.readWriterProgress(id);
    assertEquals(3, saved.getRevision());
    receiver.checkpointWriterProgress(storage, id, cut, digest, true, operation);
    assertArrayEquals(saved.toBytes(), store.readWriterProgress(id).toBytes());
    assertArrayEquals(outcome.toBytes(),
        store.readCurrentWriterResume(id).getMigration().toBytes());
    var data = receiver.localBlockFile(intent.getCapacity());
    var original = java.nio.file.Files.readAllBytes(data);
    java.nio.file.Files.write(data, new byte[]{1}, java.nio.file.StandardOpenOption.APPEND);
    try {
      assertThrows(IOException.class, () -> store.readCurrentWriterResume(id));
      assertArrayEquals(saved.toBytes(), store.readWriterProgress(id).toBytes());
    } finally {
      java.nio.file.Files.write(data, original);
    }
  }

  private void assertWriterResumeAfterRestart(FSNamesystem active,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      byte[] resume) throws Exception {
    var block = outcome.getTarget().getDecision().getHead().getSource().getAllocatedBlock();
    var first = outcome.getTarget().getTarget().getPipelineIntent().getMembers().get(0);
    String uuid = first.getDatanodeUuid();
    var oldResume = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request(command, resume);
    assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
    cluster.waitActive();
    awaitStatusAuthority(active);
    var restarted = writerPeer(uuid);
    var retained = restarted.writerTransitionStore(first.getStorageId());
    long id = block.getBlockId();
    assertTrue(retained.isWriterPlacementComplete(id));
    var sealed = retained.readWriterProgress(id);
    assertArrayEquals(outcome.getTarget().getDecision().getContentDigest(),
        sealed.getDurableHash());
    assertEquals(4, sealed.getRevision());
    assertTrue(sealed.isFinalized());
    var restored = sealed.getBlock();
    byte[] data = restarted.readNativeBlock(restored);
    assertArrayEquals(sealed.getDurableHash(), java.security.MessageDigest.getInstance("SHA-256")
        .digest(data));
    assertFinalizedRecoveredReplica(restarted, restored, data);
    assertThrows(IOException.class, () -> restarted.readNativeBlock(block));
    assertThrows(IOException.class, () -> restarted.successorReceipt(resume, restored));
    assertThrows(IOException.class, () -> restarted.persistWriterResume(oldResume));
  }

  private static void assertWriterResumeGrants(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager keys,
      java.util.List<byte[]> resume, java.util.List<byte[]> receipts) throws IOException {
    var successor = outcome.getTarget().getTarget();
    var intent = successor.getPipelineIntent();
    long cut = outcome.getTarget().getDecision().getCut();
    assertEquals(intent.getMembers().size(), resume.size());
    for (int i = 0; i < resume.size(); i++) {
      var member = intent.getMembers().get(i);
      var other = intent.getMembers().get((i + 1) % resume.size());
      var proof = keys.verifyDatacenterAsyncProof(resume.get(i),
          DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT);
      byte[] binding = keys.verifyDatacenterAsyncProof(receipts.get(i),
          DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT).getClaims().getContentDigest();
      proof.requireWriterResume(intent, cut, member.getDatanodeUuid(), member.getStorageId(),
          member.getBootId(), binding);
      assertEquals(successor.getContract().isHflushLocalSync(), proof.getClaims().getSync());
      assertEquals(intent.getCapacity().getNumBytes(), proof.getClaims().getBlock().getNumBytes());
      assertThrows(IOException.class, () -> proof.requireWriterResume(intent, cut,
          member.getDatanodeUuid(), member.getStorageId(), other.getBootId(), binding));
      assertThrows(IOException.class, () -> proof.requireWriterResume(intent, cut - 1,
          member.getDatanodeUuid(), member.getStorageId(), member.getBootId(), binding));
      assertThrows(IOException.class, () -> proof.requireWriterResume(intent, cut,
          other.getDatanodeUuid(), other.getStorageId(), other.getBootId(), binding));
      var badBinding = binding.clone();
      badBinding[0] ^= 1;
      assertThrows(IOException.class, () -> proof.requireWriterResume(intent, cut,
          member.getDatanodeUuid(), member.getStorageId(), member.getBootId(), badBinding));
      assertThrows(IOException.class, () -> proof.requirePacketWriter(intent,
          member.getDatanodeUuid(), member.getStorageId(), member.getBootId()));
    }
  }

  private byte[] assertWriterReadyReceipt(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request, byte[] receipt, byte[] intent) throws IOException {
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    byte[] binding = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
        .hash(intent);
    var proof = keys.verifyDatacenterAsyncProof(receipt,
        DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT);
    proof.requireWriterReady(request.getCommand(), binding);
    return proof.getClaims().getContentDigest();
  }

  private void assertPublicationCommandDomains(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          request) throws Exception {
    var command = request.getCommand();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var verified = keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
        .WRITER_PUBLICATION_GRANT);
    verified.requireWriterPublication(command);
    assertFalse(verified.getClaims().getSync());
    assertFalse(verified.getClaims().getPurpose().isWriteGrant());
    assertThrows(IOException.class, () -> verified.requireWriterAdoption(command.getTarget()));
    assertThrows(IOException.class, () -> verified.requireWriterAdoptionStatus(command.getTarget(),
        null));
    var roundtrip = org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request.fromBytes(request.toBytes());
    assertArrayEquals(request.toBytes(), roundtrip.toBytes());
    byte[] modified = command.getMigration();
    modified[modified.length - 1] ^= 1;
    var changed = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand(command.getTarget(), modified);
    assertThrows(IOException.class, () -> verified.requireWriterPublication(changed));
    byte[] trailing = java.util.Arrays.copyOf(request.toBytes(), request.toBytes().length + 1);
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request.fromBytes(trailing));
    var adoption = keys.generateDatacenterAsyncProof(
        DatacenterAsyncProof.writerAdoption(command.getTarget()), Time.now() + 30000);
    var wrongRole = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request(command, adoption);
    String uuid = command.getScope().getReceiver().getDatanodeUuid();
    assertThrows(IOException.class, () -> writerPeer(uuid).beginWriterPublication(wrongRole));
    var old = command.getScope();
    var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
        old.getIntent(), old.getHeadDigest(), old.getOperationId(), old.getEpoch(),
        old.getReceiver(), java.util.UUID.randomUUID().toString(), old.getObservation(),
        java.util.UUID.randomUUID().toString(), old.getWaitMillis());
    var target = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterAdoptionCommand(scope, command.getTarget().getTarget(),
            command.getTarget().getRevision(),
        command.getTarget().getMarker());
    var invalidBoot = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand(target, command.getMigration());
    var validMac = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writerPublication(
        invalidBoot), Time.now() + 30000);
    var bootRequest = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request(invalidBoot, validMac);
    assertThrows(IOException.class, () -> writerPeer(uuid).beginWriterPublication(bootRequest));
  }

  private void assertPublicationIntentIo(DatacenterAsyncAuthorityTestPeer selected,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          grant, java.nio.file.Path raw, java.nio.file.Path original, byte[] originalState)
      throws Exception {
    long block = grant.getCommand().getScope().getIntent().getCapacity().getBlockId();
    byte[] data = java.nio.file.Files.readAllBytes(raw);
    var dataTime = java.nio.file.Files.getLastModifiedTime(raw);
    byte[] pair = store.readWriterAdoptedState(block).toBytes();
    assertStagedWriterData(selected, store, grant, block, data);
    byte[] first = null;
    for (String phase : new String[]{"afterFileSync", "afterRename", "afterDirectorySync"}) {
      try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterPublicationAt(phase)) {
        assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      }
      byte[] result = selected.beginWriterPublication(grant);
      byte[] persisted = store.readWriterPublicationIntent(block).toBytes();
      assertWriterReadyReceipt(cluster.getNamesystem(0), grant, result, persisted);
      if (first != null) {
        assertArrayEquals(first, persisted);
      }
      first = persisted;
      assertArrayEquals(pair, store.readWriterAdoptedState(block).toBytes());
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
      assertArrayEquals(originalState, java.nio.file.Files.readAllBytes(original));
      assertEquals(dataTime, java.nio.file.Files.getLastModifiedTime(raw));
    }
    long stamp = store.readWriterPublicationIntent(block).getMigration().getTarget()
        .getTarget().getAllocatedBlock().getGenerationStamp();
    var staged = store.writerCutPiece(block, stamp, true);
    byte[] sums = java.nio.file.Files.readAllBytes(staged);
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterCutMetadataRename")) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    }
    selected.beginWriterPublication(grant);
    assertArrayEquals(sums, java.nio.file.Files.readAllBytes(staged));
    byte[] corruptSums = sums.clone();
    corruptSums[corruptSums.length - 1] ^= 1;
    java.nio.file.Files.write(staged, corruptSums);
    try {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertArrayEquals(corruptSums, java.nio.file.Files.readAllBytes(staged));
    } finally {
      java.nio.file.Files.write(staged, sums);
    }
    var record = original.resolveSibling("blk_" + block + ".writer-publications")
        .resolve("gs_" + stamp).resolve("blk_" + block + ".writer-publication");
    assertLegacyWriterPublication(store, block, record, original.getParent(), first);
    byte[] broken = first.clone();
    broken[broken.length - 1] ^= 1;
    java.nio.file.Files.write(record, broken);
    assertTrue(store.hasWriterTransition(block));
    assertThrows(IOException.class, () -> store.readWriterPublicationIntent(block));
    assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    assertThrows(IOException.class, () -> store.writerTransitionReplicaBytes(raw.getParent()));
    java.nio.file.Files.write(record, first);
    selected.beginWriterPublication(grant);
    // An orphan publication signal alone still denies ordinary inventory/STATE fallback.
    var marker = original.resolveSibling("blk_" + block + ".writer-transition");
    long sourceStamp = store.readWriterTransition(block).getSource().getBlock()
        .getGenerationStamp();
    var sourceDirectory = original.resolveSibling("blk_" + block + ".writer-source")
        .resolve("gs_" + sourceStamp);
    var adopted = sourceDirectory.resolve("blk_" + block + ".writer-adopted");
    var floor = sourceDirectory.resolve("blk_" + block + ".writer-adoption");
    var saved = new java.util.LinkedHashMap<java.nio.file.Path, byte[]>();
    for (var file : java.util.List.of(marker, adopted, floor, original)) {
      saved.put(file, java.nio.file.Files.readAllBytes(file));
      java.nio.file.Files.delete(file);
    }
    try {
      assertTrue(store.hasWriterTransition(block));
      assertThrows(IOException.class, () -> store.read(block));
      assertThrows(IOException.class, () -> store.writerTransitionReplicaBytes(raw.getParent()));
    } finally {
      for (var entry : saved.entrySet()) {
        java.nio.file.Files.write(entry.getKey(), entry.getValue());
        java.nio.file.Files.setPosixFilePermissions(entry.getKey(),
            java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
      }
    }
    assertTrue(store.writerTransitionReplicaBytes(raw.getParent()) > data.length);
    selected.beginWriterPublication(grant);
  }

  private static void assertLegacyWriterPublication(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      long block, java.nio.file.Path record, java.nio.file.Path root, byte[] expected)
      throws IOException {
    var legacy = root.resolve(record.getFileName());
    java.nio.file.Files.copy(record, legacy);
    try {
      assertThrows(IOException.class, () -> store.readWriterPublicationIntent(block));
      java.nio.file.Files.delete(record);
      assertArrayEquals(expected, store.readWriterPublicationIntent(block).toBytes());
    } finally {
      if (java.nio.file.Files.exists(record)) {
        java.nio.file.Files.delete(legacy);
      } else {
        java.nio.file.Files.move(legacy, record);
      }
    }
  }

  private void assertStagedWriterData(DatacenterAsyncAuthorityTestPeer selected,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          grant, long block, byte[] originalData) throws Exception {
    var dataPath = store.writerCutDataPath(block);
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterCutDataRename")) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    }
    int cut = Math.toIntExact(store.readWriterPublicationIntent(block).getMigration().getTarget()
        .getDecision().getCut());
    byte[] expected = java.util.Arrays.copyOf(originalData, cut);
    assertArrayEquals(expected, java.nio.file.Files.readAllBytes(dataPath));
    long stamp = store.readWriterPublicationIntent(block).getMigration().getTarget()
        .getTarget().getAllocatedBlock().getGenerationStamp();
    String recordName = "blk_" + block + ".writer-cut-state";
    var record = dataPath.resolveSibling("blk_" + block + ".writer-install")
        .resolve("gs_" + stamp).resolve(recordName);
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterCutRecordAt("beforeFileSync")) {
      var failure = assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertTrue(failure.getMessage().contains("cut record failure: beforeFileSync"));
    }
    assertTrue(java.nio.file.Files.isDirectory(record.getParent()));
    assertFalse(java.nio.file.Files.exists(record));
    assertEquals(dataPath, store.writerCutPiece(block, stamp, false));
    try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterCutRecordAt("afterRename")) {
      var failure = assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertTrue(failure.getMessage().contains("cut record failure: afterRename"));
    }
    byte[] committed = java.nio.file.Files.readAllBytes(record);
    var timestamp = java.nio.file.Files.getLastModifiedTime(dataPath);
    var installed = assertInterruptedWriterInstallation(selected, store, grant, block, stamp);
    record = dataPath.resolveSibling(recordName);
    assertEquals(timestamp, java.nio.file.Files.getLastModifiedTime(installed));
    assertArrayEquals(expected, java.nio.file.Files.readAllBytes(installed));
    assertArrayEquals(committed, java.nio.file.Files.readAllBytes(record));
    byte[] corruptRecord = committed.clone();
    corruptRecord[corruptRecord.length - 1] ^= 1;
    java.nio.file.Files.write(record, corruptRecord);
    try {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertArrayEquals(corruptRecord, java.nio.file.Files.readAllBytes(record));
    } finally {
      java.nio.file.Files.write(record, committed);
    }
    byte[] wrong = expected.clone();
    wrong[wrong.length - 1] ^= 1;
    java.nio.file.Files.write(installed, wrong);
    try {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertArrayEquals(wrong, java.nio.file.Files.readAllBytes(installed));
    } finally {
      java.nio.file.Files.write(installed, expected);
    }
  }

  private java.nio.file.Path assertInterruptedWriterInstallation(
      DatacenterAsyncAuthorityTestPeer selected,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          grant, long block, long stamp) throws Exception {
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterInstallCutData")) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    }
    var installed = store.writerCutPiece(block, stamp, false);
    assertEquals("blk_" + block, installed.getFileName().toString());
    assertFalse(java.nio.file.Files.exists(store.writerCutDataPath(block)));
    assertEquals(store.writerCutMetadataPath(block), store.writerCutPiece(block, stamp, true));
    // DATA is already installed while META is still staged. Neither path serves another GS.
    assertThrows(IOException.class, () -> store.writerCutPiece(block, stamp - 1, false));
    assertThrows(IOException.class, () -> store.writerCutPiece(block, stamp + 1, true));
    var generationDirectory = installed.getParent();
    assertEquals("gs_" + stamp, generationDirectory.getFileName().toString());
    assertMissingCutRecordBlocksInstalledPair(store, block, stamp, generationDirectory);
    installed = moveInterruptedWriterToLegacyLayout(installed);
    // A duplicate name across the two directories is ambiguous, even with identical bytes.
    var duplicate = store.writerCutDataPath(block);
    java.nio.file.Files.copy(installed, duplicate);
    try {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    } finally {
      java.nio.file.Files.delete(duplicate);
    }
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.failAt("afterInstallCutMetadata")) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    }
    assertInstalledWriterStateRetry(selected, store, grant, block);
    var metadata = store.writerCutPiece(block, stamp, true);
    assertEquals(installed.getParent(), metadata.getParent());
    assertEquals("blk_" + block + "_" + stamp + ".meta", metadata.getFileName().toString());
    assertFalse(java.nio.file.Files.exists(store.writerCutMetadataPath(block)));
    return installed;
  }

  private static void assertMissingCutRecordBlocksInstalledPair(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      long block, long stamp, java.nio.file.Path generationDirectory) throws IOException {
    var cut = generationDirectory.resolve("blk_" + block + ".writer-cut-state");
    var parked = generationDirectory.resolve(".cut-test");
    java.nio.file.Files.move(cut, parked);
    try {
      var refused = assertThrows(IOException.class, () -> store.writerCutPiece(block, stamp, true));
      assertTrue(refused.getMessage().contains("lacks its committed cut record"));
    } finally {
      java.nio.file.Files.move(parked, cut);
    }
  }

  private static java.nio.file.Path moveInterruptedWriterToLegacyLayout(
      java.nio.file.Path installed) throws IOException {
    // Model a previous release that interrupted installation after moving only DATA.
    var generationDirectory = installed.getParent();
    var legacy = generationDirectory.getParent().resolve(installed.getFileName());
    java.nio.file.Files.move(installed, legacy);
    var record = generationDirectory.resolve(installed.getFileName() + ".writer-cut-state");
    java.nio.file.Files.move(record, generationDirectory.getParent().getParent()
        .resolve(record.getFileName()));
    java.nio.file.Files.delete(generationDirectory);
    return legacy;
  }

  private void assertInstalledWriterStateRetry(DatacenterAsyncAuthorityTestPeer selected,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
          grant, long block) throws Exception {
    var path = store.writerCutDataPath(block).resolveSibling("blk_" + block
        + ".writer-installed-state");
    assertFalse(java.nio.file.Files.exists(path));
    try (var fault = DatacenterAsyncAuthorityTestPeer.failInstalledWriterStateAfterRename()) {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
    }
    byte[] state = java.nio.file.Files.readAllBytes(path);
    var timestamp = java.nio.file.Files.getLastModifiedTime(path);
    selected.beginWriterPublication(grant);
    assertEquals(timestamp, java.nio.file.Files.getLastModifiedTime(path));
    byte[] corrupt = state.clone();
    corrupt[corrupt.length - 1] ^= 1;
    java.nio.file.Files.write(path, corrupt);
    try {
      assertThrows(IOException.class, () -> selected.beginWriterPublication(grant));
      assertArrayEquals(corrupt, java.nio.file.Files.readAllBytes(path));
    } finally {
      java.nio.file.Files.write(path, state);
    }
  }

  @Test
  public void testWriterMigrationRefusesOldPendingAndCreditedDeliveriesWithoutLosingDebt()
      throws Exception {
    writerFreezeForTest = true;
    frozenBlocksForTest = 2;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var state = ns.getDatacenterAsyncNamespace();
      String uuid = cluster.getDataNodes().get(2).getDatanodeUuid();
      String storage = ns.getBlockManager().getDatanodeManager().getDatanode(uuid)
          .getStorageInfos()[0].getStorageID();
      for (boolean credited : new boolean[]{false, true}) {
        var path = new Path("/writer-migration-old-delivery-" + credited);
        String holder = fs.getClient().getClientName();
        var out = fs.create(path, false, 4096, (short) 3, 4096);
        try {
          out.write(new byte[513]);
          out.hsync();
          var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
          long file = inode.getId();
          var block = ns.getExtendedBlock(inode.getLastBlock());
          var delivery = state.prepareGrowingDelivery(file, block, uuid, storage);
          if (credited) {
            state.dispatchPrefixDelivery(delivery, cluster.getConfiguration(0));
          }
          int pending = state.preparedDeliveries().size();
          int credits = state.prefixDeliveryStates().size();
          byte[] prefix = state.prefixState(file, block).toBytes();
          var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
              java.util.UUID.randomUUID().toString(), 513, 513);
          var inspected = collectWriterEvidence(ns, path, holder, head);
          var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
              block, java.util.UUID.randomUUID().toString(), inspected.requests,
              inspected.responses);
          var prepared = collectWriterPrepared(ns, path, holder, decision);
          var target = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
              prepared.requests, prepared.receipts);
          adoptEveryTarget(ns, path, holder, target);
          var evidence = collectEveryAdoptedEvidence(ns, path, holder, target);
          var outcome = ns.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(), file, holder,
              block, 0, evidence);
          long tx = ns.getEditLog().getLastWrittenTxId();
          assertThrows(IOException.class, () -> ns.activateDatacenterAsyncWriter(path.toString(),
              file, holder, block, outcome, evidence));
          assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
          assertEquals(block.getGenerationStamp(), inode.getLastBlock().getGenerationStamp());
          assertEquals(pending, state.preparedDeliveries().size());
          assertEquals(credits, state.prefixDeliveryStates().size());
          assertArrayEquals(prefix, state.prefixState(file, block).toBytes());
          assertTrue(state.writerActivation(file, block) == null);
        } finally {
          try {
            out.close();
          } catch (IOException expected) {
            // This explicit profile refuses migration while preserving old obligations.
          }
        }
      }
    }
  }

  @Test
  public void testWriterNamespaceMigrationSyncDebtHaReplayAndImageKeepsOldLineageFenced()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-namespace-migration");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock source;
      ExtendedBlock successor;
      byte[] migrated;
      byte[] latest;
      try {
        byte[] payload = new byte[513];
        java.util.Arrays.fill(payload, (byte) 42);
        out.write(payload);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        source = new ExtendedBlock(ns.getExtendedBlock(inode.getLastBlock()));
        long space = fs.getContentSummary(path).getSpaceConsumed();
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, source,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            source, java.util.UUID.randomUUID().toString(), inspected.requests,
            inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var target = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, source, 0,
            prepared.requests, prepared.receipts);
        adoptEveryTarget(ns, path, holder, target);
        var evidence = collectEveryAdoptedEvidence(ns, path, holder, target);
        var outcome = ns.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(), file, holder,
            source, 0, evidence);
        var allocation = target.getTarget();
        successor = allocation.getAllocatedBlock();
        long stamp = ns.getBlockManager().getBlockIdManager().getGenerationStamp();
        var limits = new org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog
            .Limits(65536, 32, allocation.getContract().getRemoteDatacenters().stream()
                .collect(java.util.stream.Collectors.toMap(dc -> dc, dc -> 65536L)));
        long debt = ns.getDatacenterAsyncNamespace().recoverBacklog(limits,
            (v, u, d) -> null).getPendingBytes();
        var prefix = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixRecord
            .fromAdoptionOutcome(outcome);
        assertTrue(prefix.isAdoptionPrefix());
        assertEquals(0, prefix.toProto().getObservationsCount());
        assertFalse(prefix.toProto().getSyncRequired());
        assertEquals(513, prefix.toProto().getDurableLength());
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncPrefixRecord.fromProto(prefix.toProto().toBuilder()
                .setFormatVersion(1).build()));
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncPrefixRecord.fromProto(prefix.toProto().toBuilder()
                .clearAdoptionOutcome().build()));
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncPrefixRecord.fromProto(prefix.toProto().toBuilder()
                .setDurableLength(512).build()));
        assertThrows(IOException.class, () -> ns.activateDatacenterAsyncWriter(path.toString(),
            file, "wrong-holder", source, outcome, evidence));
        assertThrows(IOException.class, () -> ns.activateDatacenterAsyncWriter(path.toString(),
            file, holder, source, outcome, evidence.subList(0, 1)));
        var repeated = new java.util.ArrayList<>(evidence);
        repeated.set(1, evidence.get(0));
        assertThrows(IOException.class, () -> ns.activateDatacenterAsyncWriter(path.toString(),
            file, holder, source, outcome, repeated));
        activateWriterThroughGate(ns, path, holder, source, outcome, evidence);
        migrated = outcome.toBytes();
        assertEquals(successor.getGenerationStamp(), inode.getLastBlock().getGenerationStamp());
        assertEquals(513, inode.getLastBlock().getNumBytes());
        assertEquals(stamp, ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        assertEquals(space, fs.getContentSummary(path).getSpaceConsumed());
        assertEquals(debt, ns.getDatacenterAsyncNamespace().recoverBacklog(limits,
            (v, u, d) -> null)
            .getPendingBytes());
        assertEquals(1, ns.getDatacenterAsyncNamespace().allocations().size());
        assertArrayEquals(allocation.toBytes(), ns.getDatacenterAsyncNamespace().allocations()
            .get(0).toBytes());
        assertTrue(ns.getDatacenterAsyncNamespace().prefixState(file, source) == null);
        assertArrayEquals(prefix.toBytes(), ns.getDatacenterAsyncNamespace()
            .prefixState(file, successor).toBytes());
        assertTrue(ns.getDatacenterAsyncNamespace().nextPrefixDelivery() == null);
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterRecovery(
            path.toString(), file, holder, successor, java.util.UUID.randomUUID().toString(),
            513, 513)); // No second recovery head while native publication is still pending.

        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(allocation, false, Time.now() + 30000));
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(head.getSource(), false, Time.now() + 30000));
        long tx = ns.getEditLog().getLastWrittenTxId();
        ns.activateDatacenterAsyncWriter(path.toString(), file, holder, source, outcome, evidence);
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertArrayEquals(migrated, active.getDatacenterAsyncNamespace()
            .writerActivation(file, source).toBytes());
        assertMigratedWriterRpcRetry(active, path, holder, outcome);
        latest = rebindMigratedWriter(active, path, holder, source, successor, target);
        assertEquals(successor.getGenerationStamp(), active.getFSDirectory()
            .getINode(path.toString()).asFile().getLastBlock().getGenerationStamp());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Namespace migration alone does not publish adopted DNs or reopen the writer.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      assertArrayEquals(migrated, active.getDatacenterAsyncNamespace().writerActivation(file,
          source).toBytes());
      assertArrayEquals(latest, active.getDatacenterAsyncNamespace().writerOutcome(file,
          source).toBytes());
      assertReboundWriterPrefix(active, file, successor, latest);
      fs = cluster.getFileSystem(1);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      active = cluster.getNamesystem(1);
      assertWriterMigrationImageAndCaches(active, file, source, successor, migrated, latest);
    }
  }

  private byte[] rebindMigratedWriter(FSNamesystem active, Path path, String holder,
      ExtendedBlock source, ExtendedBlock successor,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    long file = target.getDecision().getHead().getSource().getFileId();
    var observed = collectEveryAdoptedEvidence(active, path, holder, target);
    var rebased = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
        source, 1, observed); // Owner alias ONLY for recovery controls after native GS change.
    adoptEveryTarget(active, path, holder, rebased);
    var fresh = collectEveryAdoptedEvidence(active, path, holder, rebased);
    var updated = active.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(), file,
        holder, source, 1, fresh);
    byte[] latest = updated.toBytes();
    var receiver = rebased.getTarget().getPipelineIntent().getMembers().get(0);
    var publication = active.prepareDatacenterAsyncWriterPublication(path.toString(), file,
        holder, source, receiver.getDatanodeUuid(), fresh);
    assertArrayEquals(latest, publication.getCommand().getMigration());
    assertReboundWriterPrefix(active, file, successor, latest);
    assertEquals(2, updated.getTarget().getRevision());
    assertThrows(IOException.class, () -> active.activateDatacenterAsyncWriter(path.toString(),
        file, holder, source, updated, java.util.List.of())); // Immutable initial migration.
    return latest;
  }

  private void assertReboundWriterPrefix(FSNamesystem ns, long file, ExtendedBlock block,
      byte[] outcome) throws IOException {
    var prefix = ns.getDatacenterAsyncNamespace().prefixState(file, block);
    assertArrayEquals(outcome, prefix.toProto().getAdoptionOutcome().toByteArray());
    assertEquals(1, ns.getDatacenterAsyncNamespace().allocations().size());
    assertArrayEquals(prefix.getReservation().toBytes(),
        ns.getDatacenterAsyncNamespace().allocations().get(0).toBytes());
  }

  private void assertWriterMigrationImageAndCaches(FSNamesystem active, long file,
      ExtendedBlock source, ExtendedBlock successor, byte[] migrated, byte[] latest)
      throws Exception {
    assertArrayEquals(migrated, active.getDatacenterAsyncNamespace().writerActivation(file,
        source).toBytes());
    assertArrayEquals(latest, active.getDatacenterAsyncNamespace().writerOutcome(file,
        source).toBytes());
    assertReboundWriterPrefix(active, file, successor, latest);
    assertEquals(successor.getGenerationStamp(), active.getFSDirectory()
        .getInode(file).asFile().getLastBlock().getGenerationStamp());
    var bytes = new java.io.ByteArrayOutputStream();
    active.getDatacenterAsyncNamespace().saveImage(bytes,
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    assertEquals(15, java.nio.ByteBuffer.wrap(bytes.toByteArray()).getInt(4));
    var op = DatacenterAsyncEditLogOp.writerActivation(
        active.getDatacenterAsyncNamespace().writerActivation(file, source));
    bytes.reset();
    op.writeFields(new java.io.DataOutputStream(bytes));
    assertEquals(24, bytes.toByteArray()[0]);
    op.resetSubFields();
    assertTrue(op.writerActivation() == null);
    var graph = active.getDatacenterAsyncNamespace();
    assertThrows(IOException.class, () -> graph.requireNoWriterRecovery(file, source));
    assertThrows(IOException.class, () -> graph.requireNoWriterRecovery(file, successor));
    var loaded = new DatacenterAsyncNamespace(active);
    byte[] image;
    bytes.reset();
    graph.saveImage(bytes, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    image = bytes.toByteArray();
    loaded.loadImage(new java.io.ByteArrayInputStream(image),
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    loaded.clearForImageLoad();
    assertTrue(loaded.writerActivation(file, source) == null);
    assertTrue(loaded.writerOutcome(file, source) == null);
    assertTrue(loaded.writerTarget(file, source) == null);
    assertTrue(loaded.writerSuccessor(file, source) == null);
    loaded.loadImage(new java.io.ByteArrayInputStream(image),
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    assertArrayEquals(migrated, loaded.writerActivation(file, source).toBytes());
    byte[] downgrade = image.clone();
    java.nio.ByteBuffer.wrap(downgrade).putInt(4, 14);
    assertThrows(IOException.class, () -> new DatacenterAsyncNamespace(active).loadImage(
        new java.io.ByteArrayInputStream(downgrade),
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION));
  }


  private void activateWriterThroughGate(FSNamesystem ns, Path path, String holder,
      ExtendedBlock source,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome,
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence> evidence) throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Writer activation journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      long file = outcome.getTarget().getTarget().getFileId();
      var future = executor.submit(() -> ns.activateDatacenterAsyncWriter(path.toString(), file,
          holder, source, outcome, evidence));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
          .writerActivation(file, source));
      assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace().allocations());
      release.countDown();
      assertArrayEquals(outcome.toBytes(), future.get(5, java.util.concurrent.TimeUnit.SECONDS)
          .toBytes());
      assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAllMemberAdoptionOutcomeSyncHaRefreshReplayAndImageKeepsGsDebt()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-adoption-outcome");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock block;
      byte[] frozen;
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
          finalEvidence;
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var target = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        long stamp = ns.getBlockManager().getBlockIdManager().getGenerationStamp();
        String firstUuid = target.getTarget().getPipelineIntent().getMembers().get(0)
            .getDatanodeUuid();
        var firstGrant = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, target, firstUuid);
        writerPeer(firstUuid).beginWriterAdoption(firstGrant);
        writerPeer(firstUuid).commitWriterAdoption(firstGrant);
        var partial = collectMixedTargetEvidence(ns, path, holder, decision, firstUuid);
        assertThrows(IOException.class, () -> ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 0,
            partial)); // PREPARED is not adopted readiness.
        adoptEveryTarget(ns, path, holder, target);
        var all = collectEveryAdoptedEvidence(ns, path, holder, target);
        assertThrows(IOException.class, () -> ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 0, all.subList(0, 1)));
        var duplicate = new java.util.ArrayList<>(all);
        duplicate.set(1, duplicate.get(0));
        assertThrows(IOException.class, () -> ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 0, duplicate));
        assertThrows(IOException.class, () -> ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, "wrong-holder", block, 0, all));
        var outcome = commitOutcomeThroughGate(ns, path, holder, block, all);
        assertEquals(0, outcome.getPreviousRevision());
        assertArrayEquals(target.toBytes(), outcome.getTarget().toBytes());
        long tx = ns.getEditLog().getLastWrittenTxId();
        assertArrayEquals(outcome.toBytes(), ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 0, all).toBytes());
        var fresh = collectEveryAdoptedEvidence(ns, path, holder, target);
        assertArrayEquals(outcome.toBytes(), ns.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 1, fresh).toBytes());
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        assertEquals(stamp, ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        assertEquals(1, ns.getDatacenterAsyncNamespace().allocations().size());
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(target.getTarget(), false, Time.now() + 30000));
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertArrayEquals(outcome.toBytes(), active.getDatacenterAsyncNamespace()
            .writerOutcome(file, block).toBytes());
        assertArrayEquals(outcome.toBytes(), active.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 0, all).toBytes()); // Historical exact retry.
        var observed = collectEveryAdoptedEvidence(active, path, holder, target);
        assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 1, observed)); // Historical target epoch.
        var rebased = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
            block, 1, observed);
        var historicalStates = collectEveryAdoptedEvidence(active, path, holder, rebased);
        assertThrows(IOException.class, () -> active.commitDatacenterAsyncWriterAdoptionOutcome(
            path.toString(), file, holder, block, 1, historicalStates)); // Genuine36,oldlocalplans.
        adoptEveryTarget(active, path, holder, rebased);
        finalEvidence = collectEveryAdoptedEvidence(active, path, holder, rebased);
        var updated = active.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(), file,
            holder, block, 1, finalEvidence);
        assertEquals(1, updated.getPreviousRevision());
        assertEquals(2, updated.getTarget().getRevision());
        assertTrue(updated.getEpoch() > outcome.getEpoch());
        outcome.requireSuccessor(updated);
        frozen = updated.toBytes();
        assertOutcomeCodecAndEdit(updated);
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // All-member observation is not namespace migration or permission to write packets.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerOutcome(file, block)
          .toBytes());
      fs = cluster.getFileSystem(1);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      active = cluster.getNamesystem(1);
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerOutcome(file, block)
          .toBytes());
      long tx = active.getEditLog().getLastWrittenTxId();
      assertArrayEquals(frozen, active.commitDatacenterAsyncWriterAdoptionOutcome(path.toString(),
          file, holder, block, 1,
          finalEvidence).toBytes()); // Image14 latest outcome with prev1 only.
      assertEquals(tx, active.getEditLog().getLastWrittenTxId());
      var bytes = new java.io.ByteArrayOutputStream();
      active.getDatacenterAsyncNamespace().saveImage(bytes,
          NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
      assertEquals(14, java.nio.ByteBuffer.wrap(bytes.toByteArray()).getInt(4));
    }
  }

  private void assertMigratedWriterRpcRetry(FSNamesystem active, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome)
      throws IOException {
    var target = outcome.getTarget();
    var head = target.getDecision().getHead();
    var source = head.getSource();
    var block = source.getAllocatedBlock();
    long file = source.getFileId();
    long before = active.getEditLog().getLastWrittenTxId();
    try (var promoted = cluster.getFileSystem(1)) {
      promoted.getClient().getNamenode().migrateDatacenterAsyncWriter(path.toString(), file,
          holder, block, head.getOperationId(), target.getTarget().getPipelineIntent()
              .getAttemptId());
    }
    assertEquals(before, active.getEditLog().getLastWrittenTxId());
  }

  private void migratePublicationTargetViaRpc(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome outcome)
      throws Exception {
    var target = outcome.getTarget();
    var head = target.getDecision().getHead();
    var source = head.getSource();
    long file = source.getFileId();
    var block = source.getAllocatedBlock();
    var intent = target.getTarget().getPipelineIntent();
    String operation = head.getOperationId();
    String attempt = intent.getAttemptId();
    var rpc = fs.getClient().getNamenode();
    var state = ns.getDatacenterAsyncNamespace();
    assertThrows(IOException.class, () -> rpc.migrateDatacenterAsyncWriter(path.toString(),
        file, holder, block, java.util.UUID.randomUUID().toString(), attempt));
    var tail = intent.getMembers().get(1);
    var second = cluster.getDataNodes().get(writerNodeIndex(tail.getDatanodeUuid()));
    String enabled = "dfs.datanode.datacenter.async.writer.transition.enabled";
    long before = ns.getEditLog().getLastWrittenTxId();
    second.getConf().setBoolean(enabled, false);
    try {
      assertThrows(IOException.class, () -> rpc.migrateDatacenterAsyncWriter(path.toString(),
          file, holder, block, operation, attempt));
    } finally {
      second.getConf().setBoolean(enabled, true);
    }
    assertTrue(state.writerActivation(file, block) == null);
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    rpc.migrateDatacenterAsyncWriter(path.toString(), file, holder, block, operation, attempt);
    assertArrayEquals(outcome.toBytes(), state.writerActivation(file, block).toBytes());
    long committed = ns.getEditLog().getLastWrittenTxId();
    assertEquals(before + 1, committed);
    assertTrue(ns.getEditLog().getSyncTxId() >= committed);
    rpc.migrateDatacenterAsyncWriter(path.toString(), file, holder, block, operation, attempt);
    assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
  }

  private void adoptPublicationTargetViaRpc(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var head = target.getDecision().getHead();
    var source = head.getSource();
    var block = source.getAllocatedBlock();
    long file = source.getFileId();
    String operation = head.getOperationId();
    var intent = target.getTarget().getPipelineIntent();
    String attempt = intent.getAttemptId();
    var rpc = fs.getClient().getNamenode();
    var state = ns.getDatacenterAsyncNamespace();
    assertThrows(IOException.class, () -> rpc.adoptDatacenterAsyncWriterTarget(
        path.toString(), file, holder + "-other", block, operation, attempt));
    var first = intent.getMembers().get(0);
    var second = intent.getMembers().get(1);
    var store = writerPeer(first.getDatanodeUuid()).writerTransitionStore(first.getStorageId());
    var tail = cluster.getDataNodes().get(writerNodeIndex(second.getDatanodeUuid()));
    String enabled = "dfs.datanode.datacenter.async.writer.transition.enabled";
    long before = ns.getEditLog().getLastWrittenTxId();
    tail.getConf().setBoolean(enabled, false);
    try {
      assertThrows(IOException.class, () -> rpc.adoptDatacenterAsyncWriterTarget(
          path.toString(), file, holder, block, operation, attempt));
    } finally {
      tail.getConf().setBoolean(enabled, true);
    }
    byte[] firstAdopted = store.readWriterAdoptedState(block.getBlockId()).toBytes();
    assertTrue(state.writerOutcome(file, block) == null);
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    rpc.adoptDatacenterAsyncWriterTarget(path.toString(), file, holder, block, operation,
        attempt);
    assertArrayEquals(firstAdopted, store.readWriterAdoptedState(block.getBlockId()).toBytes());
    assertEquals(target.getRevision(), state.writerOutcome(file, block).getTarget().getRevision());
    long committed = ns.getEditLog().getLastWrittenTxId();
    assertEquals(before + 1, committed);
    assertTrue(ns.getEditLog().getSyncTxId() >= committed);
    rpc.adoptDatacenterAsyncWriterTarget(path.toString(), file, holder, block, operation,
        attempt);
    assertEquals(committed, ns.getEditLog().getLastWrittenTxId());
  }

  private void adoptEveryTarget(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var source = target.getDecision().getHead().getSource();
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      var selected = writerPeer(member.getDatanodeUuid());
      var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), source.getFileId(),
          holder, source.getAllocatedBlock(), target, member.getDatanodeUuid());
      var store = selected.writerTransitionStore(member.getStorageId());
      boolean adopted = store.hasWriterAdoptedState(source.getAllocatedBlock().getBlockId());
      if (resumedWriterOverWire) {
        try (var rpc = writerControlRpc(ns, member.getDatanodeUuid())) {
          if (!adopted) {
            rpc.beginDatacenterAsyncWriterAdoption(request.toBytes());
          }
          rpc.commitDatacenterAsyncWriterAdoption(request.toBytes());
        }
      } else {
        if (!adopted) {
          selected.beginWriterAdoption(request);
        }
        selected.commitWriterAdoption(request);
      }
    }
  }

  private java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
      collectEveryAdoptedEvidence(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var source = target.getDecision().getHead().getSource();
    var result = new java.util.ArrayList<org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncWriterTargetEvidence>();
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      var request = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(),
          source.getFileId(), holder, source.getAllocatedBlock(), member.getDatanodeUuid());
      byte[] status;
      if (resumedWriterOverWire) {
        try (var rpc = writerControlRpc(ns, member.getDatanodeUuid())) {
          status = rpc.getDatacenterAsyncWriterAdoptedStatus(request.toBytes());
        }
      } else {
        status = writerPeer(member.getDatanodeUuid()).inspectWriterAdoption(request);
      }
      result.add(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTargetEvidence
          .adopted(request, status));
    }
    return result;
  }

  private org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB writerControlRpc(
      FSNamesystem ns, String uuid) throws IOException {
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
    return new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        node, cluster.getConfiguration(0), 10000, false);
  }

  private void assertOutcomeCodecAndEdit(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome value)
      throws Exception {
    assertArrayEquals(value.toBytes(), org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncWriterAdoptionOutcome.fromBytes(value.toBytes()).toBytes());
    byte[] trailing = java.util.Arrays.copyOf(value.toBytes(), value.toBytes().length + 1);
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncWriterAdoptionOutcome.fromBytes(trailing));
    var edit = DatacenterAsyncEditLogOp.writerOutcome(value);
    var bytes = new java.io.ByteArrayOutputStream();
    edit.writeFields(new java.io.DataOutputStream(bytes));
    assertEquals(23, bytes.toByteArray()[0]);
    edit.resetSubFields();
    assertTrue(edit.writerOutcome() == null);
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome
      commitOutcomeThroughGate(FSNamesystem ns, Path path, String holder, ExtendedBlock block,
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
          input) throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Adoption outcome journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      long file = input.get(0).getScope().getIntent().getFileId();
      var future = executor.submit(() -> ns.commitDatacenterAsyncWriterAdoptionOutcome(
          path.toString(), file, holder, block, 0, input));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class,
          () -> ns.getDatacenterAsyncNamespace().writerOutcome(file, block));
      release.countDown();
      var result = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
      return result;
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAdoptedForwardRevisionIsAtomicAndRetainsOriginalFloorThroughHaAndReboot()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    replicaUsageForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/adopted-forward-revision");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] payload = new byte[513];
        java.util.Arrays.fill(payload, (byte) 17);
        out.write(payload);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = writerPeer(uuid);
        var raw = selected.localBlockFile(block);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var initial = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        var originalGrant = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, initial, uuid);
        selected.beginWriterAdoption(originalGrant);
        selected.commitWriterAdoption(originalGrant);
        String storage = initial.getTarget().getPipelineIntent().getMembers().get(0).getStorageId();
        var store = selected.writerTransitionStore(storage);
        var original = store.readWriterAdoptedState(block.getBlockId());
        byte[] floor = store.readWriterAdoptionFloor(block.getBlockId()).toBytes();
        String peerUuid = initial.getTarget().getPipelineIntent().getMembers().get(1)
            .getDatanodeUuid();
        assertTrue(cluster.restartDataNode(writerNodeIndex(peerUuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var mixed = collectMixedTargetEvidence(ns, path, holder, decision, uuid);
        var second = ns.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder, block,
            1, mixed);
        var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder, block,
            second, uuid);
        assertEquals(originalGrant.getCommand().getScope().getBoot(), request.getCommand()
            .getScope().getBoot());
        assertEquals(originalGrant.getCommand().getScope().getEpoch(), request.getCommand()
            .getScope().getEpoch());
        assertEquals(originalGrant.getCommand().getScope().getObservation(), request.getCommand()
            .getScope().getObservation());
        for (String phase : new String[]{"afterFileSync", "afterRename", "afterDirectorySync"}) {
          try (var fault = DatacenterAsyncAuthorityTestPeer.failWriterAdoptedAt(phase)) {
            assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
          }
          assertEquals(phase.equals("afterFileSync") ? 1 : 2,
              store.readWriterAdoptionPlan(block.getBlockId()).getTarget().getRevision());
          assertArrayEquals(floor, store.readWriterAdoptionFloor(block.getBlockId()).toBytes());
          assertArrayEquals(payload, java.nio.file.Files.readAllBytes(raw));
        }
        selected.commitWriterAdoption(request);
        ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            originalGrant.getGrant(), DatacenterAsyncProof.Purpose.WRITER_ADOPTION_GRANT)
            .requireWriterAdoption(originalGrant.getCommand()); // Still locally-live old scope.
        assertThrows(IOException.class, () -> selected.commitWriterAdoption(originalGrant));
        var current = assertForwardAdoptedState(ns, path, holder, second, original, floor);
        assertArrayEquals(current.toBytes(), store.readWriterAdoptedState(block.getBlockId())
            .toBytes());
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        var afterHa = collectMixedTargetEvidence(active, path, holder, decision, uuid);
        var third = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
            block, 2, afterHa);
        var thirdGrant = active.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, third, uuid);
        selected.commitWriterAdoption(thirdGrant);
        assertForwardAdoptedState(active, path, holder, third, original, floor);
        assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        var restarted = writerPeer(uuid);
        var restored = restarted.writerTransitionStore(storage);
        assertEquals(3, restored.readWriterAdoptionPlan(block.getBlockId()).getTarget()
            .getRevision());
        assertArrayEquals(floor, restored.readWriterAdoptionFloor(block.getBlockId()).toBytes());
        assertThrows(IOException.class, () -> restarted.commitWriterAdoption(thirdGrant));
        var afterBoot = collectMixedTargetEvidence(active, path, holder, decision, uuid);
        var fourth = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
            block, 3, afterBoot);
        var fourthGrant = active.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, fourth, uuid);
        restarted.commitWriterAdoption(fourthGrant);
        assertForwardAdoptedState(active, path, holder, fourth, original, floor);
        assertForwardCorruptionRefusesFallback(restarted, restored, fourthGrant, block);
        assertArrayEquals(payload, java.nio.file.Files.readAllBytes(raw));
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
        assertThrows(IOException.class, () -> restarted.localBlockFile(block));
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(fourth.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Atomic local forward revision is not a namespace adoption outcome or WRITE.
        }
      }
    }
  }

  private org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
      assertForwardAdoptedState(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState original,
      byte[] floor) throws Exception {
    var source = target.getDecision().getHead().getSource();
    var member = target.getTarget().getPipelineIntent().getMembers().get(0);
    var selected = writerPeer(member.getDatanodeUuid());
    var store = selected.writerTransitionStore(member.getStorageId());
    var current = store.readWriterAdoptedState(source.getAllocatedBlock().getBlockId());
    assertArrayEquals(target.toBytes(), current.getPlan().getTarget().toBytes());
    assertArrayEquals(target.toBytes(), store.readWriterAdoptionPlan(source.getAllocatedBlock()
        .getBlockId()).getTarget().toBytes());
    assertArrayEquals(floor, store.readWriterAdoptionFloor(source.getAllocatedBlock().getBlockId())
        .toBytes());
    assertArrayEquals(original.getDataHash(), current.getDataHash());
    assertArrayEquals(original.getMetadataHash(), current.getMetadataHash());
    assertEquals(original.getBlock(), current.getBlock());
    assertEquals(original.getDataLength(), current.getDataLength());
    assertEquals(original.getMetadataLength(), current.getMetadataLength());
    assertThrows(IOException.class, () -> current.requireSuccessor(original));
    var status = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(), source.getFileId(),
        holder, source.getAllocatedBlock(), member.getDatanodeUuid());
    byte[] observed = selected.inspectWriterAdoption(status);
    assertArrayEquals(current.toBytes(), ns.verifyDatacenterAsyncWriterAdoptedStatus(
        path.toString(), source.getFileId(), holder, source.getAllocatedBlock(), status, observed)
        .toBytes());
    assertEquals(current.getDataLength() + current.getMetadataLength() * 2,
        refreshRetiredUsage(cluster.getDataNodes().get(writerNodeIndex(member.getDatanodeUuid()))));
    return current;
  }

  private void assertForwardCorruptionRefusesFallback(DatacenterAsyncAuthorityTestPeer selected,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
          request,
      ExtendedBlock block) throws Exception {
    // Test-only disk corruption, not an operational repair API.
    var field = store.getClass().getDeclaredField("directory");
    field.setAccessible(true);
    var directory = (java.nio.file.Path) field.get(store);
    var sourceDirectory = directory.resolve(block.getBlockName() + ".writer-source")
        .resolve("gs_" + block.getGenerationStamp());
    var stateFile = sourceDirectory.resolve(block.getBlockName() + ".writer-adopted");
    var floorFile = sourceDirectory.resolve(block.getBlockName() + ".writer-adoption");
    byte[] state = java.nio.file.Files.readAllBytes(stateFile);
    byte[] floor = java.nio.file.Files.readAllBytes(floorFile);
    var legacy = directory.resolve(stateFile.getFileName());
    java.nio.file.Files.copy(stateFile, legacy);
    try {
      assertThrows(IOException.class, () -> store.readWriterAdoptedState(block.getBlockId()));
      java.nio.file.Files.delete(stateFile);
      assertArrayEquals(state, store.readWriterAdoptedState(block.getBlockId()).toBytes());
    } finally {
      if (java.nio.file.Files.exists(stateFile)) {
        java.nio.file.Files.delete(legacy);
      } else {
        java.nio.file.Files.move(legacy, stateFile);
      }
    }
    byte[] corrupt = state.clone();
    corrupt[corrupt.length - 1] ^= 1;
    java.nio.file.Files.write(stateFile, corrupt);
    assertThrows(IOException.class, () -> store.readWriterAdoptionPlan(block.getBlockId()));
    assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
    java.nio.file.Files.write(stateFile, state);
    var backup = floorFile.resolveSibling("test-only-intent-backup");
    java.nio.file.Files.move(floorFile, backup);
    assertThrows(IOException.class, () -> store.readWriterAdoptionPlan(block.getBlockId()));
    assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
    java.nio.file.Files.move(backup, floorFile);
    assertArrayEquals(floor, java.nio.file.Files.readAllBytes(floorFile));
    selected.commitWriterAdoption(request);
    assertArrayEquals(state, store.readWriterAdoptedState(block.getBlockId()).toBytes());
  }

  @Test
  public void testMixedWriterTargetRebaseSyncBootHaAndImageWithoutAdoptedMutation()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/mixed-writer-target");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock block;
      byte[] frozen;
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
          last;
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var first = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        String uuid = first.getTarget().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = writerPeer(uuid);
        var mutate = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder, block,
            first, uuid);
        selected.beginWriterAdoption(mutate);
        selected.commitWriterAdoption(mutate);
        var store = selected.writerTransitionStore(first.getTarget().getPipelineIntent()
            .getMembers().get(0).getStorageId());
        byte[] adopted = store.readWriterAdoptedState(block.getBlockId()).toBytes();
        assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var mixed = collectMixedTargetEvidence(ns, path, holder, decision, uuid);
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, holder, block, 1, mixed.subList(0, 1)));
        var duplicates = new java.util.ArrayList<>(mixed);
        duplicates.set(1, duplicates.get(0));
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, holder, block, 1, duplicates));
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, "wrong-holder", block, 1, mixed));
        assertMixedRoleRefusal(ns, path, holder, block, mixed);
        var second = pinMixedTargetThroughAsyncGate(ns, path, holder, block, 1, mixed);
        assertEquals(2, second.getRevision());
        assertStableWriterTargetChoice(first, second);
        long tx = ns.getEditLog().getLastWrittenTxId();
        var refreshed = collectMixedTargetEvidence(ns, path, holder, decision, uuid);
        assertArrayEquals(second.toBytes(), ns.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, holder, block, 2,
            refreshed).toBytes()); // Same vector: no edit churn.
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        var freshMutation = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder,
            block, second, uuid); // NN all-boot vector is now current.
        writerPeer(uuid).commitWriterAdoption(freshMutation);
        var forwarded = store.readWriterAdoptedState(block.getBlockId());
        assertArrayEquals(second.toBytes(), forwarded.getPlan().getTarget().toBytes());
        adopted = forwarded.toBytes();
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertArrayEquals(second.toBytes(), active.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, holder, block, 1, mixed).toBytes()); // Historical exact retry.
        assertThrows(IOException.class, () -> active.pinDatacenterAsyncWriterTargetEvidence(
            path.toString(), file, holder, block, 2, refreshed)); // Expired authority epoch.
        last = collectMixedTargetEvidence(active, path, holder, decision, uuid);
        var third = active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file, holder,
            block, 2, last);
        assertEquals(3, third.getRevision());
        assertTrue(third.getEpoch() > second.getEpoch());
        assertStableWriterTargetChoice(second, third);
        frozen = third.toBytes();
        assertArrayEquals(adopted, store.readWriterAdoptedState(block.getBlockId()).toBytes());
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // NN target rebase is not a local adopted STATE migration or packet WRITE.
        }
      }
      fs.close();
      fs = cluster.getFileSystem(1);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerTarget(file, block)
          .toBytes());
      long tx = active.getEditLog().getLastWrittenTxId();
      assertArrayEquals(frozen, active.pinDatacenterAsyncWriterTargetEvidence(path.toString(), file,
          holder, block, 2,
          last).toBytes()); // Image13 keeps typed evidence audit without new format.
      assertEquals(tx, active.getEditLog().getLastWrittenTxId());
    }
  }

  private java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
      collectMixedTargetEvidence(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      String adopted) throws Exception {
    var source = decision.getHead().getSource();
    var result = new java.util.ArrayList<org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncWriterTargetEvidence>();
    for (var member : decision.getTarget().getPipelineIntent().getMembers()) {
      String uuid = member.getDatanodeUuid();
      if (uuid.equals(adopted)) {
        var request = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(),
            source.getFileId(), holder, source.getAllocatedBlock(), uuid);
        byte[] response = writerPeer(uuid).inspectWriterAdoption(request);
        ns.verifyDatacenterAsyncWriterAdoptedStatus(path.toString(), source.getFileId(), holder,
            source.getAllocatedBlock(), request, response); // Exercise shared standalone verifier.
        var input = org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncWriterTargetEvidence.adopted(request, response);
        byte[] copied = input.getResponse();
        response[response.length - 1] ^= 1;
        assertArrayEquals(copied,
            input.getResponse()); // Owned snapshot, not caller's mutable frame.
        result.add(input);
      } else {
        var request = ns.prepareDatacenterAsyncWriterTransition(path.toString(), source.getFileId(),
            holder, source.getAllocatedBlock(), uuid, 5000);
        result.add(org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTargetEvidence
            .prepared(request, callWriterPrepare(ns, request)));
      }
    }
    return result;
  }

  private void assertMixedRoleRefusal(FSNamesystem ns, Path path, String holder,
      ExtendedBlock block,
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
          mixed) throws Exception {
    var forged = new java.util.ArrayList<>(mixed);
    var status = mixed.get(0);
    var scope = status.getScope();
    var request32 = ns.prepareDatacenterAsyncWriterTransition(path.toString(),
        scope.getIntent().getFileId(), holder, block, scope.getReceiver().getDatanodeUuid(), 5000);
    var response = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus
        .fromBytes(status.getResponse());
    forged.set(0, org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTargetEvidence
        .prepared(request32, response.getReceipt())); //36 is NOT33 even with a fresh valid MAC.
    assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTargetEvidence(path.toString(),
        scope.getIntent().getFileId(), holder, block, 1, forged));
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
      pinMixedTargetThroughAsyncGate(FSNamesystem ns, Path path, String holder, ExtendedBlock block,
      long revision,
      java.util.List<org.apache.hadoop.hdfs.server.blockmanagement
          .DatacenterAsyncWriterTargetEvidence>
          evidence) throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Mixed target journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      long file = evidence.get(0).getScope().getIntent().getFileId();
      var future = executor.submit(() -> ns.pinDatacenterAsyncWriterTargetEvidence(path.toString(),
          file, holder, block, revision, evidence));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class,
          () -> ns.getDatacenterAsyncNamespace().writerTarget(file, block));
      release.countDown();
      var result = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
      return result;
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAdoptedStatusUsesFreshBootEpochAndPhysicalNewGeneration() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-adopted-status");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] payload = new byte[513];
        java.util.Arrays.fill(payload, (byte) 11);
        out.write(payload);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = writerPeer(uuid);
        var raw = selected.localBlockFile(block);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var target = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        var mutate = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder, block,
            target, uuid);
        var store = selected.writerTransitionStore(target.getTarget().getPipelineIntent()
            .getMembers().get(0).getStorageId());
        var request = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(), file, holder,
            block, uuid);
        byte[] response;
        try (var rpc = writerControlRpc(ns, uuid)) {
          assertThrows(IOException.class, () ->
              rpc.commitDatacenterAsyncWriterAdoption(mutate.toBytes()));
          rpc.beginDatacenterAsyncWriterAdoption(mutate.toBytes());
          assertThrows(IOException.class, () ->
              rpc.getDatacenterAsyncWriterAdoptedStatus(request.toBytes()));
          rpc.commitDatacenterAsyncWriterAdoption(mutate.toBytes());
          rpc.commitDatacenterAsyncWriterAdoption(mutate.toBytes());
          response = rpc.getDatacenterAsyncWriterAdoptedStatus(request.toBytes());
          assertThrows(IOException.class, () ->
              rpc.getDatacenterAsyncWriterAdoptedStatus(mutate.toBytes()));
          assertThrows(IOException.class, () ->
              rpc.commitDatacenterAsyncWriterAdoption(request.toBytes()));
        }
        byte[] frozen = store.readWriterAdoptedState(block.getBlockId()).toBytes();
        assertArrayEquals(frozen, ns.verifyDatacenterAsyncWriterAdoptedStatus(path.toString(), file,
            holder, block, request, response).toBytes());
        assertAdoptedStatusReadOnly(ns, path, holder, target, request, response, raw, payload);
        assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var restarted = writerPeer(uuid);
        assertThrows(IOException.class, () -> restarted.inspectWriterAdoption(request));
        assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterAdoptedStatus(
            path.toString(), file, holder, block, request, response));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, target, uuid)); // Mutation remains blocked.
        var reboot = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(), file, holder,
            block, uuid);
        assertFalse(request.getCommand().getScope().getBoot().equals(
            reboot.getCommand().getScope().getBoot()));
        byte[] afterBoot = restarted.inspectWriterAdoption(reboot);
        assertArrayEquals(frozen, ns.verifyDatacenterAsyncWriterAdoptedStatus(path.toString(), file,
            holder, block, reboot, afterBoot).toBytes());
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> restarted.inspectWriterAdoption(reboot));
        assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterAdoptedStatus(
            path.toString(), file, holder, block, reboot, afterBoot));
        var afterHa = active.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(), file,
            holder, block, uuid);
        assertTrue(afterHa.getCommand().getScope().getEpoch() > target.getEpoch());
        byte[] latest = restarted.inspectWriterAdoption(afterHa);
        assertArrayEquals(frozen, active.verifyDatacenterAsyncWriterAdoptedStatus(path.toString(),
            file, holder, block, afterHa, latest).toBytes());
        assertArrayEquals(frozen, store.readWriterAdoptedState(block.getBlockId()).toBytes());
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
        assertThrows(IOException.class, () -> restarted.localBlockFile(block));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Status is not mutation/rebase, namespace outcome or packet WRITE.
        }
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void assertAdoptedStatusReadOnly(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
          request,
      byte[] response, java.nio.file.Path raw, byte[] payload) throws Exception {
    var source = target.getDecision().getHead().getSource();
    var block = source.getAllocatedBlock();
    String uuid = request.getCommand().getScope().getReceiver().getDatanodeUuid();
    var selected = writerPeer(uuid);
    var store = selected.writerTransitionStore(request.getCommand().getScope().getReceiver()
        .getStorageId());
    byte[] frozen = store.readWriterAdoptedState(block.getBlockId()).toBytes();
    byte[] plan = store.readWriterAdoptionPlan(block.getBlockId()).toBytes();
    var meta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
        .getMetaName(block.getBlockName(),
            target.getTarget().getAllocatedBlock().getGenerationStamp()));
    byte[] sums = java.nio.file.Files.readAllBytes(meta);
    var dataTime = java.nio.file.Files.getLastModifiedTime(raw);
    var metaTime = java.nio.file.Files.getLastModifiedTime(meta);
    long tx = ns.getEditLog().getLastWrittenTxId();
    var decoded = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus
        .fromBytes(response);
    assertArrayEquals(response, decoded.toBytes());
    var verified = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
        decoded.getReceipt(), DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_RECEIPT);
    assertFalse(verified.getClaims().getSync());
    assertFalse(verified.getClaims().getPurpose().isWriteGrant());
    assertThrows(IOException.class, () -> verified.requirePacketWriter(target.getTarget()
        .getPipelineIntent(), uuid, request.getCommand().getScope().getReceiver().getStorageId(),
        request.getCommand().getScope().getBoot()));
    var fresh = ns.prepareDatacenterAsyncWriterAdoptedStatus(path.toString(), source.getFileId(),
        holder, block, uuid);
    assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterAdoptedStatus(
        path.toString(), source.getFileId(), holder, block,
        fresh, response)); // Different command nonce.
    assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterAdoptedStatus(
        path.toString(), source.getFileId(), "wrong-holder", block, request, response));
    byte[] changed = decoded.getState();
    changed[changed.length - 1] ^= 1;
    byte[] tampered = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterAdoptionStatus(changed, decoded.getReceipt()).toBytes();
    assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterAdoptedStatus(
        path.toString(), source.getFileId(), holder, block, request, tampered));
    byte[] corruptSums = sums.clone();
    corruptSums[corruptSums.length - 1] ^= 1;
    java.nio.file.Files.write(meta, corruptSums);
    assertThrows(IOException.class, () -> selected.inspectWriterAdoption(fresh));
    java.nio.file.Files.write(meta, sums);
    byte[] corruptData = payload.clone();
    corruptData[0] ^= 1;
    java.nio.file.Files.write(raw, corruptData);
    assertThrows(IOException.class, () -> selected.inspectWriterAdoption(fresh));
    java.nio.file.Files.write(raw, payload);
    byte[] positive = selected.inspectWriterAdoption(fresh);
    assertArrayEquals(frozen, ns.verifyDatacenterAsyncWriterAdoptedStatus(path.toString(),
        source.getFileId(), holder, block, fresh, positive).toBytes());
    // Restore fixture mtimes before sampling genuinely read-only status.
    java.nio.file.Files.setLastModifiedTime(raw, dataTime);
    java.nio.file.Files.setLastModifiedTime(meta, metaTime);
    selected.inspectWriterAdoption(fresh);
    assertEquals(dataTime, java.nio.file.Files.getLastModifiedTime(raw));
    assertEquals(metaTime, java.nio.file.Files.getLastModifiedTime(meta));
    assertArrayEquals(frozen, store.readWriterAdoptedState(block.getBlockId()).toBytes());
    assertArrayEquals(plan, store.readWriterAdoptionPlan(block.getBlockId()).toBytes());
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
  }

  @Test
  public void testNativePhysicalAdoptionPreservesSourceAndFencesOlderLiveRevision()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    replicaUsageForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/physical-writer-adoption");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] payload = new byte[513];
        java.util.Arrays.fill(payload, (byte) 7);
        out.write(payload);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = writerPeer(uuid);
        var raw = selected.localBlockFile(block);
        var meta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
            .getMetaName(block.getBlockName(), block.getGenerationStamp()));
        byte[] originalMeta = java.nio.file.Files.readAllBytes(meta);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var first = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        var oldGrant = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder, block,
            first, uuid);
        selected.beginWriterAdoption(oldGrant);
        String peerUuid = first.getTarget().getPipelineIntent().getMembers().get(1)
            .getDatanodeUuid();
        assertTrue(cluster.restartDataNode(writerNodeIndex(peerUuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var fresh = collectWriterPrepared(ns, path, holder, decision);
        var target = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 1,
            fresh.requests, fresh.receipts);
        assertEquals(first.getEpoch(), target.getEpoch()); // Receiver epoch/boot are unchanged.
        assertEquals(first.getTarget().getPipelineIntent().getMembers().get(0).getBootId(),
            target.getTarget().getPipelineIntent().getMembers().get(0).getBootId());
        var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), file, holder, block,
            target, uuid);
        selected.beginWriterAdoption(request);
        ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            oldGrant.getGrant(), DatacenterAsyncProof.Purpose.WRITER_ADOPTION_GRANT)
            .requireWriterAdoption(oldGrant.getCommand()); // Old MAC/window is STILL valid.
        assertThrows(IOException.class, () -> selected.commitWriterAdoption(oldGrant));
        long tx = ns.getEditLog().getLastWrittenTxId();
        var adopted = assertPhysicalAdoption(ns, path, holder, target, request, selected, raw,
            payload, originalMeta);
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId()); // No NN outcome or WRITE yet.
        byte[] frozen = adopted.toBytes();
        assertTrue(cluster.restartDataNode(writerNodeIndex(uuid)));
        cluster.waitActive(0);
        awaitStatusAuthority(ns);
        var restarted = writerPeer(uuid);
        var store = restarted.writerTransitionStore(target.getTarget().getPipelineIntent()
            .getMembers().get(0).getStorageId());
        assertArrayEquals(frozen, store.readWriterAdoptedState(block.getBlockId()).toBytes());
        assertArrayEquals(payload, java.nio.file.Files.readAllBytes(raw));
        assertArrayEquals(originalMeta, java.nio.file.Files.readAllBytes(meta));
        assertThrows(IOException.class, () -> restarted.localBlockFile(adopted.getBlock()));
        assertThrows(IOException.class, () -> restarted.commitWriterAdoption(request));
        assertEquals(payload.length + originalMeta.length * 2,
            refreshRetiredUsage(cluster.getDataNodes().get(writerNodeIndex(uuid))));
        assertEquals(block.getGenerationStamp(), inode.getLastBlock().getGenerationStamp());
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(target.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Local adopted pair is unpublished; NN outcome and client recovery are later stages.
        }
      }
    }
  }

  private int writerNodeIndex(String uuid) throws IOException {
    for (int n = 0; n < cluster.getDataNodes().size(); n++) {
      if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
        return n;
      }
    }
    throw new IOException("No fixture writer DN");
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
      assertPhysicalAdoption(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
          request,
      DatacenterAsyncAuthorityTestPeer selected, java.nio.file.Path raw, byte[] payload,
      byte[] originalMeta) throws Exception {
    var block = target.getDecision().getHead().getSource().getAllocatedBlock();
    var member = target.getTarget().getPipelineIntent().getMembers().get(0);
    var store = selected.writerTransitionStore(member.getStorageId());
    var newMeta = raw.resolveSibling(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
        .getMetaName(block.getBlockName(),
            target.getTarget().getAllocatedBlock().getGenerationStamp()));
    java.nio.file.Files.write(newMeta, new byte[]{1, 2, 3});
    assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
    assertArrayEquals(new byte[]{1, 2, 3}, java.nio.file.Files.readAllBytes(newMeta));
    java.nio.file.Files.delete(newMeta); // Remove ONLY the explicit invalid fixture.
    for (String phase : new String[]{"afterMetadataFileSync", "afterMetadataRename",
        "afterPairDirectorySync"}) {
      try (var failure = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
          .DatacenterAsyncWriterAdopterTestPeer.failAt(phase)) {
        assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
      }
      assertArrayEquals(payload, java.nio.file.Files.readAllBytes(raw));
    }
    for (String phase : new String[]{"afterFileSync", "afterRename", "afterDirectorySync"}) {
      try (var failure = DatacenterAsyncAuthorityTestPeer.failWriterAdoptedAt(phase)) {
        assertThrows(IOException.class, () -> selected.commitWriterAdoption(request));
      }
    }
    byte[] result = selected.commitWriterAdoption(request);
    var state = store.readWriterAdoptedState(block.getBlockId());
    assertArrayEquals(result, org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.hash(state.toBytes()));
    assertArrayEquals(result, selected.commitWriterAdoption(request));
    assertEquals(target.getTarget().getAllocatedBlock().getGenerationStamp(),
        state.getBlock().getGenerationStamp());
    assertEquals(513, state.getBlock().getNumBytes());
    assertEquals(513, state.getDurablePrefix());
    assertArrayEquals(payload, java.nio.file.Files.readAllBytes(raw));
    assertArrayEquals(originalMeta, java.nio.file.Files.readAllBytes(newMeta));
    var decoded = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
        .fromBytes(state.toBytes());
    assertArrayEquals(state.toBytes(), decoded.toBytes());
    byte[] corrupt = state.toBytes();
    corrupt[corrupt.length - 1] ^= 1;
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.datanode
        .DatacenterAsyncWriterAdoptedState.fromBytes(corrupt));
    assertThrows(IOException.class, () -> store.readWriterTransitionSource(block.getBlockId()));
    assertArrayEquals(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.hash(state.getPlan().toBytes()),
        selected.beginWriterAdoption(request));
    assertArrayEquals(state.toBytes(), store.readWriterAdoptedState(block.getBlockId()).toBytes());
    var prepared = ns.prepareDatacenterAsyncWriterTransition(path.toString(),
        target.getTarget().getFileId(), holder, block, member.getDatanodeUuid(), 5000);
    assertThrows(IOException.class, () -> callWriterPrepare(ns, prepared));
    assertThrows(IOException.class, () -> selected.localBlockFile(state.getBlock()));
    assertEquals(payload.length + originalMeta.length * 2,
        refreshRetiredUsage(cluster.getDataNodes().get(writerNodeIndex(member.getDatanodeUuid()))));
    return state;
  }

  @Test
  public void testNativeWriterAdoptionIntentCrashRetryHaAndReceiverRestart() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-adoption-intent");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var first = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        var firstRequest = assertNativeWriterAdoptionIntent(ns, path, holder, first);
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        String receiver = first.getTarget().getPipelineIntent().getMembers().get(0)
            .getDatanodeUuid();
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, first, receiver)); // History is not authority.
        var afterHa = collectWriterPrepared(active, path, holder, decision);
        var second = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 1,
            afterHa.requests, afterHa.receipts);
        var secondRequest = assertNativeWriterAdoptionIntent(active, path, holder, second);
        assertThrows(IOException.class,
            () -> writerPeer(receiver).beginWriterAdoption(firstRequest));
        String rebooted = second.getTarget().getPipelineIntent().getMembers().get(0)
            .getDatanodeUuid(); // The actual receiver restarts with its durable plan retained.
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(rebooted)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, second, receiver));
        var afterBoot = collectWriterPrepared(active, path, holder, decision);
        var third = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 2,
            afterBoot.requests, afterBoot.receipts);
        assertThrows(IOException.class,
            () -> writerPeer(receiver).beginWriterAdoption(secondRequest));
        assertNativeWriterAdoptionIntent(active, path, holder, third);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, second, receiver)); // Now superseded, too.
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(third.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // This stage issues adoption authority but installs no successor and resumes no writer.
        }
      }
    }
  }

  private DatacenterAsyncAuthorityTestPeer writerPeer(String uuid) throws IOException {
    for (var dn : cluster.getDataNodes()) {
      if (dn.getDatanodeUuid().equals(uuid)) {
        return DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(dn, pool);
      }
    }
    throw new IOException("No fixture DN");
  }

  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
      assertNativeWriterAdoptionIntent(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var source = target.getDecision().getHead().getSource();
    var block = source.getAllocatedBlock();
    var member = target.getTarget().getPipelineIntent().getMembers().get(0);
    var selected = writerPeer(member.getDatanodeUuid());
    var store = selected.writerTransitionStore(member.getStorageId());
    var marker = store.readWriterTransition(block.getBlockId());
    byte[] originalState = store.readWriterTransitionSource(block.getBlockId()).toBytes();
    var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), source.getFileId(),
        holder, block, target, member.getDatanodeUuid());
    for (String phase : new String[]{"afterFileSync", "afterRename", "afterDirectorySync"}) {
      try (var failure = DatacenterAsyncAuthorityTestPeer.failWriterAdoptionAt(phase)) {
        assertThrows(IOException.class, () -> selected.beginWriterAdoption(request));
      }
    }
    byte[] result = selected.beginWriterAdoption(request);
    var plan = store.readWriterAdoptionPlan(block.getBlockId());
    assertArrayEquals(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
        .hash(plan.toBytes()), result);
    assertArrayEquals(target.toBytes(), plan.getTarget().toBytes());
    assertArrayEquals(marker.toBytes(), plan.getMarker().toBytes());
    assertArrayEquals(originalState, store.readWriterAdoptionSource(block.getBlockId()).toBytes());
    assertArrayEquals(result, selected.beginWriterAdoption(request));
    byte[] bytes = plan.toBytes();
    var decoded = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptionPlan
        .fromBytes(bytes);
    assertArrayEquals(bytes, decoded.toBytes());
    bytes[bytes.length - 1] ^= 1;
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.datanode
        .DatacenterAsyncWriterAdoptionPlan.fromBytes(bytes));
    assertThrows(IOException.class, () -> store.read(block.getBlockId()));
    assertThrows(IOException.class, () -> selected.localBlockFile(block));
    // The source still belongs to old32 PREPARED: no DATA/meta/STATE mutation was performed.
    var prepared = ns.prepareDatacenterAsyncWriterTransition(path.toString(), source.getFileId(),
        holder, block, member.getDatanodeUuid(), 5000);
    byte[] receipt = callWriterPrepare(ns, prepared);
    assertArrayEquals(target.markerFor(member.getDatanodeUuid()),
        ns.verifyDatacenterAsyncWriterPrepared(path.toString(), source.getFileId(), holder, block,
            prepared, receipt));
    return request;
  }

  @Test
  public void testWriterAdoptionAuthorityRequiresLatestAllMemberBootsAndEpoch() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-adoption-authority");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        var first = ns.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 0,
            prepared.requests, prepared.receipts);
        assertWriterAdoptionAuthority(ns, path, holder, first);
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        String receiver = first.getTarget().getPipelineIntent().getMembers().get(0)
            .getDatanodeUuid();
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, first, receiver)); // History is not authority.
        var afterHa = collectWriterPrepared(active, path, holder, decision);
        var second = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 1,
            afterHa.requests, afterHa.receipts);
        assertWriterAdoptionAuthority(active, path, holder, second);
        String rebooted = second.getTarget().getPipelineIntent().getMembers().get(1)
            .getDatanodeUuid(); // A DIFFERENT member invalidates this receiver's grant issuance.
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(rebooted)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, second, receiver));
        var afterBoot = collectWriterPrepared(active, path, holder, decision);
        var third = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 2,
            afterBoot.requests, afterBoot.receipts);
        assertWriterAdoptionAuthority(active, path, holder, third);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterAdoption(
            path.toString(), file, holder, block, second, receiver)); // Now superseded, too.
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertEquals(block.getGenerationStamp(), active.getFSDirectory().getINode(path.toString())
            .asFile().getLastBlock().getGenerationStamp());
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(third.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // This stage issues adoption authority but installs no successor and resumes no writer.
        }
      }
    }
  }

  private void assertWriterAdoptionAuthority(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget target)
      throws Exception {
    var source = target.getDecision().getHead().getSource();
    var member = target.getTarget().getPipelineIntent().getMembers().get(0);
    long tx = ns.getEditLog().getLastWrittenTxId();
    var request = ns.prepareDatacenterAsyncWriterAdoption(path.toString(), source.getFileId(),
        holder, source.getAllocatedBlock(), target, member.getDatanodeUuid());
    var command = request.getCommand();
    var copy = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand
        .Request.fromBytes(request.toBytes());
    assertArrayEquals(request.toBytes(), copy.toBytes());
    assertEquals(target.getRevision(), command.getRevision());
    assertArrayEquals(target.toBytes(), command.getTarget());
    byte[] exposed = target.markerFor(member.getDatanodeUuid());
    exposed[0] ^= 1;
    assertFalse(java.util.Arrays.equals(exposed, target.markerFor(member.getDatanodeUuid())));
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var proof = keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
        .WRITER_ADOPTION_GRANT);
    proof.requireWriterAdoption(command);
    assertFalse(proof.getClaims().getSync());
    assertFalse(proof.getClaims().getPurpose().isWriteGrant());
    assertEquals(DatacenterAsyncProof.Purpose.WRITER_ADOPTION_GRANT,
        proof.getClaims().getPurpose());
    var changedRevision = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterAdoptionCommand(command.getScope(), command.getTarget(),
            command.getRevision() + 1, command.getMarker());
    assertThrows(IOException.class, () -> proof.requireWriterAdoption(changedRevision));
    var changedMarker = new org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterAdoptionCommand(command.getScope(), command.getTarget(),
            command.getRevision(), exposed);
    assertThrows(IOException.class, () -> proof.requireWriterAdoption(changedMarker));
    assertThrows(IOException.class, () -> proof.requirePacketWriter(target.getTarget()
        .getPipelineIntent(), member.getDatanodeUuid(), member.getStorageId(), member.getBootId()));
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(request.getGrant(),
        DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARE_GRANT));
    byte[] tampered = request.getGrant();
    tampered[tampered.length - 1] ^= 1;
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(tampered,
        DatacenterAsyncProof.Purpose.WRITER_ADOPTION_GRANT));
    byte[] trailing = java.util.Arrays.copyOf(request.toBytes(), request.toBytes().length + 1);
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterAdoptionCommand.Request.fromBytes(trailing));
    assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterAdoption(path.toString(),
        source.getFileId(), "wrong-holder", source.getAllocatedBlock(), target,
        member.getDatanodeUuid()));
    assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterAdoption(path.toString(),
        source.getFileId(), holder, source.getAllocatedBlock(), target, "unknown-DN"));
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId()); // Authority is not an adoption edit.
  }

  @Test
  public void testWriterTargetPinsAllBootsAndRebasesThroughHaRestartAndImage() throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-target-vector");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock block;
      byte[] frozen;
      WriterPreparedForTests latest;
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        var inspected = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file, holder,
            block, java.util.UUID.randomUUID().toString(), inspected.requests, inspected.responses);
        var prepared = collectWriterPrepared(ns, path, holder, decision);
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTarget(path.toString(),
            file, holder, block, 0, prepared.requests.subList(0, 1),
            prepared.receipts.subList(0, 1)));
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTarget(path.toString(),
            file, "wrong-holder", block, 0, prepared.requests, prepared.receipts));
        var duplicate = new java.util.ArrayList<>(prepared.requests);
        duplicate.set(1, duplicate.get(0));
        assertThrows(IOException.class, () -> ns.pinDatacenterAsyncWriterTarget(path.toString(),
            file, holder, block, 0, duplicate, prepared.receipts));
        long stamp = ns.getBlockManager().getBlockIdManager().getGenerationStamp();
        var first = pinWriterTargetThroughAsyncGate(ns, path, holder, decision, prepared);
        assertEquals(1, first.getRevision());
        assertEquals(stamp, ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        var refreshed = collectWriterPrepared(ns, path, holder, decision);
        long tx = ns.getEditLog().getLastWrittenTxId();
        assertArrayEquals(first.toBytes(), ns.pinDatacenterAsyncWriterTarget(path.toString(), file,
            holder, block, 1, refreshed.requests, refreshed.receipts).toBytes());
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId()); // Same vector does not churn edits.
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertArrayEquals(first.toBytes(), active.getDatacenterAsyncNamespace()
            .writerTarget(file, block).toBytes());
        assertThrows(IOException.class, () -> active.pinDatacenterAsyncWriterTarget(path.toString(),
            file, holder, block, 1, prepared.requests, prepared.receipts)); // Old epoch proofs.
        var afterHa = collectWriterPrepared(active, path, holder, decision);
        var second = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 1,
            afterHa.requests, afterHa.receipts);
        assertEquals(2, second.getRevision());
        assertTrue(second.getEpoch() > first.getEpoch());
        assertStableWriterTargetChoice(first, second);
        assertThrows(IOException.class, () -> active.pinDatacenterAsyncWriterTarget(path.toString(),
            file, holder, block, 0, afterHa.requests, afterHa.receipts));
        String uuid = second.getTarget().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.pinDatacenterAsyncWriterTarget(path.toString(),
            file, holder, block, 2, afterHa.requests, afterHa.receipts)); // Old boot proofs.
        latest = collectWriterPrepared(active, path, holder, decision);
        var third = active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder, block, 2,
            latest.requests, latest.receipts);
        assertEquals(3, third.getRevision());
        assertStableWriterTargetChoice(second, third);
        assertFalse(second.getTarget().getPipelineIntent().getMembers().get(0).getBootId().equals(
            third.getTarget().getPipelineIntent().getMembers().get(0).getBootId()));
        frozen = third.toBytes();
        var codec = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
            .fromBytes(frozen);
        assertArrayEquals(frozen, codec.toBytes());
        byte[] trailing = java.util.Arrays.copyOf(frozen, frozen.length + 1);
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncWriterTarget.fromBytes(trailing));
        var edit = DatacenterAsyncEditLogOp.writerTarget(third, true);
        var wire = new java.io.ByteArrayOutputStream();
        edit.writeFields(new java.io.DataOutputStream(wire));
        assertEquals(22, wire.toByteArray()[0]);
        edit.resetSubFields();
        assertTrue(edit.writerTarget() == null);
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(third.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // A target revision is not native adoption or a writable pipeline.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerTarget(file, block)
          .toBytes()); // Native edit replay.
      fs = cluster.getFileSystem(1);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(1);
      cluster.transitionToActive(1);
      active = cluster.getNamesystem(1);
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerTarget(file, block)
          .toBytes()); // Image13 stores latest revision3 without old revisions.
      var bytes = new java.io.ByteArrayOutputStream();
      active.getDatacenterAsyncNamespace().saveImage(bytes,
          NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
      assertEquals(13, java.nio.ByteBuffer.wrap(bytes.toByteArray()).getInt(4));
      long tx = active.getEditLog().getLastWrittenTxId();
      assertArrayEquals(frozen, active.pinDatacenterAsyncWriterTarget(path.toString(), file, holder,
          block, 2, latest.requests, latest.receipts).toBytes()); // Historical exact retry.
      assertEquals(tx, active.getEditLog().getLastWrittenTxId());
    }
  }

  private void assertStableWriterTargetChoice(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget old,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget current) {
    assertEquals(old.getTarget().getAllocatedBlock().getGenerationStamp(),
        current.getTarget().getAllocatedBlock().getGenerationStamp());
    assertEquals(old.getTarget().getPipelineIntent().getAttemptId(),
        current.getTarget().getPipelineIntent().getAttemptId());
    assertEquals(old.getTarget().getFileId(), current.getTarget().getFileId());
    assertArrayEquals(old.getDecision().toBytes(), current.getDecision().toBytes());
    assertTrue(current.sameMarkers(old));
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
      pinWriterTargetThroughAsyncGate(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      WriterPreparedForTests prepared) throws Exception {
    var source = decision.getHead().getSource();
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable old = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Writer target native journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(() -> ns.pinDatacenterAsyncWriterTarget(path.toString(),
          source.getFileId(), holder, source.getAllocatedBlock(), 0,
          prepared.requests, prepared.receipts));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
          .writerTarget(source.getFileId(), source.getAllocatedBlock()));
      release.countDown();
      var result = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
      return result;
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(old);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testProductionWriterPrepareRpcRevalidatesPhysicalCutAndSurvivesHaAndReboot()
      throws Exception {
    writerFreezeForTest = true;
    writerTransitionForTest = true;
    replicaUsageForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/production-writer-prepare");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] data = new byte[513];
        for (int n = 0; n < data.length; n++) {
          data[n] = (byte) (n * 31 + 7);
        }
        out.write(data);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file.getId(), holder,
            block, java.util.UUID.randomUUID().toString(), 513, 513);
        var member = head.getSource().getPipelineIntent().getMembers().get(0);
        String uuid = member.getDatanodeUuid();
        var selected = uuid.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var raw = selected.localBlockFile(block);
        var meta = raw.getParent().resolve(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
            .getMetaName(block.getBlockName(), block.getGenerationStamp()));
        byte[] metadata = java.nio.file.Files.readAllBytes(meta);
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterTransition(
            path.toString(), file.getId(), holder, block, uuid, 5000));
        var evidence = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file.getId(),
            holder, block, java.util.UUID.randomUUID().toString(),
            evidence.requests, evidence.responses);
        var request = ns.prepareDatacenterAsyncWriterTransition(path.toString(), file.getId(),
            holder, block, uuid, 5000);
        var dn = cluster.getDataNodes().stream().filter(node -> node.getDatanodeUuid().equals(uuid))
            .findFirst().orElseThrow();
        long retainedBytes = data.length + metadata.length;
        assertEquals(retainedBytes, refreshRetiredUsage(dn));
        dn.getConf().setBoolean("dfs.datanode.datacenter.async.writer.transition.enabled", false);
        assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
        dn.getConf().setBoolean("dfs.datanode.datacenter.async.writer.transition.enabled", true);
        var wrong = new org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncWriterTransitionCommand.Request(request.getCommand(),
                evidence.requests.get(0).getGrant());
        assertThrows(IOException.class, () -> callWriterPrepare(ns, wrong));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterTransition(
            path.toString(), file.getId(), "wrong-holder", block, uuid, 5000));
        var store = selected.writerTransitionStore(member.getStorageId());
        byte[] corrupt = data.clone();
        corrupt[0] ^= 1;
        try {
          java.nio.file.Files.write(raw, corrupt);
          assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
          assertFalse(store.hasWriterTransition(block.getBlockId()));
        } finally {
          java.nio.file.Files.write(raw, data);
        }
        try (var failure = DatacenterAsyncAuthorityTestPeer.failWriterTransitionAt("afterRename")) {
          assertThrows(IOException.class, () -> callWriterPrepare(ns, request));
        }
        assertTrue(store.hasWriterTransition(block.getBlockId()));
        assertEquals(retainedBytes, refreshRetiredUsage(dn)); // Marker-first: no double counting.
        byte[] first = callWriterPrepare(ns, request);
        // Lost/uncertain result retries exact marker.
        byte[] fingerprint = ns.verifyDatacenterAsyncWriterPrepared(path.toString(), file.getId(),
            holder, block, request, first);
        var saved = store.readWriterTransition(block);
        assertPrepareSourceHistory(store, block, saved.toBytes());
        assertArrayEquals(org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncWriterInspection.hash(saved.toBytes()), fingerprint);
        assertThrows(IOException.class, () -> selected.localBlockFile(block));
        assertEquals(retainedBytes, refreshRetiredUsage(dn));
        // Withdrawn inventory keeps DATA charge.
        var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            first, DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARED_RECEIPT);
        assertTrue(proof.getClaims().getSync()); // Marker durability, not DATA fsync.
        var fresh = ns.prepareDatacenterAsyncWriterTransition(path.toString(), file.getId(), holder,
            block, uuid, 5000);
        assertThrows(IOException.class,
            () -> ns.verifyDatacenterAsyncWriterPrepared(path.toString(),
                file.getId(), holder, block, fresh, first));
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterPrepared(
            path.toString(), file.getId(), holder, block, request, first));
        assertThrows(IOException.class, () -> callWriterPrepare(active, request));
        var current = active.prepareDatacenterAsyncWriterTransition(path.toString(), file.getId(),
            holder, block, uuid, 5000);
        assertArrayEquals(fingerprint, active.verifyDatacenterAsyncWriterPrepared(path.toString(),
            file.getId(), holder, block, current, callWriterPrepare(active, current)));
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> callWriterPrepare(active, current));
        var reboot = active.prepareDatacenterAsyncWriterTransition(path.toString(), file.getId(),
            holder, block, uuid, 5000);
        assertFalse(reboot.getCommand().getScope().getBoot().equals(
            current.getCommand().getScope().getBoot()));
        assertArrayEquals(fingerprint, active.verifyDatacenterAsyncWriterPrepared(path.toString(),
            file.getId(), holder, block, reboot, callWriterPrepare(active, reboot)));
        var restartedDn = cluster.getDataNodes().stream()
            .filter(node -> node.getDatanodeUuid().equals(uuid)).findFirst().orElseThrow();
        assertEquals(retainedBytes, refreshRetiredUsage(restartedDn));
        assertArrayEquals(saved.toBytes(),
            store.readWriterTransition(block.getBlockId()).toBytes());
        assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
        assertArrayEquals(metadata, java.nio.file.Files.readAllBytes(meta));
        assertArrayEquals(decision.toBytes(), active.getDatacenterAsyncNamespace()
            .writerSuccessor(file.getId(), block).toBytes());
        assertEquals(1, active.getDatacenterAsyncNamespace().allocations().size());
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(decision.getTarget(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // PREPARED receipt does not adopt target STATE or complete the file.
        }
      }
    }
  }

  private byte[] callWriterPrepare(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
          request) throws IOException {
    var target = ns.getBlockManager().getDatanodeManager().getDatanode(
        request.getCommand().getScope().getReceiver().getDatanodeUuid());
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, cluster.getConfiguration(0), 10000, false)) {
      return rpc.prepareDatacenterAsyncWriterTransition(request.toBytes());
    }
  }

  private static void assertPrepareSourceHistory(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      ExtendedBlock block, byte[] expected) throws IOException {
    long id = block.getBlockId();
    var source = store.writerCutDataPath(id).resolveSibling("blk_" + id + ".writer-source")
        .resolve("gs_" + block.getGenerationStamp());
    var history = source.resolve("blk_" + id + ".writer-transition");
    assertArrayEquals(expected, java.nio.file.Files.readAllBytes(history));
    var other = new ExtendedBlock(block);
    other.setGenerationStamp(block.getGenerationStamp() + 1);
    assertThrows(IOException.class, () -> store.readWriterTransition(other));
    byte[] corrupt = expected.clone();
    corrupt[corrupt.length - 1] ^= 1;
    java.nio.file.Files.write(history, corrupt);
    try {
      assertThrows(IOException.class, () -> store.readWriterTransition(block));
    } finally {
      java.nio.file.Files.write(history, expected);
    }
  }

  @Test
  public void testWriterTransitionMarkerDeniesOldScopesAcrossStateLossAndDnRestart()
      throws Exception {
    writerFreezeForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-transition-marker");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] data = new byte[513];
        java.util.Arrays.fill(data, (byte) 41);
        out.write(data);
        out.hsync();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file.getId(), holder,
            block, java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = uuid.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var raw = selected.localBlockFile(block);
        var meta = raw.getParent().resolve(org.apache.hadoop.hdfs.server.datanode.DatanodeUtil
            .getMetaName(block.getBlockName(), block.getGenerationStamp()));
        byte[] metadata = java.nio.file.Files.readAllBytes(meta);
        var evidence = collectWriterEvidence(ns, path, holder, head);
        var decision = ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file.getId(),
            holder, block, java.util.UUID.randomUUID().toString(),
            evidence.requests, evidence.responses);
        String storage = decision.getTarget().getPipelineIntent().getMembers().get(0)
            .getStorageId();
        var store = selected.writerTransitionStore(storage);
        assertThrows(IOException.class, () -> selected.injectWriterTransition(decision,
            "afterFileSync"));
        assertFalse(store.hasWriterTransition(block.getBlockId()));
        assertThrows(IOException.class,
            () -> selected.injectWriterTransition(decision, "afterRename"));
        assertTrue(store.hasWriterTransition(block.getBlockId()));
        assertTrue(store.hasState(block.getBlockId()));
        assertTrue(store.hasPendingPublication(block.getBlockId()));
        assertThrows(IOException.class, () -> store.read(block.getBlockId()));
        assertThrows(IOException.class, () -> selected.injectWriterTransition(decision,
            "afterDirectorySync"));
        var marker = selected.injectWriterTransition(decision, "no-failure");
        byte[] retained = java.nio.file.Files.readAllBytes(marker);
        assertArrayEquals(decision.toBytes(), store.readWriterTransition(block.getBlockId())
            .getDecision().toBytes());
        assertEquals(marker, selected.injectWriterTransition(decision, "no-failure"));
        assertArrayEquals(retained, java.nio.file.Files.readAllBytes(marker));
        var stateFile = marker.resolveSibling("blk_" + block.getBlockId() + ".state");
        java.nio.file.Files.delete(stateFile); // TEST-ONLY loss: marker must remain classifier.
        byte[] ordinaryHeader = metadata.clone();
        java.nio.ByteBuffer.wrap(ordinaryHeader).putShort(org.apache.hadoop.hdfs.server.datanode
            .BlockMetadataHeader.VERSION);
        java.nio.file.Files.write(meta, ordinaryHeader); // TEST-ONLY loss of protected header.
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive();
        awaitStatusAuthority(ns);
        var dn = cluster.getDataNodes().stream().filter(node -> node.getDatanodeUuid().equals(uuid))
            .findFirst().orElseThrow();
        try (var restarted = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(dn, pool)) {
          assertThrows(IOException.class, () -> restarted.localBlockFile(block));
          assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
          assertArrayEquals(ordinaryHeader, java.nio.file.Files.readAllBytes(meta));
          var restored = restarted.writerTransitionStore(storage);
          assertTrue(restored.hasState(block.getBlockId()));
          assertArrayEquals(retained, restored.readWriterTransition(block.getBlockId()).toBytes());
          var late = freshOldWriterFreezeForMarkerTest(ns, head, uuid, storage);
          var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
          try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
              target, cluster.getConfiguration(0), 10000, false)) {
            var denied = assertThrows(IOException.class,
                () -> rpc.freezeDatacenterAsyncWriter(late.toBytes()));
            assertTrue(
                denied.getMessage().contains("Writer freeze requires the selected generation"),
                denied::getMessage);
          }
          var denied = assertThrows(IOException.class,
              () -> holdCurrentWriterForRebootTest(ns, head, late, restarted));
          assertTrue(denied.getMessage().contains("Writer transition denies"));
          byte[] corrupt = retained.clone();
          corrupt[corrupt.length - 1] ^= 1;
          java.nio.file.Files.write(marker, corrupt);
          assertThrows(IOException.class, () -> restored.readWriterTransition(block.getBlockId()));
          assertThrows(IOException.class, () -> restored.read(block.getBlockId()));
          assertTrue(restored.hasWriterTransition(block.getBlockId()));
        }
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive();
        assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
        assertArrayEquals(ordinaryHeader, java.nio.file.Files.readAllBytes(meta));
        assertArrayEquals(decision.toBytes(), ns.getDatacenterAsyncNamespace()
            .writerSuccessor(file.getId(), block).toBytes());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // PREPARED denial does not install a writable successor or complete the file.
        }
      }
    }
  }

  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request
      freshOldWriterFreezeForMarkerTest(FSNamesystem ns,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      String uuid, String storage) throws Exception {
    var state = ns.getDatacenterAsyncNamespace();
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    // TEST-ONLY master-signed stale-scope command; production NN issuer already denies it.
    var command = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
        head.getSource().getPipelineIntent(), head.digest(), head.getOperationId(), epoch,
        new DatacenterAsyncProof.Target(uuid, storage), state.installedFreshWriterBoot(uuid, epoch),
        state.installedDatanodeObservation(uuid, epoch),
        java.util.UUID.randomUUID().toString(), 5000);
    byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
        DatacenterAsyncProof.writerFreeze(command, false), Time.now() + 30000);
    return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request(
        command, grant);
  }

  @Test
  public void testWriterSuccessorDecisionSyncReplayImageHaAndDebtWithoutWrite() throws Exception {
    writerFreezeForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-successor-decision");
      String holder = fs.getClient().getClientName();
      String attempt = java.util.UUID.randomUUID().toString();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock block;
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head;
      WriterEvidenceForTests evidence;
      byte[] frozen;
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 1025);
        evidence = collectWriterEvidence(ns, path, holder, head);
        var state = ns.getDatacenterAsyncNamespace();
        long stamp = ns.getBlockManager().getBlockIdManager().getGenerationStamp();
        for (String invalid : new String[]{"not-a-uuid",
            head.getSource().getPipelineIntent().getAttemptId()}) {
          assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterSuccessor(
              path.toString(), file, holder, block, invalid,
              evidence.requests, evidence.responses));
        }
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterSuccessor(
            path.toString(), file, "wrong-holder", block, attempt,
            evidence.requests, evidence.responses));
        assertEquals(stamp, ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        var decision = prepareWriterSuccessorThroughAsyncGate(ns, path, holder, head,
            attempt, evidence);
        frozen = decision.toBytes();
        assertEquals(513, decision.getCut());
        assertTrue(decision.getTarget().getAllocatedBlock().getGenerationStamp()
            > block.getGenerationStamp());
        assertEquals(block.getGenerationStamp(), inode.getLastBlock().getGenerationStamp());
        assertArrayEquals(head.toBytes(), decision.getHead().toBytes());
        assertArrayEquals(head.getSource().toBytes(), state.allocations().get(0).toBytes());
        assertEquals(1, state.allocations().size());
        // Old reservation/debt retained, no second charge.
        assertTrue(state.records().isEmpty());
        var codec = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
            .fromBytes(frozen);
        assertArrayEquals(frozen, codec.toBytes());
        byte[] trailing = java.util.Arrays.copyOf(frozen, frozen.length + 1);
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncWriterSuccessor.fromBytes(trailing));
        var edit = DatacenterAsyncEditLogOp.writerSuccessor(decision);
        var bytes = new java.io.ByteArrayOutputStream();
        edit.writeFields(new java.io.DataOutputStream(bytes));
        assertEquals(20, bytes.toByteArray()[0]);
        edit.resetSubFields();
        assertTrue(edit.writerSuccessor() == null);
        long tx = ns.getEditLog().getLastWrittenTxId();
        stamp = ns.getBlockManager().getBlockIdManager().getGenerationStamp();
        assertArrayEquals(frozen, ns.prepareDatacenterAsyncWriterSuccessor(path.toString(), file,
            holder, block, attempt, evidence.requests, evidence.responses).toBytes());
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        assertEquals(stamp, ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterSuccessor(
            path.toString(), file, holder, block, java.util.UUID.randomUUID().toString(),
            evidence.requests, evidence.responses));
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterFreeze(path.toString(),
            file, holder, block, uuid, 5000));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, uuid, 513));
        assertThrows(IOException.class, () -> state.issueInitialWriterGrant(decision.getTarget(),
            false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Committed decision does not install a DN successor or complete the old file.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      assertWriterSuccessorDecision(frozen, file, block, 0); // Native edit replay.
      fs = cluster.getFileSystem(0);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      assertWriterSuccessorDecision(frozen, file, block, 0); // Native image12 cold restart.
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      assertWriterSuccessorDecision(frozen, file, block, 1);
      var active = cluster.getNamesystem(1);
      long stamp = active.getBlockManager().getBlockIdManager().getGenerationStamp();
      long tx = active.getEditLog().getLastWrittenTxId();
      assertArrayEquals(frozen, active.prepareDatacenterAsyncWriterSuccessor(path.toString(), file,
          holder, block, attempt, evidence.requests, evidence.responses).toBytes());
      assertEquals(stamp, active.getBlockManager().getBlockIdManager().getGenerationStamp());
      assertEquals(tx, active.getEditLog().getLastWrittenTxId());
    }
  }

  private void assertWriterSuccessorDecision(byte[] expected, long file, ExtendedBlock block,
      int index) throws Exception {
    var ns = cluster.getNamesystem(index);
    var state = ns.getDatacenterAsyncNamespace();
    assertArrayEquals(expected, state.writerSuccessor(file, block).toBytes());
    assertEquals(1, state.allocations().size());
    assertTrue(state.records().isEmpty());
    var bytes = new java.io.ByteArrayOutputStream();
    state.saveImage(bytes, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    assertEquals(12, java.nio.ByteBuffer.wrap(bytes.toByteArray()).getInt(4));
  }

  private org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
      prepareWriterSuccessorThroughAsyncGate(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      String attempt, WriterEvidenceForTests evidence) throws Exception {
    long file = head.getSource().getFileId();
    var block = head.getSource().getAllocatedBlock();
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable old = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Writer successor async journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(() -> ns.prepareDatacenterAsyncWriterSuccessor(path.toString(),
          file, holder, block, attempt, evidence.requests, evidence.responses));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
          .writerSuccessor(file, block));
      release.countDown();
      var result = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
      return result;
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(old);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAuthenticatedWriterInspectionRpcChecksBytesAcrossHaAndDnRestart()
      throws Exception {
    writerFreezeForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/authenticated-writer-inspection");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      try {
        byte[] data = new byte[513];
        for (int n = 0; n < data.length; n++) {
          data[n] = (byte) (n * 23 + 1);
        }
        out.write(data);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        long file = inode.getId();
        var block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        String uuid = head.getSource().getPipelineIntent().getMembers().get(0).getDatanodeUuid();
        var selected = uuid.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var raw = selected.localBlockFile(block);
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, uuid, 513)); // No committed barrier yet.
        var barrier = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder, block,
            uuid, 5000);
        byte[] drained;
        var target = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            target, cluster.getConfiguration(0), 10000, false)) {
          drained = rpc.freezeDatacenterAsyncWriter(barrier.toBytes());
        }
        ns.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block, barrier,
            drained, 0);
        var request = ns.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, uuid, 513);
        byte[] response = callWriterInspection(ns, request);
        qualifyWriterRecoveryCut(ns, path, holder, head, request, response);
        var result = ns.verifyDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, request, response);
        assertEquals(513, result.getPhysicalLength());
        assertArrayEquals(java.security.MessageDigest.getInstance("SHA-256").digest(data),
            result.getContentDigest());
        assertFalse(ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            result.getReceipt(), DatacenterAsyncProof.Purpose.WRITER_INSPECTION_RECEIPT)
            .getClaims().getSync());
        var wrong = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
            .Request(request.getCommand(), barrier.getGrant());
        assertThrows(IOException.class, () -> callWriterInspection(ns, wrong));
        assertThrows(IOException.class, () -> ns.prepareDatacenterAsyncWriterInspection(
            path.toString(), file, "wrong-holder", block, uuid, 513));
        byte[] forged = response.clone();
        forged[56] ^= 1;
        assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, request, forged));
        var fresh = ns.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, uuid, 513);
        assertThrows(IOException.class, () -> ns.verifyDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, fresh, response));
        byte[] corrupt = data.clone();
        corrupt[0] ^= 1;
        try {
          java.nio.file.Files.write(raw, corrupt);
          assertThrows(IOException.class, () -> callWriterInspection(ns, request));
        } finally {
          java.nio.file.Files.write(raw, data);
        }
        cluster.rollEditLogAndTail(0);
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        var active = cluster.getNamesystem(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.verifyDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, request, response));
        assertThrows(IOException.class, () -> callWriterInspection(active, request));
        var current = active.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, uuid, 513);
        active.verifyDatacenterAsyncWriterInspection(path.toString(), file, holder, block, current,
            callWriterInspection(active, current));
        int index = -1;
        for (int n = 0; n < cluster.getDataNodes().size(); n++) {
          if (cluster.getDataNodes().get(n).getDatanodeUuid().equals(uuid)) {
            index = n;
          }
        }
        assertTrue(index >= 0);
        assertTrue(cluster.restartDataNode(index));
        cluster.waitActive(1);
        awaitStatusAuthority(active);
        assertThrows(IOException.class, () -> active.prepareDatacenterAsyncWriterInspection(
            path.toString(), file, holder, block, uuid, 513)); // Barrier has old DN boot.
        var reboot = active.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder,
            block, uuid, 5000);
        var rebootTarget = active.getBlockManager().getDatanodeManager().getDatanode(uuid);
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            rebootTarget, cluster.getConfiguration(1), 10000, false)) {
          byte[] receipt = rpc.freezeDatacenterAsyncWriter(reboot.toBytes());
          active.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block, reboot,
              receipt, 1);
        }
        var after = active.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, uuid, 513);
        var observed = active.verifyDatacenterAsyncWriterInspection(path.toString(), file, holder,
            block, after, callWriterInspection(active, after));
        assertArrayEquals(result.getContentDigest(), observed.getContentDigest());
        assertThrows(IOException.class, () -> callWriterInspection(active, current));
        assertTrue(active.getDatacenterAsyncNamespace().records().isEmpty());
        assertArrayEquals(head.toBytes(), active.getDatacenterAsyncNamespace()
            .writerRecovery(file, block).toBytes());
        assertArrayEquals(data, java.nio.file.Files.readAllBytes(raw));
        assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(head.getSource(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Inspection does not install a writable successor.
        }
      }
    }
  }

  private void qualifyWriterRecoveryCut(FSNamesystem ns, Path path, String holder,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request first,
      byte[] firstResponse) throws Exception {
    long file = head.getSource().getFileId();
    var block = head.getSource().getAllocatedBlock();
    var requests = new java.util.ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Request>();
    var responses = new java.util.ArrayList<byte[]>();
    requests.add(first);
    responses.add(firstResponse);
    for (var member : head.getSource().getPipelineIntent().getMembers().subList(1,
        head.getSource().getPipelineIntent().getMembers().size())) {
      var barrier = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder, block,
          member.getDatanodeUuid(), 5000);
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          target, cluster.getConfiguration(0), 10000, false)) {
        ns.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block, barrier,
            rpc.freezeDatacenterAsyncWriter(barrier.toBytes()), 0);
      }
      var request = ns.prepareDatacenterAsyncWriterInspection(path.toString(), file, holder, block,
          member.getDatanodeUuid(), 513);
      requests.add(request);
      responses.add(callWriterInspection(ns, request));
    }
    assertTrue(requests.size() > 1);
    assertEquals(513, ns.validateDatacenterAsyncWriterRecoveryCut(path.toString(), file, holder,
        block, requests, responses));
    assertThrows(IOException.class, () -> ns.validateDatacenterAsyncWriterRecoveryCut(
        path.toString(), file, holder, block, requests.subList(0, 1), responses.subList(0, 1)));
    var duplicates = new java.util.ArrayList<>(requests);
    duplicates.set(1, requests.get(0));
    var duplicateResponses = new java.util.ArrayList<>(responses);
    duplicateResponses.set(1, responses.get(0));
    assertThrows(IOException.class, () -> ns.validateDatacenterAsyncWriterRecoveryCut(
        path.toString(), file, holder, block, duplicates, duplicateResponses));
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(
        head.getSource().getPipelineIntent().getMembers().get(1).getDatanodeUuid());
    String rack = dn.getNetworkLocation();
    try {
      dn.setNetworkLocation("/changed-rack"); // Point-in-time topology guard, not cluster remap.
      assertThrows(IOException.class, () -> ns.validateDatacenterAsyncWriterRecoveryCut(
          path.toString(), file, holder, block, requests, responses));
    } finally {
      dn.setNetworkLocation(rack);
    }
  }

  private byte[] callWriterInspection(FSNamesystem ns,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request request)
      throws IOException {
    var target = ns.getBlockManager().getDatanodeManager().getDatanode(
        request.getCommand().getBarrier().getReceiver().getDatanodeUuid());
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, cluster.getConfiguration(0), 10000, false)) {
      return rpc.inspectDatacenterAsyncWriter(request.toBytes());
    }
  }

  @Test
  public void testWriterBarrierFactsCommitReplayImageAndHaWithoutNewWrite() throws Exception {
    writerFreezeForTest = true;
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-barrier-facts");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      long file;
      ExtendedBlock block;
      var expected = new java.util.ArrayList<byte[]>();
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request first = null;
      byte[] firstReceipt = null;
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        var head = ns.prepareDatacenterAsyncWriterRecovery(path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 513);
        for (var member : head.getSource().getPipelineIntent().getMembers()) {
          var request = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder, block,
              member.getDatanodeUuid(), 5000);
          var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
          byte[] receipt;
          try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
              dn, cluster.getConfiguration(0), 10000, false)) {
            receipt = rpc.freezeDatacenterAsyncWriter(request.toBytes());
          }
          if (first == null) {
            first = request;
            firstReceipt = receipt;
            recordWriterBarrierThroughAsyncGate(ns, path, file, holder, block, request, receipt);
          } else {
            ns.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block,
                request, receipt, 0);
          }
        }
        var facts = ns.getDatacenterAsyncNamespace().writerBarriers(file, block);
        assertEquals(head.getSource().getPipelineIntent().getMembers().size(), facts.size());
        var request = first;
        byte[] receipt = firstReceipt;
        long tx = ns.getEditLog().getLastWrittenTxId();
        assertThrows(IOException.class, () -> ns.recordDatacenterAsyncWriterBarrier(path.toString(),
            file, "wrong-holder", block, request, receipt, 0));
        assertArrayEquals(facts.get(0).toBytes(), ns.recordDatacenterAsyncWriterBarrier(
            path.toString(), file, holder, block, request, receipt, 0).toBytes());
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        assertThrows(IOException.class, () -> ns.recordDatacenterAsyncWriterBarrier(path.toString(),
            file, holder, block, request, receipt, 1)); // Same proof cannot pretend to refresh.
        var fresh = ns.prepareDatacenterAsyncWriterFreeze(path.toString(), file, holder, block,
            request.getCommand().getReceiver().getDatanodeUuid(), 5000);
        assertThrows(IOException.class, () -> ns.recordDatacenterAsyncWriterBarrier(path.toString(),
            file, holder, block, fresh, receipt, 0)); // Stale CAS.
        assertThrows(IOException.class, () -> ns.recordDatacenterAsyncWriterBarrier(path.toString(),
            file, holder, block, fresh, receipt, 1)); // Old receipt does not bind fresh nonce.
        var dn = ns.getBlockManager().getDatanodeManager().getDatanode(
            fresh.getCommand().getReceiver().getDatanodeUuid());
        try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
            dn, cluster.getConfiguration(0), 10000, false)) {
          firstReceipt = rpc.freezeDatacenterAsyncWriter(fresh.toBytes());
        }
        first = fresh;
        var updated = ns.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block,
            fresh, firstReceipt, 1);
        assertEquals(2, updated.getRevision());
        assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
        var codec = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterBarrier
            .fromBytes(updated.toBytes());
        assertArrayEquals(updated.toBytes(), codec.toBytes());
        byte[] trailing = java.util.Arrays.copyOf(updated.toBytes(), updated.toBytes().length + 1);
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncWriterBarrier.fromBytes(trailing));
        var event = DatacenterAsyncEditLogOp.writerBarrier(updated);
        var wire = new java.io.ByteArrayOutputStream();
        event.writeFields(new java.io.DataOutputStream(wire));
        assertEquals(19, wire.toByteArray()[0]);
        event.resetSubFields();
        assertTrue(event.writerBarrier() == null);
        for (var fact : ns.getDatacenterAsyncNamespace().writerBarriers(file, block)) {
          expected.add(fact.toBytes());
        }
        assertTrue(ns.getDatacenterAsyncNamespace().records().isEmpty());
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
            .issueInitialWriterGrant(head.getSource(), false, Time.now() + 30000));
      } finally {
        try {
          out.close();
        } catch (IOException expectedFailure) {
          // Historical barrier facts do not grant a successor or complete the old stream.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      assertWriterBarrierFacts(expected, file, block, 0); // Native edit replay.
      fs = cluster.getFileSystem(0);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      assertWriterBarrierFacts(expected, file, block, 0); // Image11, revision2 without rev1.
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      assertWriterBarrierFacts(expected, file, block, 1);
      var active = cluster.getNamesystem(1);
      var retry = active.recordDatacenterAsyncWriterBarrier(path.toString(), file, holder, block,
          first, firstReceipt, 1); // Historical exact retry accepts old epoch, not new authority.
      assertArrayEquals(expected.get(0), retry.toBytes());
    }
  }

  private void assertWriterBarrierFacts(java.util.List<byte[]> expected, long file,
      ExtendedBlock block, int index) throws Exception {
    var ns = cluster.getNamesystem(index);
    var facts = ns.getDatacenterAsyncNamespace().writerBarriers(file, block);
    assertEquals(expected.size(), facts.size());
    for (int n = 0; n < expected.size(); n++) {
      assertArrayEquals(expected.get(n), facts.get(n).toBytes());
    }
    var bytes = new java.io.ByteArrayOutputStream();
    ns.getDatacenterAsyncNamespace().saveImage(bytes, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    assertEquals(11, java.nio.ByteBuffer.wrap(bytes.toByteArray()).getInt(4));
  }

  private void recordWriterBarrierThroughAsyncGate(FSNamesystem ns, Path path, long file,
      String holder, ExtendedBlock block,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request request,
      byte[] receipt) throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    Runnable old = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("Writer barrier async journal gate timed out");
        }
      } catch (InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    try {
      var future = executor.submit(() -> ns.recordDatacenterAsyncWriterBarrier(path.toString(),
          file, holder, block, request, receipt, 0));
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(java.util.concurrent.TimeoutException.class,
          () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
      assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace()
          .writerBarriers(file, block));
      release.countDown();
      assertEquals(1, future.get(5, java.util.concurrent.TimeUnit.SECONDS).getRevision());
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(old);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  @Test
  public void testWriterRecoveryIntentPersistsReplayImageAndHaWithoutEnablingWrite()
      throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-recovery-head");
      String holder = fs.getClient().getClientName();
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      byte[] frozen;
      ExtendedBlock block;
      long file;
      String operation = java.util.UUID.randomUUID().toString();
      try {
        out.write(new byte[513]);
        out.hsync();
        var inode = ns.getFSDirectory().getINode(path.toString()).asFile();
        file = inode.getId();
        block = ns.getExtendedBlock(inode.getLastBlock());
        var state = ns.getDatacenterAsyncNamespace();
        long tx = ns.getEditLog().getLastWrittenTxId();
        var current = ns;
        var rpc = fs.getClient().getNamenode();
        assertThrows(IOException.class, () -> rpc.beginDatacenterAsyncWriterRecovery(
            path.toString(), file, "wrong-holder", block, operation, 513, 1025));
        assertThrows(IOException.class, () -> rpc.beginDatacenterAsyncWriterRecovery(
            path.toString(), file, holder, block, operation, 512, 1025));
        assertThrows(IOException.class, () -> rpc.beginDatacenterAsyncWriterRecovery(
            path.toString(), file, holder, block, operation, 513, 512));
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        rpc.beginDatacenterAsyncWriterRecovery(path.toString(), file, holder, block, operation,
            513, 1025); // Client bounds are intent, not evidence of 1025 physical bytes.
        var head = state.writerRecovery(file, block);
        assertEquals(tx + 1, ns.getEditLog().getLastWrittenTxId());
        assertTrue(ns.getEditLog().getSyncTxId() >= tx + 1);
        frozen = head.toBytes();
        assertEquals(513, head.getPrefix().toProto().getVisibleLength());
        assertEquals(513, head.getPrefix().toProto().getDurableLength());
        assertEquals(513, head.getAcknowledged());
        assertEquals(1025, head.getSent());
        var codec = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery
            .fromBytes(frozen);
        assertArrayEquals(frozen, codec.toBytes());
        byte[] trailing = java.util.Arrays.copyOf(frozen, frozen.length + 1);
        assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncWriterRecovery.fromBytes(trailing));
        var event = DatacenterAsyncEditLogOp.writerRecovery(head);
        var bytes = new java.io.ByteArrayOutputStream();
        event.writeFields(new java.io.DataOutputStream(bytes));
        assertEquals(18, bytes.toByteArray()[0]);
        var replay = new DatacenterAsyncEditLogOp();
        replay.readFields(new java.io.DataInputStream(new java.io.ByteArrayInputStream(
            bytes.toByteArray())), NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
        assertArrayEquals(frozen, replay.writerRecovery().toBytes());
        replay.resetSubFields();
        assertTrue(replay.writerRecovery() == null);
        tx = ns.getEditLog().getLastWrittenTxId();
        rpc.beginDatacenterAsyncWriterRecovery(path.toString(), file, holder, block, operation,
            513, 1025);
        assertArrayEquals(frozen, state.writerRecovery(file, block).toBytes());
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
        assertTrue(ns.getEditLog().getSyncTxId() >= tx);
        assertThrows(IOException.class, () -> rpc.beginDatacenterAsyncWriterRecovery(
            path.toString(), file, holder, block,
            java.util.UUID.randomUUID().toString(), 513, 1025));
        assertThrows(IOException.class, () -> rpc.beginDatacenterAsyncWriterRecovery(
            path.toString(), file, holder, block, operation, 513, 1026));
        assertThrows(IOException.class, () -> state.issueInitialWriterGrant(head.getSource(),
            false, Time.now() + 30000));
        var denied = assertThrows(IOException.class, () -> current.allocateDatacenterAsyncBlock(
            path.toString(), file, holder, null,
            head.getSource().getPipelineIntent().getChecksum()));
        assertTrue(denied.getMessage().contains("Writer recovery"));
        ns.writeLock(RwLockMode.GLOBAL);
        try {
          assertThrows(IOException.class, () -> state.replay(
              DatacenterAsyncEditLogOp.prefix(head.getPrefix()),
              NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION));
        } finally {
          ns.writeUnlock(RwLockMode.GLOBAL, "qualifyLateWriterPrefixReplay");
        }
        assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
      } finally {
        try {
          out.close();
        } catch (IOException expected) {
          // Frozen metadata does not grant a new seal or silently complete the old writer.
        }
      }
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      ns = cluster.getNamesystem(0);
      assertArrayEquals(frozen, ns.getDatacenterAsyncNamespace().writerRecovery(file, block)
          .toBytes()); // Native edit replay, before checkpoint.
      fs = cluster.getFileSystem(0);
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      ns = cluster.getNamesystem(0);
      assertArrayEquals(frozen, ns.getDatacenterAsyncNamespace().writerRecovery(file, block)
          .toBytes()); // New image10 survives actual NN restart.
      var image = new java.io.ByteArrayOutputStream();
      ns.readLock(RwLockMode.GLOBAL);
      try {
        ns.getDatacenterAsyncNamespace().saveImage(image,
            NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "qualifyWriterRecoveryImageVersion");
      }
      assertEquals(10, java.nio.ByteBuffer.wrap(image.toByteArray()).getInt(4));
      cluster.rollEditLogAndTail(0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      var loaded = active.getDatacenterAsyncNamespace().writerRecovery(file, block);
      assertArrayEquals(frozen, loaded.toBytes());
      long tx = active.getEditLog().getLastWrittenTxId();
      try (var former = cluster.getFileSystem(0); var promoted = cluster.getFileSystem(1)) {
        var standby = assertThrows(org.apache.hadoop.ipc.RemoteException.class,
            () -> former.getClient().getNamenode().beginDatacenterAsyncWriterRecovery(
                path.toString(), file, holder, block, operation, 513, 1025));
        assertEquals(org.apache.hadoop.ipc.StandbyException.class.getName(),
            standby.getClassName());
        promoted.getClient().getNamenode().beginDatacenterAsyncWriterRecovery(path.toString(),
            file, holder, block, operation, 513, 1025);
      }
      assertArrayEquals(frozen, active.getDatacenterAsyncNamespace().writerRecovery(file, block)
          .toBytes());
      assertEquals(tx, active.getEditLog().getLastWrittenTxId());
      assertThrows(IOException.class, () -> active.getDatacenterAsyncNamespace()
          .issueInitialWriterGrant(loaded.getSource(), false, Time.now() + 30000));
    }
  }

  @Test
  public void testWriterRecoveryIntentWaitsAsyncJournalAndHidesUncommittedHead() throws Exception {
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-recovery-journal-gate");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      var release = new java.util.concurrent.CountDownLatch(1);
      var entered = new java.util.concurrent.CountDownLatch(1);
      var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
      Runnable previous = null;
      try {
        out.write(new byte[513]);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
          entered.countDown();
          try {
            if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
              throw new AssertionError("Writer recovery journal gate timed out");
            }
          } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
          }
        });
        String operation = java.util.UUID.randomUUID().toString();
        var future = executor.submit(() -> {
          fs.getClient().getNamenode().beginDatacenterAsyncWriterRecovery(path.toString(),
              file.getId(), fs.getClient().getClientName(), block, operation, 513, 513);
          return null;
        });
        assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertThrows(java.util.concurrent.TimeoutException.class,
            () -> future.get(50, java.util.concurrent.TimeUnit.MILLISECONDS));
        assertThrows(IOException.class,
            () -> ns.getDatacenterAsyncNamespace().writerRecovery(file.getId(), block));
        release.countDown();
        future.get(5, java.util.concurrent.TimeUnit.SECONDS);
        var head = ns.getDatacenterAsyncNamespace().writerRecovery(file.getId(), block);
        assertEquals(operation, head.getOperationId());
        assertEquals(513, head.getAcknowledged());
        assertTrue(ns.getEditLog().getSyncTxId() >= ns.getEditLog().getLastWrittenTxId());
      } finally {
        release.countDown();
        if (previous != null) {
          DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
        }
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
        try {
          out.close();
        } catch (IOException expected) {
          // No successor WRITE protocol is enabled by the durable intent.
        }
      }
    }
  }

  @Test
  public void testWriterDrainFailureRemainsDiscoverableBeforeFirstFreeze() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/writer-drain-failed");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      AutoCloseable held = null;
      try {
        out.write(new byte[513]);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var intent = ns.getDatacenterAsyncNamespace().reservationForWriter(file.getId(), block)
            .getPipelineIntent();
        var selected = intent.getMembers().get(0).getDatanodeUuid()
            .equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var request = selected.activePacketRequest(block.getBlockId());
        held = selected.retainPacketWriter(block.getBlockId());
        try {
          out.close(); // Complete ordinary packet lifetime; held reference delays final release.
        } catch (IOException expected) {
          // Native close may race final resource teardown; the exact drain outcome is below.
        }
        org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
          try {
            return selected.packetWriterReferences(block.getBlockId()) == 1;
          } catch (IOException missing) {
            return false;
          }
        }, 10, 5000);
        try (var fault = selected.failWriterResourceRelease(block.getBlockId())) {
          assertThrows(IOException.class, held::close);
          held = null;
        }
        // No freeze existed when release failed. First freeze must still find the failure.
        var failed = assertThrows(IOException.class,
            () -> selected.freezePacketWriterLocally(intent, 5000));
        assertTrue(failed.getMessage().contains("resource release failed"));
        assertThrows(IOException.class, () -> selected.freezePacketWriterLocally(intent, 5000));
        var rejected = assertThrows(IOException.class,
            () -> selected.replayPacketAdmission(request));
        assertTrue(rejected.getMessage().contains("locally frozen"));
        assertEquals(513, java.nio.file.Files.size(selected.localBlockFile(block)));
      } finally {
        if (held != null) {
          held.close();
        }
        try {
          out.close();
        } catch (IOException expected) {
          // Cleanup never converts a failed drain into permission for new WRITE.
        }
      }
    }
  }

  @Test
  public void testSameEpochWriterFreezeWaitsActualReferencesAndRejectsOldAdmission()
      throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new Path("/same-epoch-freeze");
      var out = fs.create(path, false, 4096, (short) 3, 4096);
      AutoCloseable held = null;
      try {
        byte[] data = new byte[513];
        for (int n = 0; n < data.length; n++) {
          data[n] = (byte) (n * 13 + 1);
        }
        out.write(data);
        out.hflush();
        var file = ns.getFSDirectory().getINode(path.toString()).asFile();
        var block = ns.getExtendedBlock(file.getLastBlock());
        var reservation = ns.getDatacenterAsyncNamespace()
            .reservationForWriter(file.getId(), block);
        var intent = reservation.getPipelineIntent();
        String first = intent.getMembers().get(0).getDatanodeUuid();
        var selected = first.equals(peer.registration().getDatanodeUuid()) ? peer : other;
        var request = selected.activePacketRequest(block.getBlockId());
        long epoch = selected.managedEpoch();
        held = selected.retainPacketWriter(block.getBlockId());
        var timeout = assertThrows(IOException.class,
            () -> selected.freezePacketWriterLocally(intent, 30));
        assertTrue(timeout.getMessage().contains("has not drained"));
        assertEquals(epoch, selected.managedEpoch());
        // Disconnecting the writer can start a client recovery RPC and advance the journal.
        // The local freeze must preserve the current version and confirmed length.
        assertEquals(block.getGenerationStamp(), file.getLastBlock().getGenerationStamp());
        var denied = assertThrows(IOException.class,
            () -> selected.replayPacketAdmission(request));
        assertTrue(denied.getMessage().contains("locally frozen"));
        var foreign = DatacenterAsyncPipelineIntent.create(intent.getFileId(), intent.getCapacity(),
            intent.getAuthorityEpoch(), intent.getStreamId(),
            java.util.UUID.randomUUID().toString(),
            intent.getContractDigest(), intent.getReplication(), intent.getMembers(),
            intent.getChecksum());
        assertThrows(IOException.class, () -> selected.freezePacketWriterLocally(foreign, 30));
        held.close();
        held = null;
        selected.freezePacketWriterLocally(intent, 5000);
        selected.freezePacketWriterLocally(intent, 5000); // Exact local retry is idempotent.
        var stillDenied = assertThrows(IOException.class,
            () -> selected.replayPacketAdmission(request));
        assertTrue(stillDenied.getMessage().contains("locally frozen"));
        assertEquals(epoch, selected.managedEpoch());
        assertEquals(513, file.getLastBlock().getNumBytes());
        assertArrayEquals(data, java.nio.file.Files.readAllBytes(selected.localBlockFile(block)));
        // Another block can use the same DN and unchanged QJM epoch; no global freeze.
        var independent = new Path("/same-epoch-independent");
        try (var independentOut = fs.create(independent, false, 4096, (short) 3, 4096)) {
          independentOut.write(new byte[17]);
        }
        assertEquals(epoch, selected.managedEpoch());
        assertArrayEquals(new byte[17],
            org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, independent));
      } finally {
        if (held != null) {
          held.close();
        }
        try {
          out.close();
        } catch (IOException expected) {
          // This fixture leaves the remote freeze RPC disabled.
        }
      }
    }
  }

  @Test
  public void testAllocationAndFileCloseRetryOnlyAfterCommittedMetadataReply() throws Exception {
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      var ns = cluster.getNamesystem(0);
      awaitStatusAuthority(ns);
      var delegate = fs.getClient().getNamenode();
      class Replies implements java.lang.reflect.InvocationHandler, java.io.Closeable {
        private final java.util.Map<String, Integer> calls = new java.util.HashMap<>();
        public synchronized Object invoke(Object proxy, java.lang.reflect.Method method,
            Object[] args) throws Throwable {
          Object result;
          try {
            result = method.invoke(delegate, args);
          } catch (java.lang.reflect.InvocationTargetException failed) {
            throw failed.getCause();
          }
          String name = method.getName();
          if (name.equals("allocateDatacenterAsyncBlock")
              || name.equals("completeDatacenterAsyncFile")) {
            String key = name + args[0] + (args[3] == null ? "empty" : args[3].toString());
            int count = calls.merge(key, 1, Integer::sum);
            if (count == 1) {
              // The real NN already committed the operation. Drop only the first reply.
              throw new org.apache.hadoop.ipc.RemoteException(
                  org.apache.hadoop.ipc.RetriableException.class.getName(), "queued reply");
            }
          }
          return result;
        }
        public void close() {
          // Own this facade, never close the shared MiniDFS proxy.
        }
      }
      var replies = new Replies();
      var protocol = (org.apache.hadoop.hdfs.protocol.ClientProtocol)
          java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
              new Class<?>[]{org.apache.hadoop.hdfs.protocol.ClientProtocol.class}, replies);
      var conf = new Configuration(fs.getConf());
      conf.setBoolean("dfs.client.datacenter.async.enabled", true);
      byte[] data = new byte[4109];
      for (int n = 0; n < data.length; n++) {
        data[n] = (byte) (n * 23 + 1);
      }
      try (var client = new org.apache.hadoop.hdfs.DFSClient(null, protocol, conf, null)) {
        try (var out = client.create("/metadata-retry", false, (short) 3, 4096)) {
          out.write(data);
        }
        // Empty close uses the same bounded retry contract, without allocating a block.
        var empty = client.create("/metadata-empty", false, (short) 3, 4096);
        empty.close();
      }
      assertEquals(4, replies.calls.size()); // Two allocations, nonempty close, empty close.
      for (int count : replies.calls.values()) {
        assertEquals(2, count);
      }
      var file = ns.getFSDirectory().getINode("/metadata-retry").asFile();
      assertEquals(2, file.numBlocks());
      assertFalse(file.isUnderConstruction());
      assertFalse(ns.getFSDirectory().getINode("/metadata-empty").asFile().isUnderConstruction());
      assertEquals(0, ns.getFSDirectory().getINode("/metadata-empty").asFile().numBlocks());
      assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
          new Path("/metadata-retry")));
    }
  }

  @Test
  public void testCheckpointAuthorityRetriesWhileAnotherNativeEditIsQueued() throws Exception {
    asyncEditLoggingForTest = true;
    start(true, 3, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      awaitStatusAuthority(cluster.getNamesystem(0));
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0, 50, 10000);
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var path = new org.apache.hadoop.fs.Path("/checkpoint-queued-retry");
      try (var out = fs.create(path, false, 4096, (short) 3, 4096)) {
        out.write(new byte[513]);
        out.hflush();
        out.write(new byte[511]);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var threads = java.util.concurrent.Executors.newFixedThreadPool(2);
        var old = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
          entered.countDown();
          try {
            if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) {
              throw new AssertionError("Checkpoint retry journal gate timed out");
            }
          } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
          }
        });
        try {
          var queued = threads.submit(() -> {
            try (var second = fs.create(new org.apache.hadoop.fs.Path("/queued-other-file"),
                false, 4096, (short) 3, 4096)) {
              second.write(new byte[17]);
            }
            return null;
          });
          assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
          var refusal = assertThrows(org.apache.hadoop.ipc.RetriableException.class,
              () -> cluster.getNamesystem(0).getDatacenterAsyncNamespace().records());
          assertTrue(refusal.getMessage().contains("not yet synced"));
          var flushing = threads.submit(() -> {
            out.hflush();
            return null;
          });
          assertThrows(java.util.concurrent.TimeoutException.class,
              () -> flushing.get(200, java.util.concurrent.TimeUnit.MILLISECONDS),
              "Client must retry pending-sync, never fail the stream or admit unsynced authority");
          release.countDown();
          queued.get(15, java.util.concurrent.TimeUnit.SECONDS);
          flushing.get(15, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
          release.countDown();
          DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(old);
          threads.shutdownNow();
        }
      }
      assertEquals(1024, fs.getFileStatus(path).getLen());
      assertArrayEquals(new byte[1024],
          org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
    }
  }

  @Test
  public void testTwoDatacenterAsyncWorkload() throws Exception {
    assertDatacenterWorkload(2);
  }

  @Test
  public void testThreeDatacenterAsyncWorkload() throws Exception {
    assertDatacenterWorkload(3);
  }

  @Test
  public void testThreeDatacenterRf3WorkloadAndStandbyReplay() throws Exception {
    primaryCopiesForTest = 1;
    threeNameNodesForTest = true;
    assertDatacenterWorkload(3);
    cluster.rollEditLogAndTail(0);
    for (int i = 1; i < 3; i++) {
      var standby = cluster.getNamesystem(i);
      standby.getEditLogTailer().doTailEdits();
      assertTrue(allWorkloadCopiesDelivered(standby.getDatacenterAsyncNamespace(), 3));
    }
  }

  private static final int WORKLOAD_FILES = 6;
  private static final int WORKLOAD_BLOCK = 128 * 1024;
  private static final int WORKLOAD_BYTES = 2 * WORKLOAD_BLOCK;

  private void assertDatacenterWorkload(int sites) throws Exception {
    threeDatacentersForTest = sites == 3;
    short rf = (short) (primaryCopiesForTest + sites - 1);
    start(true, sites + 1, true, 8192, false, true, false, primaryCopiesForTest);
    activateNativePool();
    try (var primary = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var second = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool);
        var third = sites == 3 ? DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(3), pool) : null) {
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> primary.managedEpoch() > 0
          && second.managedEpoch() > 0 && (third == null || third.managedEpoch() > 0), 50, 15000);
      // The control uses the same DC policy, RF, hardware and workload.
      runDatacenterWorkload(sites, rf, false);
      runDatacenterWorkload(sites, rf, true);
    }
  }

  private void runDatacenterWorkload(int sites, short rf, boolean async) throws Exception {
    var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
    var ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", async);
    List<Path> paths = new java.util.ArrayList<>();
    List<byte[]> payloads = new java.util.ArrayList<>();
    for (int i = 0; i < WORKLOAD_FILES; i++) {
      paths.add(new Path("/point7-" + (async ? "async-" : "sync-") + i));
      byte[] payload = new byte[WORKLOAD_BYTES];
      new java.util.Random(100 + i).nextBytes(payload);
      payloads.add(payload);
    }
    var workers = java.util.concurrent.Executors.newFixedThreadPool(3);
    try {
      long start = System.nanoTime();
      List<java.util.concurrent.Future<List<Long>>> writes = new java.util.ArrayList<>();
      for (int i = 0; i < paths.size(); i++) {
        Path path = paths.get(i);
        byte[] bytes = payloads.get(i);
        writes.add(workers.submit(() -> workloadWrite(path, bytes, rf)));
      }
      var results = new java.util.LinkedHashMap<String, Object>();
      results.put("datacenters", sites);
      results.put("replication", rf);
      results.put("nameNodes", threeNameNodesForTest ? 3 : 2);
      results.put("primaryCopies", primaryCopiesForTest);
      results.put("async", async);
      results.put("writers", 3);
      results.put("bytes", (long) WORKLOAD_BYTES * WORKLOAD_FILES);
      results.put("writeSamplesNs", workloadResults(writes));
      results.put("writeElapsedNs", System.nanoTime() - start);
      if (async) {
        org.apache.hadoop.test.GenericTestUtils.waitFor(
            () -> allWorkloadCopiesDelivered(state, sites), 25, 45000);
      }
      results.put("settledElapsedNs", System.nanoTime() - start);
      cluster.triggerBlockReports();
      for (Path path : paths) {
        assertWorkloadPlacement(path, sites, rf);
      }
      start = System.nanoTime();
      List<java.util.concurrent.Future<List<Long>>> reads = new java.util.ArrayList<>();
      for (int i = 0; i < paths.size(); i++) {
        Path path = paths.get(i);
        byte[] expected = payloads.get(i);
        reads.add(workers.submit(() -> {
          long begin = System.nanoTime();
          assertArrayEquals(expected, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs, path));
          return List.of(System.nanoTime() - begin);
        }));
      }
      results.put("readSamplesNs", workloadResults(reads));
      results.put("readElapsedNs", System.nanoTime() - start);
      results.put("remoteReplicaPayloadBytes",
          (long) (sites - 1) * WORKLOAD_FILES * WORKLOAD_BYTES);
      captureWorkloadMetrics(results, mapper, sites, async);
      System.out.println("POINT7_WORKLOAD=" + mapper.writeValueAsString(results));
    } finally {
      workers.shutdownNow();
    }
  }

  private List<Long> workloadWrite(Path path, byte[] bytes, short rf) throws IOException {
    long started = System.nanoTime();
    long flush;
    long sync;
    try (var out = fs.create(path, false, 4096, rf, WORKLOAD_BLOCK)) {
      out.write(bytes, 0, 16 * 1024);
      long beforeFlush = System.nanoTime();
      out.hflush();
      flush = System.nanoTime() - beforeFlush;
      out.write(bytes, 16 * 1024, bytes.length - 16 * 1024);
      long beforeSync = System.nanoTime();
      out.hsync();
      sync = System.nanoTime() - beforeSync;
    }
    return List.of(System.nanoTime() - started, flush, sync);
  }

  private static List<List<Long>> workloadResults(
      List<java.util.concurrent.Future<List<Long>>> values) throws Exception {
    List<List<Long>> results = new java.util.ArrayList<>();
    for (var value : values) {
      results.add(value.get(45, java.util.concurrent.TimeUnit.SECONDS));
    }
    return results;
  }

  private boolean allWorkloadCopiesDelivered(DatacenterAsyncNamespace state, int sites) {
    try {
      var records = state.records();
      if (records.size() != 2 * WORKLOAD_FILES) {
        return false;
      }
      for (var record : records) {
        if (FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes())
            .getDeliveredCount() != sites - 1) {
          return false;
        }
      }
      return state.preparedDeliveries().isEmpty();
    } catch (IOException committing) {
      return false;
    }
  }

  private void assertWorkloadPlacement(Path path, int sites, short rf) throws IOException {
    var blocks = fs.getClient().getLocatedBlocks(path.toString(), 0).getLocatedBlocks();
    assertEquals(2, blocks.size());
    for (var block : blocks) {
      assertEquals(rf, block.getLocations().length);
      var racks = java.util.Arrays.stream(block.getLocations())
          .map(org.apache.hadoop.hdfs.protocol.DatanodeInfo::getNetworkLocation)
          .collect(java.util.stream.Collectors.toSet());
      assertTrue(racks.contains("/rack3"));
      assertEquals(sites == 3, racks.contains("/rack4"));
      assertEquals(primaryCopiesForTest,
          racks.stream().filter(rack -> rack.equals("/rack1") || rack.equals("/rack2")).count());
    }
  }

  private void captureWorkloadMetrics(Map<String, Object> output,
      com.fasterxml.jackson.databind.ObjectMapper mapper, int sites, boolean async)
      throws IOException {
    var status = mapper.readTree(cluster.getNamesystem(0).collectDatacenterAsyncDelivery());
    assertTrue(status.get("committed").asBoolean());
    assertEquals(0, status.get("preparedAttempts").asInt());
    output.put("nameNodeDelivery", status);
    long inboundPayload = 0;
    long inboundFrames = 0;
    long outboundFrames = 0;
    for (var dn : cluster.getDataNodes()) {
      var received = mapper.readTree(dn.getDatacenterAsyncIncomingResources());
      var sent = mapper.readTree(dn.getDatacenterAsyncDeliveryResources());
      inboundPayload += received.get("appendedPayloadBytes").asLong();
      inboundFrames += received.get("appendedFrameEquivalentBytes").asLong();
      outboundFrames += sent.get("completedFrameBytes").asLong();
    }
    assertEquals(async ? (long) (sites - 1) * WORKLOAD_FILES * WORKLOAD_BYTES : 0,
        inboundPayload);
    assertEquals(outboundFrames, inboundFrames);
    output.put("remoteAsyncPayloadBytes", inboundPayload);
    output.put("remoteAsyncFrameBytes", inboundFrames);
  }

  @Test
  public void testAutomaticSealedDeliveryFromNativeSources() throws Exception {
    boundedDeliveryForTest = true;
    start(true, 3, true, 8192, false, true);
    activateNativePool();
    try (var other = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
        cluster.getDataNodes().get(1), pool);
        var remote = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(
            cluster.getDataNodes().get(2), pool)) {
      cluster.triggerHeartbeats();
      var state = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      fs.getConf().setBoolean("dfs.client.datacenter.async.enabled", true);
      var checksum = org.apache.hadoop.util.DataChecksum.newDataChecksum(
          org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512);
      byte[] data = new byte[8209];
      for (int i = 0; i < data.length; i++) {
        data[i] = (byte) (17 * i + 3);
      }
      String path = "/automatic-delivery";
      // Both local sources and the remote receiver are real activated native services.
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> other.managedEpoch() > 0
          && remote.managedEpoch() > 0, 50, 10000);
      try (var out = fs.create(new org.apache.hadoop.fs.Path(path), false, 4096, (short) 3, 4096)) {
        out.write(data);
      }
      var inode = cluster.getNamesystem(0).getFSDirectory().getINode(path).asFile();
      assertEquals(3, inode.numBlocks());
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          var records = state.records();
          if (records.size() != 3) {
            return false;
          }
          for (var record : records) {
            if (FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes())
                .getDeliveredCount() != 1) {
              return false;
            }
          }
          return true;
        } catch (IOException transientState) {
          return false;
        }
      }, 50, 30000);
      assertTrue(state.preparedDeliveries().isEmpty());
      java.nio.file.Path stagingRoot = remote.localBlockFile(
          cluster.getNamesystem(0).getExtendedBlock(inode.getLastBlock()));
      while (stagingRoot != null && !java.nio.file.Files.isDirectory(
          stagingRoot.resolve("datacenter-async"))) {
        stagingRoot = stagingRoot.getParent();
      }
      assertTrue(stagingRoot != null);
      try (var attempts = java.nio.file.Files.list(
          stagingRoot.resolve("datacenter-async/delivery-staging"))) {
        var retained = attempts.collect(java.util.stream.Collectors.toList());
        assertEquals(3, retained.size());
        for (var attempt : retained) {
          assertReleasedStagingPayload(attempt);
        }
      }
      var metrics = new com.fasterxml.jackson.databind.ObjectMapper().readTree(
          cluster.getNamesystem(0).collectDatacenterAsyncDelivery());
      assertTrue(metrics.get("committed").asBoolean());
      assertEquals(0, metrics.get("preparedAttempts").asInt());
      assertEquals(1, metrics.get("scanLimitPerKind").asInt());
      assertEquals(16384, metrics.get("admissionBytesPerSecond").asLong());
      assertTrue(metrics.get("admittedLogicalBytes").asLong() >= data.length);
      assertDeliveryTransportMetrics(data.length);
      var beans = java.lang.management.ManagementFactory.getPlatformMBeanServer();
      var names = beans.queryNames(new javax.management.ObjectName(
          "Hadoop:service=NameNode,name=NameNodeInfo*"), null);
      assertFalse(names.isEmpty());
      for (var name : names) {
        assertTrue(((String) beans.getAttribute(name, "DatacenterAsyncDelivery"))
            .contains("preparedAttempts"));
      }

      int offset = 0;
      for (var nativeBlock : inode.getBlocks()) {
        var block = cluster.getNamesystem(0).getExtendedBlock(nativeBlock);
        byte[] actual = java.nio.file.Files.readAllBytes(remote.localBlockFile(block));
        assertArrayEquals(java.util.Arrays.copyOfRange(data, offset, offset + actual.length),
            actual);
        assertEquals(actual.length, remote.localState(block).getDurablePrefix());
        offset += actual.length;
      }
      assertEquals(data.length, offset);
      cluster.stopDataNode(1);
      cluster.stopDataNode(0);
      cluster.triggerBlockReports();
      assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
          new org.apache.hadoop.fs.Path(path)));
      cluster.transitionToStandby(0); // Stop must not join under HAState's outer NN lock.
      cluster.transitionToActive(1);
      var active = cluster.getNamesystem(1);
      long epoch = active.getEditLog().getActiveQJMWriterEpoch();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          var records = active.getDatacenterAsyncNamespace().records();
          if (records.size() != 3) {
            return false;
          }
          for (var record : records) {
            var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
            if (value.getDeliveredCount() != 1 || value.getDelivered(0).getGrantEpoch() != epoch) {
              return false;
            }
          }
          return true; // Refresh existing remote copies without either primary source DN.
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 20000);
      assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(
          cluster.getFileSystem(1), new org.apache.hadoop.fs.Path(path)));
    }
  }

  private int deliveredCount(DatacenterAsyncNamespace state, long file) throws IOException {
    var record = state.records().stream().filter(r -> r.getIdentity().getFileId() == file)
        .findFirst().get();
    return FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes())
        .getDeliveredCount();
  }

  private void verifyPublishedDeliveryPersistence(long file, String path, byte[] data,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt attempt,
      byte[] receipt) throws Exception {
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertEquals(1, deliveredCount(cluster.getNamesystem(1).getDatacenterAsyncNamespace(), file));
    assertTrue(cluster.restartDataNode(2));
    cluster.waitActive(0);
    try (var recovered = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
        cluster.getDataNodes().get(2), pool)) {
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(recovered.localBlockFile(
          attempt.getBlock())));
      assertTrue(recovered.localState(attempt.getBlock()).isFinalized());
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
      fs.saveNamespace();
      fs.setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
      fs.close();
      fs = null;
      cluster.restartNameNode(0);
      cluster.transitionToActive(0);
      var loaded = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
      assertEquals(1, deliveredCount(loaded, file));
      assertThrows(IOException.class, () -> loaded.commitDeliveredSeal(attempt, receipt));
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        try {
          long epoch = cluster.getNamesystem(0).getEditLog().getActiveQJMWriterEpoch();
          for (var node : cluster.getDataNodes()) {
            loaded.installedFreshWriterBoot(node.getDatanodeUuid(), epoch);
          }
          return true;
        } catch (IOException notReady) {
          return false;
        }
      }, 50, 15000);
      String uuid = attempt.getTargetIntent().getMembers().get(0).getDatanodeUuid();
      String storage = attempt.getTargetIntent().getMembers().get(0).getStorageId();
      var before = java.nio.file.Files.readAttributes(recovered.localBlockFile(attempt.getBlock()),
          java.nio.file.attribute.BasicFileAttributes.class);
      var replacement = loaded.prepareDelivery(file, attempt.getBlock(), uuid, storage);
      assertTrue(replacement.getAuthorityEpoch() > attempt.getAuthorityEpoch());
      assertFalse(java.util.Arrays.equals(attempt.toBytes(), replacement.toBytes()));
      assertThrows(IOException.class, () -> loaded.commitDeliveredSeal(attempt, receipt));
      loaded.dispatchSealedDelivery(replacement, cluster.getConfiguration(0));
      var after = java.nio.file.Files.readAttributes(recovered.localBlockFile(attempt.getBlock()),
          java.nio.file.attribute.BasicFileAttributes.class);
      assertEquals(before.fileKey(), after.fileKey());
      assertEquals(before.lastModifiedTime(), after.lastModifiedTime());
      assertEquals(1, deliveredCount(loaded, file));
      cluster.rollEditLogAndTail(0);
      cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
      assertTrue(cluster.getNamesystem(1).getDatacenterAsyncNamespace().preparedDeliveries()
          .stream().noneMatch(a -> java.util.Arrays.equals(a.toBytes(), replacement.toBytes())));
      cluster.stopDataNode(1);
      cluster.stopDataNode(0);
      cluster.triggerBlockReports();
      cluster.triggerHeartbeats();
      fs = cluster.getFileSystem(0);
      assertArrayEquals(data, org.apache.hadoop.hdfs.DFSTestUtil.readFileBuffer(fs,
          new org.apache.hadoop.fs.Path(path)));
    }
  }

  private java.net.Socket deliverySocket(org.apache.hadoop.hdfs.protocol.DatanodeInfo target,
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest request)
      throws IOException {
    var socket = new java.net.Socket();
    try {
      org.apache.hadoop.net.NetUtils.connect(socket, org.apache.hadoop.net.NetUtils
          .createSocketAddr(target.getXferAddr()), 5000);
      socket.setSoTimeout(10000);
      new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(
          new DataOutputStream(socket.getOutputStream())).stageDatacenterAsyncDelivery(request);
      return socket;
    } catch (IOException failure) {
      socket.close();
      throw failure;
    }
  }

  private void verifyDeliveryWireAdmission(org.apache.hadoop.hdfs.protocol.DatanodeInfo target,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt attempt,
      byte[] grant, byte[] data, org.apache.hadoop.util.DataChecksum checksum,
      java.nio.file.Path directory) throws Exception {
    var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
    var token = keys.generateDatacenterAsyncTransportToken("delivery-test",
        attempt.getTargetIntent(), Time.now() + 30000);
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest
        .create(attempt.getTargetIntent(), token, grant);
    byte[] password = token.getPassword().clone();
    password[0] ^= 1;
    var forged = new org.apache.hadoop.security.token.Token<
        org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier>(token.getIdentifier(),
            password,
        token.getKind(), token.getService());
    var bad = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest.create(
        attempt.getTargetIntent(), forged, grant);
    try (var socket = deliverySocket(target, bad)) {
      assertEquals(-1, socket.getInputStream().read());
    }
    assertFalse(java.nio.file.Files.exists(directory));
    // Oversized length is rejected before payload allocation; all private state is released.
    try (var socket = deliverySocket(target, request)) {
      var in = new java.io.DataInputStream(socket.getInputStream());
      var out = new java.io.DataOutputStream(socket.getOutputStream());
      assertEquals(1, in.readUnsignedByte());
      out.writeInt(Integer.MAX_VALUE);
      out.flush();
      assertEquals(-1, in.read());
    }
    assertFalse(java.nio.file.Files.exists(directory));
    // Correct size with invalid packet CRC is rejected by the actual receiver.
    try (var socket = deliverySocket(target, request)) {
      var in = new java.io.DataInputStream(socket.getInputStream());
      var out = new java.io.DataOutputStream(socket.getOutputStream());
      assertEquals(1, in.readUnsignedByte());
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest.writeChunk(
          out, 0, data, new byte[8]);
      assertEquals(-1, in.read());
    }
    assertFalse(java.nio.file.Files.exists(directory));
    // Disconnect after one complete chunk: retry may reuse the attempt only after cleanup.
    try (var socket = deliverySocket(target, request)) {
      assertEquals(1, socket.getInputStream().read());
      byte[] head = java.util.Arrays.copyOf(data, 512);
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest.writeChunk(
          new java.io.DataOutputStream(socket.getOutputStream()), 0, head,
          deliveryChecksums(checksum, head));
    }
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> !java.nio.file.Files.exists(directory),
        20, 5000);
    try (var socket = deliverySocket(target, request)) {
      var in = new java.io.DataInputStream(socket.getInputStream());
      var out = new java.io.DataOutputStream(socket.getOutputStream());
      assertEquals(1, in.readUnsignedByte());
      byte[] head = java.util.Arrays.copyOf(data, 512);
      byte[] tail = java.util.Arrays.copyOfRange(data, 512, data.length);
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest.writeChunk(
          out, 0, head, deliveryChecksums(checksum, head));
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest.writeChunk(
          out, 512, tail, deliveryChecksums(checksum, tail));
      out.writeInt(0);
      out.flush();
      assertArrayEquals(attempt.getDigest(), org.apache.hadoop.hdfs.protocol.datatransfer
          .DatacenterAsyncDeliveryRequest.readVerifiedDigest(in));
    }
  }

  private void verifyDeliveryWireEpochDrain(String target, String storage,
      DatacenterAsyncAuthorityTestPeer remote, org.apache.hadoop.util.DataChecksum checksum,
      byte[] data) throws Exception {
    String path = "/delivery-epoch-drain";
    try (var out = fs.getClient().createDatacenterAsyncFile(path,
        new org.apache.hadoop.fs.permission.FsPermission((short) 0600), (short) 3, 4096,
        checksum)) {
      out.write(data);
    }
    var ns = cluster.getNamesystem(0);
    var file = ns.getFSDirectory().getINode(path).asFile();
    var state = ns.getDatacenterAsyncNamespace();
    var attempt = state.prepareDelivery(file.getId(), ns.getExtendedBlock(file.getLastBlock()),
        target, storage);
    var grant = state.issueDeliveryStageGrant(attempt, Time.now() + 30000);
    var token = ns.getBlockManager().getBlockTokenSecretManager()
        .generateDatacenterAsyncTransportToken("delivery-drain", attempt.getTargetIntent(),
            Time.now() + 30000);
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest
        .create(attempt.getTargetIntent(), token, grant);
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(target);
    try (var socket = deliverySocket(dn, request)) {
      assertEquals(1, socket.getInputStream().read());
      long old = remote.managedEpoch();
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      cluster.triggerHeartbeats();
      // Receiver is blocked on a chunk header. Installing new authority must wake it,
      // release the counted mutation and finish drain before the new epoch opens.
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> remote.managedEpoch() > old,
          50, 15000);
      assertEquals(-1, socket.getInputStream().read());
      assertThrows(IOException.class, () -> remote.openDeliveryStage(attempt.getTargetIntent(),
          grant));
    }
  }

  private byte[] deliveryChecksums(org.apache.hadoop.util.DataChecksum checksum, byte[] data) {
    byte[] sums = new byte[((data.length - 1) / checksum.getBytesPerChecksum() + 1) * 4];
    checksum.calculateChunkedSums(data, 0, data.length, sums, 0);
    return sums;
  }

  private void assertAsyncStreamFailureCannotUseLegacyRecovery(FSNamesystem ns,
      org.apache.hadoop.fs.permission.PermissionStatus permission,
      org.apache.hadoop.util.DataChecksum checksum) throws Exception {
    String path = "/async-stream-failed-data-ack";
    String holder = fs.getClient().getClientName();
    var stat = ns.startDatacenterAsyncFile(path, permission, holder, "127.0.0.1",
        EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE), true, (short) 3, 4096,
        org.apache.hadoop.crypto.CryptoProtocolVersion.supported(), null, null, false);
    var allocation = ns.allocateDatacenterAsyncBlock(path, stat.getFileId(), holder, checksum);
    var original = allocation.located().getBlock();
    var injector = org.apache.hadoop.hdfs.DFSClientFaultInjector.get();
    var dnInjector = org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    var recoveryAttempted = new java.util.concurrent.atomic.AtomicBoolean();
    var out = fs.getClient().continueDatacenterAsyncFile(path, stat, checksum, allocation.located(),
        allocation.reserved().getPipelineIntent().toBytes(), allocation.grant());
    try {
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
          new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
            @Override
            public void delaySendingAckToUpstream(String upstream) throws IOException {
              throw new IOException("Test loss of data acknowledgment");
            }
          });
      org.apache.hadoop.hdfs.DFSClientFaultInjector.set(
          new org.apache.hadoop.hdfs.DFSClientFaultInjector() {
            @Override
            public void beforeDatacenterAsyncWriterRecovery() throws IOException {
              recoveryAttempted.set(true);
              throw new IOException("Test failure before native async recovery");
            }
          });
      out.write(new byte[513]);
      assertThrows(IOException.class, out::hflush);
      assertTrue(recoveryAttempted.get(), "The client must attempt native async recovery");
      var stored = ns.getBlockManager().getStoredBlock(original.getLocalBlock());
      assertEquals(original.getGenerationStamp(), stored.getGenerationStamp());
      assertFalse(stored.isComplete());
      assertTrue(ns.getFSDirectory().getInode(stat.getFileId()).asFile().isUnderConstruction());
      assertEquals(1, ns.getDatacenterAsyncNamespace().records().size(),
          "failed output must not add a successful seal to the preceding completed file");
    } finally {
      org.apache.hadoop.hdfs.DFSClientFaultInjector.set(injector);
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(dnInjector);
      try {
        out.close();
      } catch (IOException expectedFailure) {
        // This test deliberately leaves the failed writer for the future aware recovery path.
      }
    }
  }

  private void assertAsyncCloseUnauthorized(String path, long file, String holder,
      ExtendedBlock version) throws Exception {
    var stranger = org.apache.hadoop.security.UserGroupInformation.createRemoteUser("not-owner");
    try (var client = stranger.doAs(
        (java.security.PrivilegedExceptionAction<org.apache.hadoop.hdfs.DFSClient>) () ->
            new org.apache.hadoop.hdfs.DFSClient(fs.getUri(), fs.getConf()))) {
      assertThrows(IOException.class, () -> client.getNamenode()
          .completeDatacenterAsyncFile(path, file, holder, version));
    }
  }

  private void assertNativeClosedFileReadable(String path, byte[] expected) throws Exception {
    cluster.triggerBlockReports();
    try (var input = fs.open(new org.apache.hadoop.fs.Path(path))) {
      byte[] actual = new byte[expected.length];
      input.readFully(actual);
      assertArrayEquals(expected, actual);
      assertEquals(-1, input.read());
    }
  }

  private void sendNativeQualificationPacket(java.io.DataOutputStream out,
      java.io.DataInputStream in, org.apache.hadoop.util.DataChecksum checksum, long offset,
      long sequence, byte[] bytes, boolean last) throws IOException {
    writeNativeQualificationPacket(out, checksum, offset, sequence, bytes, last);
    var ack = new org.apache.hadoop.hdfs.protocol.datatransfer.PipelineAck();
    ack.readFields(in);
    assertTrue(ack.isSuccess());
    assertEquals(2, ack.getNumOfReplies());
    assertEquals(sequence, ack.getSeqno());
  }

  private void writeNativeQualificationPacket(java.io.DataOutputStream out,
      org.apache.hadoop.util.DataChecksum checksum, long offset, long sequence, byte[] bytes,
      boolean last) throws IOException {
    byte[] crc = new byte[checksum.getChecksumSize(bytes.length)];
    checksum.calculateChunkedSums(bytes, 0, bytes.length, crc, 0);
    new org.apache.hadoop.hdfs.protocol.datatransfer.PacketHeader(4 + crc.length + bytes.length,
        offset, sequence, last, bytes.length, false).write(out);
    out.write(crc);
    out.write(bytes);
    out.flush();
  }

  private byte[] checkpointOverWire(org.apache.hadoop.hdfs.protocol.DatanodeInfo node,
      ExtendedBlock prefix, org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs
          .security.token.block.BlockTokenIdentifier> token, byte[] grant, String storage,
      boolean sync, String boundary) throws Exception {
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncPrefixRequest.create(
        prefix, token, grant, node.getDatanodeUuid(), storage, sync, boundary);
    var encoded = new java.io.ByteArrayOutputStream();
    request.writeDelimitedTo(encoded);
    var oversized = new java.io.ByteArrayOutputStream();
    var size = org.apache.hadoop.thirdparty.protobuf.CodedOutputStream.newInstance(oversized);
    size.writeUInt32NoTag(org.apache.hadoop.hdfs.protocol.datatransfer
        .DatacenterAsyncPrefixRequest.MAX_BYTES + 1);
    size.flush();
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.protocol.datatransfer
        .DatacenterAsyncPrefixRequest.readDelimitedFrom(new java.io.DataInputStream(
            new java.io.ByteArrayInputStream(oversized.toByteArray()))));
    byte[] truncated = java.util.Arrays.copyOf(encoded.toByteArray(), encoded.size() - 1);
    assertThrows(IOException.class, () -> org.apache.hadoop.hdfs.protocol.datatransfer
        .DatacenterAsyncPrefixRequest.readDelimitedFrom(new java.io.DataInputStream(
            new java.io.ByteArrayInputStream(truncated))));
    return fs.getClient().checkpointDatacenterAsyncPrefix(node, request);
  }

  private boolean rejectedPacketLease(DatacenterAsyncAuthorityTestPeer owner) {
    try {
      owner.requireMutation();
      return false;
    } catch (IOException draining) {
      return true;
    }
  }

  @Test
  public void testBoundNativeFinalizedReceiptRetainsIntentAndRefusesAnotherAttempt()
      throws Exception {
    start();
    activateNativePool();
    Path path = new Path("/bound-finalized-fixture");
    byte[] data = new byte[513];
    java.util.Arrays.fill(data, (byte) 21);
    try (var out = fs.create(path, true, 4096, (short) 1, 4096)) {
      out.write(data);
    }
    var block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 4096)
        .get(0).getBlock());
    var claim = DatacenterAsyncProof.fromBytes(grant(path, block, true)).getClaims();
    var target = claim.getTargets().get(0);
    var member = new DatacenterAsyncPipelineIntent.Member(
        target.getDatanodeUuid(), target.getStorageId(), peer.bootId(), "/default-rack", "dc1");
    var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        claim.getFileId(), claim.getBlock(), peer.epoch(), claim.getOperation(),
        java.util.UUID.randomUUID().toString(), claim.getContractDigest(), 1,
        Collections.singletonList(member), org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
    byte[] bound = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeAttemptGrant(intent,
        true), Time.now() + 30000);
    var fixture = peer.replicaFixture(bound, block);
    fixture.protect(513, MessageDigest.getInstance("SHA-256").digest(data), true);
    try (var client = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        peer.registration(), cluster.getDataNodes().get(0).getConf(), 5000, false)) {
      byte[] receipt = client.requestDatacenterAsyncReceipt(block, bound, true, Time.now() + 30000,
          1);
      var verified = keys.verifyDatacenterAsyncProof(receipt, DatacenterAsyncProof.Purpose
          .BOUND_FINALIZED_RECEIPT);
      verified.requirePipelineIntent(intent);
      verified.requireObservationNonce(cluster.getNamesystem(0).getDatacenterAsyncNamespace()
          .installedDatanodeObservation(target.getDatanodeUuid(), peer.epoch()));
      assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data),
          verified.getClaims().getContentDigest());
      String oldObservation = peer.observationNonce();
      long sameEpoch = peer.epoch();
      peer.reRegisterActiveActor();
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(
          () -> !oldObservation.equals(peer.observationNonce()), 20, 10000);
      assertEquals(sameEpoch, peer.epoch());
      String currentObservation = cluster.getNamesystem(0).getDatacenterAsyncNamespace()
          .installedDatanodeObservation(target.getDatanodeUuid(), sameEpoch);
      assertThrows(IOException.class, () -> verified.requireObservationNonce(currentObservation),
          "Same-epoch re-registration must invalidate a previous physical observation");
      byte[] freshReceipt = client.requestDatacenterAsyncReceipt(block, bound, true,
          Time.now() + 30000, 1);
      keys.verifyDatacenterAsyncProof(freshReceipt,
          DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT)
          .requireObservationNonce(currentObservation);
      var other = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
          claim.getFileId(), claim.getBlock(), peer.epoch(), claim.getOperation(),
          java.util.UUID.randomUUID().toString(), claim.getContractDigest(), 1,
          Collections.singletonList(member), intent.getChecksum());
      byte[] wrong = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeAttemptGrant(other,
          true), Time.now() + 30000);
      assertThrows(IOException.class, () -> client.requestDatacenterAsyncReceipt(block, wrong,
          true, Time.now() + 30000, 1));
    }
  }

  @Test
  public void testProtectedFinalizedNativeLegacyGatesReadAndExactReceipt() throws Exception {
    start();
    activateNativePool();
    Path path = new Path("/protected-finalized-qualification");
    byte[] data = new byte[1025];
    java.util.Arrays.fill(data, (byte) 17);
    try (var output = fs.create(path, true, 4096, (short) 1, 4096)) {
      output.write(data);
    }
    ExtendedBlock block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(),
        0, 4096).get(0).getBlock());
    byte[] permission = grant(path, block, true);
    var fixture = peer.replicaFixture(permission, block);
    fixture.protect(data.length, MessageDigest.getInstance("SHA-256").digest(data), true);
    var dn = cluster.getDataNodes().get(0);
    var dataset = dn.getFSDataset();
    long gs = block.getGenerationStamp();
    protectedRefusal(() -> dataset.append(block, gs + 1, data.length));
    protectedRefusal(() -> dataset.recoverAppend(block, gs + 1, data.length));
    protectedRefusal(() -> dataset.recoverClose(block, gs + 1, data.length));
    protectedRefusal(() -> dataset.createRbw(org.apache.hadoop.fs.StorageType.DISK,
        peer.target(block).getStorageId(), block, false));
    protectedRefusal(() -> dataset.recoverRbw(block, gs + 1, data.length, data.length));
    protectedRefusal(() -> dataset.createTemporary(org.apache.hadoop.fs.StorageType.DISK,
        peer.target(block).getStorageId(), block, true));
    protectedRefusal(() -> dataset.convertTemporaryToRbw(block));
    protectedRefusal(() -> dataset.finalizeBlock(block, true));
    protectedRefusal(() -> dataset.unfinalizeBlock(block));
    protectedRefusal(() -> dataset.invalidate(pool,
        new org.apache.hadoop.hdfs.protocol.Block[]{block.getLocalBlock()}));
    protectedRefusal(() -> dataset.updateReplicaUnderRecovery(block, gs + 1,
        block.getBlockId(), data.length - 1));
    protectedRefusal(() -> dataset.initReplicaRecovery(new org.apache.hadoop.hdfs.server.protocol
        .BlockRecoveryCommand.RecoveringBlock(block, new org.apache.hadoop.hdfs.protocol
            .DatanodeInfo[0], gs + 1)));
    protectedRefusal(() -> dataset.moveBlockAcrossStorage(block,
        org.apache.hadoop.fs.StorageType.DISK, peer.target(block).getStorageId()));
    protectedRefusal(() -> dataset.deleteBlockPool(pool, true));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(fixture.data()));
    assertEquals(gs, dataset.getReplica(pool, block.getBlockId()).getGenerationStamp());
    try (var input = fs.open(path)) {
      byte[] actual = new byte[data.length];
      input.readFully(actual);
      assertArrayEquals(data, actual);
    }
    try (var client = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        peer.registration(), dn.getConf(), 5000, false)) {
      byte[] receipt = client.requestDatacenterAsyncReceipt(block, permission, true,
          Time.now() + 30000, 1);
      var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
      var verified = keys.verifyDatacenterAsyncProof(receipt, Purpose.LOCAL_FINALIZED_RECEIPT);
      assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data),
          verified.getClaims().getContentDigest());
      ExtendedBlock empty = new ExtendedBlock(block);
      empty.setNumBytes(0);
      byte[] wrongOwner = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(
          fs.getClient().getFileInfo(path.toString()).getFileId() + 1, empty, 4096, peer.epoch(),
          "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", new byte[32],
          Collections.singletonList(peer.target(block)), true), Time.now() + 30000);
      protectedRefusal(() -> client.requestDatacenterAsyncReceipt(block, wrongOwner, true,
          Time.now() + 30000, 1)); // MAC-valid master grant still cannot replace the local owner.
      java.nio.file.Path saved = fixture.label().resolveSibling("saved-label-qualification");
      java.nio.file.Files.move(fixture.label(), saved);
      try {
        protectedRefusal(() -> dataset.append(block, gs + 1, data.length));
        assertThrows(IOException.class, () -> client.requestDatacenterAsyncReceipt(block,
            permission, true, Time.now() + 30000, 1));
      } finally {
        java.nio.file.Files.move(saved, fixture.label());
      }
    }
    long tx = cluster.getNamesystem(0).getEditLog().getLastWrittenTxId();
    IOException upgrade = assertThrows(IOException.class,
        () -> cluster.getNamesystem(0).startRollingUpgrade());
    assertTrue(upgrade.getMessage().contains("feature-aware"));
    assertEquals(tx, cluster.getNamesystem(0).getEditLog().getLastWrittenTxId());
    Path ordinary = new Path("/ordinary-beside-protected");
    try (var output = fs.create(ordinary, true, 4096, (short) 1, 4096)) {
      output.write(1);
    }
    try (var output = fs.append(ordinary)) {
      output.write(2);
      output.hsync();
    }
    assertEquals(2, fs.getFileStatus(ordinary).getLen());
  }

  @Test
  public void testProtectedRbwRestartDoesNotApplyLegacyChecksumTruncation() throws Exception {
    start();
    activateNativePool();
    Path ordinary = new Path("/ordinary-survives-protected-rbw");
    try (var output = fs.create(ordinary, true, 4096, (short) 1, 4096)) {
      output.write(31);
    }
    Path path = new Path("/protected-rbw-offline-qualification");
    byte[] data = new byte[1025];
    java.util.Arrays.fill(data, (byte) 29);
    var output = fs.create(path, true, 4096, (short) 1, 4096);
    output.write(data);
    ((org.apache.hadoop.hdfs.client.HdfsDataOutputStream) output).hsync(
        EnumSet.of(org.apache.hadoop.hdfs.client.HdfsDataOutputStream.SyncFlag.UPDATE_LENGTH));
    ExtendedBlock block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(),
        0, 4096).get(0).getBlock());
    block.setNumBytes(data.length);
    byte[] writerGrant = grant(path, block, true);
    var fixture = peer.replicaFixture(writerGrant, block);
    java.nio.file.Path control = java.nio.file.Files.createTempDirectory(
        java.nio.file.Paths.get(cluster.getDataDirectory()), "protected-negative-control-");
    java.nio.file.Path copy = control.resolve(fixture.data().getFileName());
    java.nio.file.Path copyMeta = control.resolve(fixture.metadata().getFileName());
    java.nio.file.Files.copy(fixture.data(), copy);
    java.nio.file.Files.copy(fixture.metadata(), copyMeta);
    flipLastChecksum(copyMeta);
    assertEquals(1024, fixture.legacyIntegrityOnCopy(copy),
        "Negative control:ordinary native RBW recovery truncates at the damaged final CRC chunk");
    assertEquals(1024, java.nio.file.Files.size(copy));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(fixture.data()));
    MiniDFSCluster.DataNodeProperties stopped = cluster.stopDataNode(0);
    fs.getClient().closeAllFilesBeingWritten(true);
    fixture.protect(513, MessageDigest.getInstance("SHA-256").digest(
        java.util.Arrays.copyOf(data, 513)), false);
    fixture.corruptLastChecksum(); // Model checksum metadata damage AFTER a persisted prefix.
    byte[] metadata = java.nio.file.Files.readAllBytes(fixture.metadata());
    assertTrue(cluster.restartDataNode(stopped));
    cluster.waitActive(0);
    peer = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
        cluster.getDataNodes().get(0), pool);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() > 0, 50, 10000);
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(fixture.data()));
    assertArrayEquals(metadata, java.nio.file.Files.readAllBytes(fixture.metadata()));
    assertEquals(data.length, java.nio.file.Files.size(fixture.data()));
    var dataset = cluster.getDataNodes().get(0).getFSDataset();
    assertTrue(dataset.getReplica(pool, block.getBlockId()) == null,
        "Protected RBW stays pending aware recovery,not a native RWR with truncated bytes");
    protectedRefusal(() -> dataset.createRbw(org.apache.hadoop.fs.StorageType.DISK,
        null, block, false));
    protectedRefusal(() -> dataset.updateReplicaUnderRecovery(block,
        block.getGenerationStamp() + 1, block.getBlockId(), 1024));
    // A lost entire header is recoverable only using the immutable saved CRC specification.
    java.nio.file.Files.write(fixture.metadata(), new byte[]{77, 1, 9});
    byte[] damaged = java.nio.file.Files.readAllBytes(fixture.metadata());
    ExtendedBlock prefix = new ExtendedBlock(block);
    prefix.setNumBytes(513);
    assertThrows(IOException.class, () -> peer.repairPrefix(writerGrant, prefix, true,
        java.util.UUID.randomUUID().toString()));
    var binding = DatacenterAsyncProof.fromBytes(writerGrant).getClaims();
    var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
    byte[] repair = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.prefixRepairGrant(
        binding.getFileId(), prefix, binding.getBlock().getNumBytes(), peer.epoch(),
        binding.getOperation(), binding.getContractDigest(), binding.getTargets(), true),
        Time.now() + 30000);
    // Correctly authorized repair must reject changed confirmed bytes before replacing metadata.
    byte[] changed = data.clone();
    changed[0] ^= 1;
    java.nio.file.Files.write(fixture.data(), changed);
    assertThrows(IOException.class, () -> peer.repairPrefix(repair, prefix, true,
        java.util.UUID.randomUUID().toString()));
    assertArrayEquals(damaged, java.nio.file.Files.readAllBytes(fixture.metadata()));
    java.nio.file.Files.write(fixture.data(), data);
    String repairId = java.util.UUID.randomUUID().toString();
    byte[] beforeRepairLabel = java.nio.file.Files.readAllBytes(fixture.label());
    try (var fault = org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .TestDatacenterAsyncReplicaInspection.failNextPrefixRepairAfterRename()) {
      assertThrows(IOException.class, () -> peer.repairPrefix(repair, prefix, true, repairId));
      assertArrayEquals(beforeRepairLabel, java.nio.file.Files.readAllBytes(fixture.label()));
      assertTrue(dataset.getReplica(pool, block.getBlockId()) == null);
      assertArrayEquals(data, java.nio.file.Files.readAllBytes(fixture.data()));
    }
    byte[] receipt = peer.repairPrefix(repair, prefix, true, repairId);
    var checked = keys.verifyDatacenterAsyncProof(receipt,
        DatacenterAsyncProof.Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT);
    checked.requireScope(binding.getFileId(), prefix, peer.epoch(), binding.getOperation(),
        binding.getContractDigest(), binding.getTargets().get(0), true);
    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(
        java.util.Arrays.copyOf(data, 513)), checked.getClaims().getContentDigest());
    assertThrows(IOException.class, () -> keys.verifyDatacenterAsyncProof(receipt,
        DatacenterAsyncProof.Purpose.LOCAL_FINALIZED_RECEIPT));
    assertArrayEquals(data, java.nio.file.Files.readAllBytes(fixture.data()));
    assertEquals(1025, java.nio.file.Files.size(fixture.data()), "Never truncate raw tail");
    assertEquals(513, dataset.getReplica(pool, block.getBlockId()).getVisibleLength());
    IOException hidden = assertThrows(IOException.class, () -> peer.openReadRange(block, 513, 1));
    assertTrue(hidden.getMessage().contains("513"), hidden.getMessage());
    byte[] repairedMetadata = java.nio.file.Files.readAllBytes(fixture.metadata());
    assertEquals(2, java.nio.ByteBuffer.wrap(repairedMetadata).getShort());
    assertEquals(19, repairedMetadata.length, "Seven-byte header plus three four-byte CRCs");
    byte[] label = java.nio.file.Files.readAllBytes(fixture.label());
    peer.repairPrefix(repair, prefix, true, repairId);
    assertArrayEquals(label, java.nio.file.Files.readAllBytes(fixture.label()),
        "Retry re-forces without advancing the committed boundary");
    try (var input = fs.open(path)) {
      byte[] visible = new byte[513];
      input.readFully(0, visible);
      assertArrayEquals(java.util.Arrays.copyOf(data, 513), visible);
    }
    try (var input = fs.open(ordinary)) {
      assertEquals(31, input.read());
    }
    try (var append = fs.append(ordinary)) {
      append.write(37);
      append.hsync();
    }
    assertEquals(2, fs.getFileStatus(ordinary).getLen());
  }

  private void flipLastChecksum(java.nio.file.Path metadata) throws IOException {
    try (var file = new java.io.RandomAccessFile(metadata.toFile(), "rw")) {
      file.seek(file.length() - 1);
      int value = file.read();
      file.seek(file.length() - 1);
      file.write(value ^ 1);
      file.getChannel().force(true);
    }
  }

  @Test
  public void testNativePoolActivationRestartPreservesOrdinaryIoAndRejectsFallback()
      throws Exception {
    start();
    Path path = new Path("/ordinary-in-activated-pool");
    byte[] data = new byte[1025];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (i * 19 + 5);
    }
    try (FSDataOutputStream out = fs.create(path, true, 4096, (short) 1, 4096)) {
      out.write(data);
    }
    var dn = cluster.getDataNodes().get(0);
    for (java.nio.file.Path current : peer.nativePoolRoots()) {
      assertEquals("-57", version(current).getProperty("layoutVersion"));
    }
    peer.close(); // Discard the earlier qualification-only non-native guard.
    peer = DatacenterAsyncAuthorityTestPeer.activateNativeStorage(dn, pool);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() > 0, 50, 10000);
    long floor = peer.epoch();
    var namespace = cluster.getNameNodeRpc(0).versionRequest();
    for (java.nio.file.Path current : peer.nativePoolRoots()) {
      assertEquals("-58", version(current).getProperty("layoutVersion"));
      assertEquals("-57", version(current.getParent().getParent())
          .getProperty("layoutVersion"), "Global DN volume layout must retain default");
      byte[] before = java.nio.file.Files.readAllBytes(current.resolve("VERSION"));
      // The unmodified legacy StorageInfo reader refuses future per-pool layout before data IO.
      var legacy = new org.apache.hadoop.hdfs.server.common.StorageInfo(
          org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NodeType.DATA_NODE);
      var directory = new org.apache.hadoop.hdfs.server.common.Storage.StorageDirectory(
          current.getParent().toFile());
      assertThrows(org.apache.hadoop.hdfs.server.common.IncorrectVersionException.class,
          () -> legacy.readProperties(directory));
      assertThrows(IOException.class,
          () -> peer.rejectRollbackBeforeNativeRecovery(current, namespace));
      assertArrayEquals(before, java.nio.file.Files.readAllBytes(current.resolve("VERSION")));
    }
    DatacenterAsyncAuthorityTestPeer old = peer;
    assertTrue(cluster.restartDataNode(0)); // Native BPOS owns close;no pre-close here.
    cluster.waitActive(0);
    assertFalse(old.managedAlive());
    peer = DatacenterAsyncAuthorityTestPeer.attachedNativeStorage(
        cluster.getDataNodes().get(0), pool);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() == floor, 50, 10000);
    peer.requireMutation();
    try (var input = fs.open(path)) {
      byte[] actual = new byte[data.length];
      input.readFully(actual);
      assertArrayEquals(data, actual);
    }
    try (var out = fs.append(path)) {
      out.write(23); // Ordinary legacy append remains available in activated pool.
      out.hsync();
    }
    assertEquals(data.length + 1, fs.getFileStatus(path).getLen());
    peer.close();
    java.nio.file.Path current = peer.nativePoolRoots().get(0);
    byte[] original = java.nio.file.Files.readAllBytes(current.resolve("VERSION"));
    java.util.Properties broken = version(current);
    broken.setProperty("datacenterAsyncGeneration", java.util.UUID.randomUUID().toString());
    try {
      try (var output = java.nio.file.Files.newOutputStream(current.resolve("VERSION"))) {
        broken.store(output, "Injected mixed activation generation");
      }
      assertThrows(IOException.class, () -> DatacenterAsyncAuthorityTestPeer.probeNativeStorage(
          cluster.getDataNodes().get(0), pool));
      broken.setProperty("layoutVersion", "-57"); // Physical root still says activated.
      try (var output = java.nio.file.Files.newOutputStream(current.resolve("VERSION"))) {
        broken.store(output, "Injected legacy header over protected roots");
      }
      assertThrows(IOException.class, () -> DatacenterAsyncAuthorityTestPeer.probeNativeStorage(
          cluster.getDataNodes().get(0), pool));
    } finally {
      java.nio.file.Files.write(current.resolve("VERSION"), original);
    }
  }

  private java.util.Properties version(java.nio.file.Path current) throws IOException {
    java.util.Properties properties = new java.util.Properties();
    try (var input = java.nio.file.Files.newInputStream(current.resolve("VERSION"))) {
      properties.load(input);
    }
    return properties;
  }

  @Test
  public void testHeartbeatEpochDiscoveryAvoidsIdleQuorumPollingAndHandlesNnRestart()
      throws Exception {
    assertEquals(0, new org.apache.hadoop.hdfs.server.protocol.NNHAStatusHeartbeat(
        org.apache.hadoop.ha.HAServiceProtocol.HAServiceState.ACTIVE, 1)
        .getAsyncAuthorityEpochHint(), "Old/absent heartbeat field stays discovery-only zero");
    start();
    peer.startManagedAuthority();
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() > 0, 50, 10000);
    long firstEpoch = peer.managedEpoch();
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> peer.authorityEpochHint() == firstEpoch, 50, 10000);
    long requests = peer.managedRequests();
    // Regression control against the former 10-second periodic majority probe.
    Thread.sleep(10500);
    assertEquals(requests, peer.managedRequests(), "Idle healthy DN must not poll QJM authority");
    Object channel = peer.authorityChannel();
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    cluster.waitActive(0);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> peer.managedEpoch() > firstEpoch, 50, 20000);
    assertTrue(peer.authorityEpochHint() > firstEpoch);
    assertEquals(channel, peer.authorityChannel(), "Borrowed proxy endpoint object is reused");
    peer.requireMutation();
  }

  @Test
  public void testNativeReceiptRpcIsClosedByDefaultAndBindsPhysicalData() throws Exception {
    start();
    var dn = cluster.getDataNodes().get(0);
    Path path = new Path("/receipt-wire-bytes");
    byte[] data = new byte[1025];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (i * 17 + 3);
    }
    try (FSDataOutputStream out = fs.create(path, true, 4096, (short) 1, 4096)) {
      out.write(data);
    }
    ExtendedBlock block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(),
        0, 4096).get(0).getBlock());
    long fileId = fs.getClient().getFileInfo(path.toString()).getFileId();
    var target = peer.target(block);
    var keys = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager();
    long epoch = cluster.getNamesystem(0).getEditLog().getActiveQJMWriterEpoch();
    ExtendedBlock empty = new ExtendedBlock(block);
    empty.setNumBytes(0);
    byte[] digest = new byte[32];
    String op = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
    byte[] grant = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(
        fileId, empty, 4096, epoch, op, digest, Collections.singletonList(target), true),
        Time.now() + 30000); // Explicit qualification injection,not public file admission.
    try (var client = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        peer.registration(), dn.getConf(), 5000, false)) {
      assertThrows(IOException.class,
          () -> client.requestDatacenterAsyncReceipt(block, grant, false, Time.now() + 30000, 1));
      peer.startManagedAuthority();
      cluster.triggerHeartbeats();
      org.apache.hadoop.test.GenericTestUtils.waitFor(
          () -> peer.managedEpoch() == epoch, 50, 10000);
      assertThrows(IOException.class,
          () -> client.requestDatacenterAsyncReceipt(block, grant, true, Time.now() + 30000, 2));
      assertThrows(IOException.class,
          () -> dn.requestDatacenterAsyncReceipt(block, grant, true, Time.now() + 30000, 2));
      byte[] encoded = client.requestDatacenterAsyncReceipt(block, grant, false,
          Time.now() + 30000, 1);
      var receipt = keys.verifyDatacenterAsyncProof(encoded, Purpose.LOCAL_FINALIZED_RECEIPT);
      receipt.requireScope(fileId, block, epoch, op, digest, target, true);
      assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data),
          receipt.getClaims().getContentDigest());
      byte[] corrupt = grant.clone();
      corrupt[corrupt.length - 1] ^= 1;
      assertThrows(IOException.class, () -> client.requestDatacenterAsyncReceipt(
          block, corrupt, true, Time.now() + 30000, 1));
      ExtendedBlock changed = new ExtendedBlock(block);
      changed.setGenerationStamp(changed.getGenerationStamp() + 1);
      assertThrows(IOException.class, () -> client.requestDatacenterAsyncReceipt(
          changed, grant, true, Time.now() + 30000, 1));
      assertThrows(IOException.class, () -> client.requestDatacenterAsyncReceipt(block,
          new byte[DatacenterAsyncProof.MAX_BYTES + 1], true, Time.now() + 30000, 1));
      peer.close();
      assertThrows(IOException.class,
          () -> client.requestDatacenterAsyncReceipt(block, grant, true, Time.now() + 30000, 1));
    }
  }

  @Test
  public void testBposManagedBootstrapFailoverAndNativeDnShutdown() throws Exception {
    start(false);
    peer.startManagedAuthority();
    assertThrows(IOException.class, peer::requireMutation);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedFailures() > 0, 50, 10000);
    assertEquals(0, peer.managedEpoch());
    assertThrows(IOException.class, peer::requireMutation);
    activateSeal(cluster.getNamesystem(0));
    org.apache.hadoop.test.GenericTestUtils.waitFor(() -> peer.managedEpoch() > 0, 50, 10000);
    peer.requireMutation();
    long firstEpoch = peer.managedEpoch();
    String firstBoot = peer.bootId();
    String uuid = peer.registration().getDatanodeUuid();
    assertEquals(firstBoot, cluster.getNamesystem(0).getDatacenterAsyncNamespace()
        .installedDatanodeBoot(uuid, firstEpoch));
    cluster.rollEditLogAndTail(0);
    fs.close();
    fs = null;
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    cluster.waitActive(1);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> peer.managedEpoch() > firstEpoch, 50, 10000);
    long promotedEpoch = peer.managedEpoch();
    assertEquals(firstBoot, peer.bootId(), "NN failover is not a DN boot");
    assertEquals(firstBoot, cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .installedDatanodeBoot(uuid, promotedEpoch));
    String nonce = peer.challenge();
    // Deliberately do NOT close the test peer first: native BPOS.stop must own cleanup.
    DatacenterAsyncAuthorityTestPeer old = peer;
    assertTrue(cluster.restartDataNode(0));
    cluster.waitActive(1);
    assertFalse(old.managedAlive());
    assertThrows(IOException.class, old::requireMutation);
    old.close(); // Native shutdown and explicit cleanup are idempotent.
    peer = new DatacenterAsyncAuthorityTestPeer(cluster.getDataNodes().get(0), pool, false);
    assertEquals(promotedEpoch, peer.epoch());
    assertFalse(nonce.equals(peer.challenge()));
    assertThrows(IOException.class, peer::requireMutation);
    peer.startManagedAuthority();
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(
        () -> peer.managedEpoch() == promotedEpoch, 50, 10000);
    peer.requireMutation();
    assertFalse(firstBoot.equals(peer.bootId()), "Actual DN restart changes BPOS boot identity");
    assertEquals(peer.bootId(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .installedDatanodeBoot(uuid, promotedEpoch));
    peer.close();
    assertFalse(peer.managedAlive());
    assertThrows(IOException.class, peer::requireMutation);
    assertTrue(peer.requestAuthorityOverWire(1).length > 0,
        "Closing authority lifecycle must not close the borrowed native actor RPC proxy");
  }

  @Test
  public void testNativeDnRpcRejectsDefaultUnsealedAndAcceptsExactVersion() throws Exception {
    start(false);
    cluster.triggerHeartbeats();
    org.apache.hadoop.test.GenericTestUtils.waitFor(peer::hasActiveAuthorityChannel, 50, 10000);
    assertThrows(IOException.class, () -> peer.requestAuthorityOverWire(1));
    assertFalse(cluster.getNamesystem(0).getDatacenterAsyncNamespace().hasImageSection());
    activateSeal(cluster.getNamesystem(0));
    assertThrows(IOException.class, () -> peer.requestAuthorityOverWire(2));
    assertThrows(IOException.class, () -> cluster.getNameNodeRpc(0)
        .requestDatacenterAsyncAuthority(peer.registration(), peer.challenge(),
            Time.now() + 30000, 2)); // Server independently rejects unsupported versions.
    byte[] proof = peer.requestAuthorityOverWire(1);
    assertEquals(peer.challenge(), DatacenterAsyncAuthorityProof.fromBytes(proof).getChallenge());
    String uuid = peer.registration().getDatanodeUuid();
    var owner = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
    long epoch = DatacenterAsyncAuthorityProof.fromBytes(proof).getEpoch();
    assertThrows(IOException.class, () -> owner.installedDatanodeBoot(uuid, epoch));
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(proof, peer.bootId(), 1));
    peer.install(proof);
    assertThrows(IOException.class, () -> owner.installedDatanodeBoot(uuid, epoch),
        "Installing a floor locally is not yet an authenticated NN acknowledgement");
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(proof, peer.bootId(), 2));
    peer.acknowledgeOverWire(proof, peer.bootId(), 1);
    assertEquals(peer.bootId(), owner.installedDatanodeBoot(uuid, epoch));
    peer.acknowledgeOverWire(proof, peer.bootId(), 1); // Idempotent authenticated retry.
    assertThrows(IOException.class, () -> owner.installedFreshWriterBoot(uuid, epoch),
        "Legacy floor-only ACK must not admit a fresh packet writer");
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(proof, peer.bootId(), 1, 1),
        "A retry cannot rewrite the acknowledged capabilities of this witness");
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(proof,
        java.util.UUID.randomUUID().toString(), 1));
    byte[] next = peer.requestAuthorityOverWire(1);
    assertThrows(IOException.class, () -> owner.installedDatanodeBoot(uuid, epoch));
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(proof, peer.bootId(), 1),
        "Late previous witness cannot restore the superseded boot slot");
    peer.install(next);
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(next, peer.bootId(), 1, 2));
    peer.acknowledgeOverWire(next, peer.bootId(), 1, 1);
    assertEquals(peer.bootId(), owner.installedFreshWriterBoot(uuid, epoch));
    cluster.getNameNodeRpc(0).registerDatanode(peer.registration());
    assertThrows(IOException.class, () -> owner.installedDatanodeBoot(uuid, epoch),
        "Native registration must invalidate previous DN installation readiness");
    assertThrows(IOException.class, () -> owner.installedFreshWriterBoot(uuid, epoch));
    assertThrows(IOException.class, () -> peer.acknowledgeOverWire(next, peer.bootId(), 1));
    byte[] registered = peer.requestAuthorityOverWire(1);
    peer.install(registered);
    peer.acknowledgeOverWire(registered, peer.bootId(), 1);
    assertEquals(peer.bootId(), owner.installedDatanodeBoot(uuid, epoch));
    assertEquals(cluster.getNamesystem(0).getEditLog().getActiveQJMWriterEpoch(), peer.epoch());
  }

  @Test
  public void testFreshQuorumDnRestartNonceFailoverAndNativeReceipt() throws Exception {
    start();
    FSNamesystem first = cluster.getNamesystem(0);
    String uuid = cluster.getDataNodes().get(0).getDatanodeUuid();
    long before = first.getEditLog().getLastWrittenTxId();
    byte[] initial = authority(0);
    assertEquals(before, first.getEditLog().getLastWrittenTxId(), "No extra metadata journal");
    DatacenterAsyncAuthorityProof decoded = DatacenterAsyncAuthorityProof.fromBytes(initial);
    assertEquals(pool, decoded.getBlockPoolId());
    assertEquals(first.getEditLog().getActiveQJMWriterEpoch(), decoded.getEpoch());
    assertEquals(before, decoded.getSyncedTxId());
    String oldNonce = peer.challenge();
    peer.install(initial);
    assertFalse(oldNonce.equals(peer.challenge()));
    assertThrows(IOException.class, () -> peer.install(initial));
    assertThrows(IOException.class, () -> authority(1));
    assertThrows(IOException.class, () -> first.getDatacenterAsyncNamespace()
        .confirmDatanodeAuthority("unknown-dn", peer.challenge(), Time.now() + 30000));
    assertThrows(IOException.class, () -> first.getDatacenterAsyncNamespace()
        .confirmDatanodeAuthority(uuid, peer.challenge(), Time.now()));

    Path path = new Path("/authority-bytes");
    byte[] data = new byte[1025];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (i * 31 + 7);
    }
    try (FSDataOutputStream out = fs.create(path, true, 4096, (short) 1, 4096)) {
      out.write(data);
    }
    ExtendedBlock block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(),
        0, 4096).get(0).getBlock());
    ExtendedBlock empty = new ExtendedBlock(block);
    empty.setNumBytes(0);
    long fileId = fs.getClient().getFileInfo(path.toString()).getFileId();
    byte[] digest = new byte[32];
    digest[0] = 11;
    String op = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
    var keys = first.getBlockManager().getBlockTokenSecretManager();
    var target = peer.target(block);
    // Grant injection remains explicit: no namespace reservation/file admission claim here.
    byte[] grant = keys.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(fileId,
        empty, 4096, peer.epoch(), op, digest, Collections.singletonList(target), true),
        Time.now() + 30000);
    var receipt = keys.verifyDatacenterAsyncProof(peer.receipt(grant, block),
        Purpose.LOCAL_FINALIZED_RECEIPT);
    receipt.requireScope(fileId, block, peer.epoch(), op, digest, target, true);
    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data),
        receipt.getClaims().getContentDigest());

    byte[] oldIncarnation = authority(0);
    oldNonce = peer.challenge();
    peer.close();
    peer = null;
    assertTrue(cluster.restartDataNode(0));
    cluster.waitActive();
    peer = new DatacenterAsyncAuthorityTestPeer(cluster.getDataNodes().get(0), pool, false);
    assertFalse(oldNonce.equals(peer.challenge()));
    assertThrows(IOException.class, () -> peer.install(oldIncarnation));
    peer.install(authority(0));

    byte[] oldActive = authority(0); // Valid old point-in-time proof, not a continuing lease.
    long epoch = peer.epoch();
    cluster.rollEditLogAndTail(0);
    fs.close();
    fs = null;
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    cluster.waitActive(1);
    cluster.triggerHeartbeats();
    peer.install(authority(1));
    assertTrue(peer.epoch() > epoch);
    assertThrows(IOException.class, () -> peer.install(oldActive));
    assertThrows(IOException.class, () -> authority(0));
  }

  @Test
  public void testLiveActiveCannotMintAuthorityWithoutJournalMajority() throws Exception {
    start();
    qjm.getJournalCluster().getJournalNode(2).stopAndJoin(0);
    try {
      peer.install(authority(0)); // One lost JN still has a real majority.
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      assertTrue(cluster.getNameNode(0).isActiveState());
      assertThrows(IOException.class, () -> authority(0));
    } finally {
      // Restarted JNs confirm the persisted epoch but have no open segment.
      // Abort the old active stream and recover via NN restart; do not pretend
      // read-only heartbeat confirmation reopens a journal writing segment.
      NameNodeAdapter.abortEditLogs(cluster.getNameNode(0));
      qjm.getJournalCluster().restartJournalNode(1);
      qjm.getJournalCluster().restartJournalNode(2);
    }
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    cluster.waitActive(0);
    cluster.triggerHeartbeats();
    peer.install(authority(0));
  }
}
