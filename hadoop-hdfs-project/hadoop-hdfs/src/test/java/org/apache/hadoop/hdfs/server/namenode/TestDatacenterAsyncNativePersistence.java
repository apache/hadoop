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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import org.apache.hadoop.hdfs.util.MD5FileUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.ipc.Server;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.fs.XAttrSetFlag;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.protocol.DatanodeInfoWithStorage;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.LocalBarrier;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Evidence;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Identity;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real QJM/edit/image metadata; synthetic trusted DN facts, NOT an async data ACK test. */
@Timeout(120)
public class TestDatacenterAsyncNativePersistence {
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private long fileId;
  private long epoch;
  private LocatedBlock allocated;
  private DatacenterAsyncContract contract;
  private Reservation allocation;
  private DatacenterAsyncBlockRecord proposed;
  private static final String FILE = "/native-async-state";

  private void startAllocated() throws Exception {
    startAllocated(true);
  }

  private void startAllocated(boolean asynchronousEdits) throws Exception {
    startAllocated(asynchronousEdits, false);
  }

  private void startAllocated(boolean asynchronousEdits, boolean blockTokens) throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    conf.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, blockTokens);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    conf.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY, 2);
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY,
        "/rack1=dc1,/rack2=dc1,/rack3=dc2");
    conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, asynchronousEdits);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    // No physical data is written: this fixture tests journal/image state only.
    conf.setFloat(DFSConfigKeys.DFS_NAMENODE_SAFEMODE_THRESHOLD_PCT_KEY, 0);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf);
    builder.getDfsBuilder().numDataNodes(3).racks(new String[]{"/rack1", "/rack2", "/rack3"});
    qjm = builder.build();
    cluster = qjm.getDfsCluster();
    cluster.transitionToActive(0);
    fs = cluster.getFileSystem(0);
    fs.setQuota(new Path("/"), HdfsConstants.QUOTA_DONT_SET, 1024 * 1024);
    FSDataOutputStream unusedWriter = fs.create(new Path(FILE), true, 4096, (short) 3, 4096);
    FSNamesystem ns = cluster.getNamesystem(0);
    assertEquals(asynchronousEdits, ns.getEditLog() instanceof FSEditLogAsync);
    fileId = ns.getFSDirectory().getINode(FILE).getId();
    allocated = fs.getClient().getNamenode().addBlock(FILE, fs.getClient().getClientName(),
        null, null, fileId, null, EnumSet.noneOf(AddBlockFlag.class));
    fs.getClient().closeAllFilesBeingWritten(true);
    epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    contract = DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", 2,
        Collections.singletonList("dc2")), 2,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
    allocation = new Reservation(contract, fileId, allocated.getBlock(), 4096, 3, epoch,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4");
    ExtendedBlock completed = new ExtendedBlock(allocated.getBlock());
    completed.setNumBytes(512);
    Identity identity = new Identity(fileId, completed, epoch,
        "b066eb52-bc16-4fe8-86c3-6f33c0e93db4", DatacenterAsyncBlockRecord.digest(contract),
        new byte[32]);
    List<Evidence> facts = new ArrayList<>();
    for (DatanodeInfoWithStorage node : allocated.getLocations()) {
      if (!node.getNetworkLocation().equals("/rack3")) {
        facts.add(new Evidence(identity, node.getDatanodeUuid(), node.getStorageID(),
            node.getNetworkLocation(), "dc1", epoch, false));
      }
    }
    assertEquals(2, facts.size());
    proposed = DatacenterAsyncBlockRecord.seal(contract, identity, 3, 1, false, facts);
  }

  private void installPreparedMetadata() throws Exception {
    FSNamesystem ns = cluster.getNamesystem(0);
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      FSDirectory dir = ns.getFSDirectory();
      dir.writeLock();
      try {
        List<XAttr> seal = Collections.singletonList(
            XAttrHelper.buildXAttr(DatacenterAsyncNamespace.SEAL_XATTR, new byte[]{1}));
        FSDirXAttrOp.unprotectedSetXAttrs(dir, dir.getINodesInPath("/", FSDirectory.DirOp.WRITE),
            seal, EnumSet.of(XAttrSetFlag.CREATE));
        ns.getEditLog().logSetXAttrs("/", seal, false);
        List<XAttr> policy = Collections.singletonList(
            XAttrHelper.buildXAttr(DatacenterFilePolicy.XATTR_NAME, contract.toBytes()));
        FSDirXAttrOp.unprotectedSetXAttrs(dir, dir.getINodesInPath(FILE, FSDirectory.DirOp.WRITE),
            policy, EnumSet.of(XAttrSetFlag.REPLACE));
        ns.getEditLog().logSetXAttrs(FILE, policy, false);
      } finally {
        dir.writeUnlock();
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "installPreparedAsyncMetadataForTest");
    }
    ns.getEditLog().logSync();
  }

  private DatacenterAsyncBacklog restore(FSNamesystem ns) throws IOException {
    DatacenterAsyncNamespace state = ns.getDatacenterAsyncNamespace();
    return state.recoverBacklog(new DatacenterAsyncBacklog.Limits(16384, 4,
        Collections.singletonMap("dc2", 16384L)), (id, uuid, storage) -> null);
  }

  @AfterEach
  public void close() throws Exception {
    try {
      if (fs != null) {
        fs.getClient().closeAllFilesBeingWritten(true);
        fs.close();
      }
    } finally {
      if (qjm != null) {
        qjm.shutdown();
      }
    }
  }

  private void preparePipelineAllocation() throws Exception {
    startAllocated(true, true);
    installPreparedMetadata();
    var members = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncPipelineIntent.Member>();
    for (var node : allocated.getLocations()) {
      if (!node.getNetworkLocation().equals("/rack3")) {
        members.add(new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .Member(node.getDatanodeUuid(), node.getStorageID(),
                java.util.UUID.randomUUID().toString(),
                node.getNetworkLocation(), "dc1"));
      }
    }
    ExtendedBlock capacity = new ExtendedBlock(allocated.getBlock());
    capacity.setNumBytes(4096);
    String operation = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
    var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        fileId, capacity, epoch, operation, java.util.UUID.randomUUID().toString(),
        DatacenterAsyncBlockRecord.digest(contract), 3, members,
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    allocation = new Reservation(contract, fileId, allocated.getBlock(), 4096, 3, epoch,
        operation, intent); // Synthetic boot facts:NOT native packet-writer admission evidence.
  }

  @Test
  public void testPipelineIntentSurvivesNativeJournalCheckpointAndColdRestart() throws Exception {
    preparePipelineAllocation();
    var intent = allocation.getPipelineIntent();
    var members = intent.getMembers();
    var capacity = intent.getCapacity();
    String operation = intent.getStreamId();
    FSNamesystem ns = cluster.getNamesystem(0);
    var owner = restore(ns);
    owner.reserve(allocation, 1);
    long tx = ns.getEditLog().getLastWrittenTxId();
    owner.reserve(Reservation.fromBytes(allocation.toBytes()), 1);
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
    var changed = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        fileId, capacity, epoch, operation, java.util.UUID.randomUUID().toString(),
        DatacenterAsyncBlockRecord.digest(contract), 3, members, intent.getChecksum());
    var altered = new Reservation(contract, fileId, allocated.getBlock(), 4096, 3, epoch,
        operation, changed);
    assertThrows(IOException.class, () -> owner.reserve(altered, 1));
    assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace().journal()
        .reserve(altered));
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId());
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertArrayEquals(intent.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .allocations().get(0).getPipelineIntent().toBytes());
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    var reloaded = cluster.getNamesystem(0);
    assertArrayEquals(intent.toBytes(), reloaded.getDatacenterAsyncNamespace().allocations()
        .get(0).getPipelineIntent().toBytes());
    long afterRestart = reloaded.getEditLog().getLastWrittenTxId();
    restore(reloaded).reserve(allocation, 1);
    assertEquals(afterRestart, reloaded.getEditLog().getLastWrittenTxId());
    assertThrows(IOException.class, () -> reloaded.getDatacenterAsyncNamespace()
        .installedDatanodeBoot(members.get(0).getDatanodeUuid(),
            reloaded.getEditLog().getActiveQJMWriterEpoch()),
        "Persisted intent is historical metadata,not a live boot installation acknowledgement");
  }

  @Test
  public void testGrowingPrefixJournalImageRetainsPartialDurabilityAndAllocationDebt()
      throws Exception {
    preparePipelineAllocation();
    FSNamesystem ns = cluster.getNamesystem(0);
    restore(ns).reserve(allocation, 1);
    var builder = FsImageProto.DatacenterAsyncPrefixRecordProto.newBuilder()
        .setFormatVersion(1)
        .setReservation(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(
            allocation.toBytes()))
        .setAuthorityEpoch(epoch).setBoundaryId(java.util.UUID.randomUUID().toString())
        .setVisibleLength(513).setDurableLength(513)
        .setVisibleDigest(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(new byte[32]))
        .setDurableDigest(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(new byte[32]))
        .setSyncRequired(true);
    for (var member : allocation.getPipelineIntent().getMembers()) {
      builder.addObservations(FsImageProto.DatacenterAsyncPrefixRecordProto.Observation.newBuilder()
          .setDatanodeUuid(member.getDatanodeUuid()).setStorageId(member.getStorageId())
          .setNonce(java.util.UUID.randomUUID().toString()).setExpiresAt(1).setSynced(true));
    }
    // Trusted journal fixture, not live receipt admission or physical flush evidence.
    appendSyntheticPrefix(ns, builder.build());
    builder.setVisibleLength(1025).setSyncRequired(false)
        .setBoundaryId(java.util.UUID.randomUUID().toString());
    appendSyntheticPrefix(ns, builder.build());
    var block = ns.getBlockManager().getStoredBlock(allocated.getBlock().getLocalBlock());
    assertEquals(1025, block.getNumBytes());
    assertFalse(block.isComplete());
    assertEquals(4096, ns.getDatacenterAsyncNamespace().committedSnapshot().allocations()
        .get(0).getMaximumLength());
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertEquals(1025, cluster.getNamesystem(1).getBlockManager()
        .getStoredBlock(allocated.getBlock().getLocalBlock()).getNumBytes());
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    ns = cluster.getNamesystem(0);
    var state = ns.getDatacenterAsyncNamespace();
    var event = state.prefixState(fileId, allocated.getBlock());
    assertEquals(1025, event.toProto().getVisibleLength());
    assertEquals(513, event.toProto().getDurableLength());
    assertEquals(4096, state.allocations().get(0).getMaximumLength());
    // Replay rejects regression and discard of a confirmed prefix, even with same allocation.
    final FSNamesystem current = ns;
    assertThrows(IOException.class, () -> current.getDatacenterAsyncNamespace().replay(
        DatacenterAsyncEditLogOp.prefix(org.apache.hadoop.hdfs.server.blockmanagement
            .DatacenterAsyncPrefixRecord.fromProto(builder.clone().setVisibleLength(513)
                .setBoundaryId(java.util.UUID.randomUUID().toString()).build())),
        NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION));
    assertThrows(IOException.class, () -> state.journal().discard(allocation));
    assertEquals(1025, ns.getBlockManager().getStoredBlock(allocated.getBlock().getLocalBlock())
        .getNumBytes());
    var sealedVersion = new ExtendedBlock(allocated.getBlock());
    sealedVersion.setNumBytes(1025);
    var sealId = new Identity(fileId, sealedVersion, epoch,
        java.util.UUID.randomUUID().toString(), DatacenterAsyncBlockRecord.digest(contract),
        new byte[32]);
    var local = new ArrayList<Evidence>();
    for (var member : allocation.getPipelineIntent().getMembers()) {
      local.add(new Evidence(sealId, member.getDatanodeUuid(), member.getStorageId(),
          member.getRack(), "dc1", epoch, false));
    }
    var weakSeal = DatacenterAsyncBlockRecord.seal(contract, sealId, 3, 1, false, local);
    long currentEpoch = ns.getEditLog().getActiveQJMWriterEpoch();
    assertThrows(IOException.class, () -> state.journal().record(
        weakSeal.advanceAuthority(currentEpoch)), "Seal must retain prior durable513");
    var preserving = weakSeal.withDurablePrefix(513, new byte[32]).withReservation(allocation)
        .advanceAuthority(currentEpoch);
    state.journal().record(preserving);
    assertTrue(state.allocations().isEmpty());
    assertEquals(513, state.records().get(0).getDurablePrefix());
    assertFalse(state.records().get(0).isLocalBarrierSynced());
    assertTrue(ns.getBlockManager().getStoredBlock(sealedVersion.getLocalBlock()).isComplete());
    fs = cluster.getFileSystem(0);
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    var persisted = cluster.getNamesystem(0).getDatacenterAsyncNamespace().records().get(0);
    assertEquals(513, persisted.getDurablePrefix());
    assertEquals(1025, persisted.getIdentity().getBlock().getNumBytes());
    assertFalse(persisted.isLocalBarrierSynced());
    assertArrayEquals(allocation.toBytes(), persisted.getReservation().toBytes());
    assertTrue(cluster.getNamesystem(0).getDatacenterAsyncNamespace().allocations().isEmpty(),
        "Retained historical intent must not recreate outstanding allocation debt");
    var completedOwner = cluster.getNamesystem(0).getDatacenterAsyncNamespace();
    byte[] sourceGrant = completedOwner.issueSourceInspectionGrant(allocation, false,
        org.apache.hadoop.util.Time.now() + 30000);
    var proof = cluster.getNamesystem(0).getBlockManager().getBlockTokenSecretManager()
        .verifyDatacenterAsyncProof(sourceGrant, org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT);
    proof.requirePipelineIntent(allocation.getPipelineIntent());
    assertThrows(IOException.class, () -> completedOwner.issueInitialWriterGrant(allocation, false,
        org.apache.hadoop.util.Time.now() + 30000));
  }

  private void appendSyntheticPrefix(FSNamesystem ns,
      FsImageProto.DatacenterAsyncPrefixRecordProto value) throws IOException {
    var event = DatacenterAsyncEditLogOp.prefix(org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncPrefixRecord.fromProto(value));
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      long tx = ns.getEditLog().logDatacenterAsync(event);
      event.setTransactionId(tx);
      ns.getDatacenterAsyncNamespace().replay(event, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testSyntheticPrefix");
    }
    ns.getEditLog().logSync();
  }

  @Test
  public void testAtomicSnapshotCannotMixReservationAndSealedRecord() throws Exception {
    startAllocated();
    installPreparedMetadata();
    FSNamesystem ns = cluster.getNamesystem(0);
    DatacenterAsyncNamespace state = ns.getDatacenterAsyncNamespace();
    DatacenterAsyncBacklog owner = restore(ns);
    owner.reserve(allocation, 1);
    DatacenterAsyncNamespace.CommittedSnapshot before = state.committedSnapshot();
    assertEquals(1, before.allocations().size());
    assertTrue(before.records().isEmpty());
    owner.seal(allocation, proposed, (id, uuid, storage) -> null);
    DatacenterAsyncNamespace.CommittedSnapshot after = state.committedSnapshot();
    assertTrue(after.mutationTxId() > before.mutationTxId());
    assertTrue(after.allocations().isEmpty());
    assertEquals(1, after.records().size());
    assertEquals(1, before.allocations().size()); // Detached immutable historical cut.
    assertTrue(before.records().isEmpty());
    assertThrows(UnsupportedOperationException.class, () -> before.allocations().clear());
    assertThrows(UnsupportedOperationException.class, () -> after.records().clear());
    DatacenterAsyncBacklog.Limits limits = new DatacenterAsyncBacklog.Limits(16384, 4,
        Collections.singletonMap("dc2", 16384L));
    assertThrows(IOException.class, () -> DatacenterAsyncBacklog.restore(limits,
        state.journal(), before.allocations(), after.records(), (id, uuid, storage) -> null),
        "Negative control:separate getters across seal duplicate the same native block");
    long tx = ns.getEditLog().getLastWrittenTxId();
    LocalBarrier replay = state.recoverBacklog(limits, (id, uuid, storage) -> null)
        .seal(allocation, proposed, (id, uuid, storage) -> null);
    assertArrayEquals(proposed.toBytes(), replay.toBytes());
    assertEquals(tx, ns.getEditLog().getLastWrittenTxId(), "Recovery/retry adds no new edit");
  }

  @Test
  public void testQjmLostReplyReplayAndOpenFileSealedImage() throws Exception {
    exerciseNativePersistence(true);
  }

  @Test
  public void testSynchronousJournalSealedImage() throws Exception {
    exerciseNativePersistence(false);
  }

  private void exerciseNativePersistence(boolean asynchronousEdits) throws Exception {
    startAllocated(asynchronousEdits);
    installPreparedMetadata();
    FSNamesystem ns = cluster.getNamesystem(0);
    DatacenterAsyncBacklog.Journal nativeJournal = ns.getDatacenterAsyncNamespace().journal();
    DatacenterAsyncBacklog.Journal lostReply = new DatacenterAsyncBacklog.Journal() {
      @Override
      public void reserve(Reservation value) throws IOException {
        nativeJournal.reserve(value);
      }
      @Override
      public void record(DatacenterAsyncBlockRecord value) throws IOException {
        nativeJournal.record(value); // Actual QJM logSync completed before reply loss.
        throw new IOException("Injected reply loss after real native journal commit");
      }
      @Override
      public void discard(Reservation value) throws IOException {
        nativeJournal.discard(value);
      }
    };
    DatacenterAsyncBacklog owner = new DatacenterAsyncBacklog(
        new DatacenterAsyncBacklog.Limits(16384, 4, Collections.singletonMap("dc2", 16384L)),
        lostReply);
    owner.reserve(allocation, 1);
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertEquals(1, cluster.getNamesystem(1).getDatacenterAsyncNamespace().allocations().size());
    assertThrows(IOException.class, () -> owner.seal(allocation, proposed,
        (id, uuid, storage) -> null));
    assertTrue(ns.getBlockManager().getStoredBlock(
        allocated.getBlock().getLocalBlock()).isComplete());
    assertEquals(1, ns.getDatacenterAsyncNamespace().records().size());
    DatacenterAsyncBacklog recovered = restore(ns);
    long beforeRetry = ns.getEditLog().getLastWrittenTxId();
    LocalBarrier original = recovered.seal(allocation, proposed, (id, uuid, storage) -> null);
    assertArrayEquals(proposed.toBytes(), original.toBytes());
    assertFalse(original.isSynced());
    assertEquals(beforeRetry, ns.getEditLog().getLastWrittenTxId());
    cluster.rollEditLogAndTail(0);
    cluster.getNamesystem(1).getEditLogTailer().doTailEdits();
    assertArrayEquals(proposed.toBytes(), cluster.getNamesystem(1).getDatacenterAsyncNamespace()
        .records().get(0).toBytes());
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
    fs.saveNamespace();
    fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
    fs.close();
    fs = null;
    cluster.restartNameNode(0);
    cluster.transitionToActive(0);
    FSNamesystem reloaded = cluster.getNamesystem(0);
    assertArrayEquals(proposed.toBytes(), reloaded.getDatacenterAsyncNamespace()
        .records().get(0).toBytes());
    INodeFile file = reloaded.getFSDirectory().getINode(FILE).asFile();
    assertTrue(file.isUnderConstruction());
    assertTrue(file.getLastBlock().isComplete(),
        "Persisted seal overrides native last-UC reconstruction");
    assertEquals(512, file.getLastBlock().getNumBytes());
    assertEquals(1536, reloaded.getFSDirectory().rootDir.getDirectoryWithQuotaFeature()
        .getSpaceConsumed().getStorageSpace());
    DatacenterAsyncBacklog afterImage = restore(reloaded);
    assertEquals(1536, afterImage.getPendingBytes(),
        "No fresh physical copies exist in this fixture");
    assertArrayEquals(original.toBytes(), afterImage.seal(allocation, proposed,
        (id, uuid, storage) -> null).toBytes());
    long currentEpoch = reloaded.getEditLog().getActiveQJMWriterEpoch();
    assertTrue(currentEpoch > epoch);
    long beforeStale = reloaded.getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, () -> afterImage.advanceAuthority(proposed.getIdentity(), epoch,
        (id, uuid, storage) -> null));
    assertEquals(beforeStale, reloaded.getEditLog().getLastWrittenTxId());
    restore(reloaded).advanceAuthority(proposed.getIdentity(), currentEpoch,
        (id, uuid, storage) -> null);
    assertEquals(currentEpoch, reloaded.getDatacenterAsyncNamespace().records().get(0)
        .getAuthorityEpoch());
    assertMissingSectionDoesNotLoseCommittedState(reloaded);

  }

  private void assertMissingSectionDoesNotLoseCommittedState(FSNamesystem ns) throws Exception {
    byte[] expected = ns.getDatacenterAsyncNamespace().records().get(0).toBytes();
    List<File> directories = new ArrayList<>();
    ns.getFSImage().getStorage().dirIterator()
        .forEachRemaining(sd -> directories.add(sd.getCurrentDir()));
    cluster.shutdownNameNode(0);
    int changed = 0;
    for (File directory : directories) {
      for (File image : directory.listFiles()) {
        if (image.getName().matches("fsimage_[0-9]+") && dropAsyncSection(image)) {
          changed++;
        }
      }
    }
    assertTrue(changed > 0);
    org.apache.hadoop.test.GenericTestUtils.LogCapturer capture =
        org.apache.hadoop.test.GenericTestUtils.LogCapturer.captureLogs(
            org.slf4j.LoggerFactory.getLogger(FSImage.class));
    try {
      try {
        cluster.restartNameNode(0);
        // Native fallback is safe only if journal replay restores the full graph.
        assertArrayEquals(expected, cluster.getNamesystem(0).getDatacenterAsyncNamespace()
            .records().get(0).toBytes());
      } catch (IOException refused) {
        assertTrue(capture.getOutput().contains("Missing async image section"),
            capture.getOutput());
      }
    } finally {
      capture.stopCapturing();
    }
  }

  private boolean dropAsyncSection(File image) throws Exception {
    byte[] bytes = Files.readAllBytes(image.toPath());
    int oldLength = ByteBuffer.wrap(bytes, bytes.length - 4, 4).getInt();
    FsImageProto.FileSummary original;
    try (RandomAccessFile file = new RandomAccessFile(image, "r")) {
      original = FSImageUtil.loadSummary(file);
    }
    FsImageProto.FileSummary.Builder revised = original.toBuilder().clearSections();
    boolean changed = false;
    for (FsImageProto.FileSummary.Section section : original.getSectionsList()) {
      if (section.getName().equals("DATACENTER_ASYNC")) {
        changed = true;
      } else {
        revised.addSections(section);
      }
    }
    if (!changed) {
      return false;
    }
    ByteArrayOutputStream footer = new ByteArrayOutputStream();
    revised.build().writeDelimitedTo(footer);
    ByteArrayOutputStream rebuilt = new ByteArrayOutputStream();
    rebuilt.write(bytes, 0, bytes.length - 4 - oldLength);
    footer.writeTo(rebuilt);
    rebuilt.write(ByteBuffer.allocate(4).putInt(footer.size()).array());
    Files.write(image.toPath(), rebuilt.toByteArray());
    MD5FileUtils.saveMD5File(image, MD5FileUtils.computeMd5ForFile(image));
    return true;
  }

  @Test
  public void testMissingSealWrongOwnerVersionAndRfFailBeforeNativeEdit() throws Exception {
    startAllocated();
    FSNamesystem ns = cluster.getNamesystem(0);
    long before = ns.getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class,
        () -> ns.getDatacenterAsyncNamespace().journal().reserve(allocation));
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      FSDirectory dir = ns.getFSDirectory();
      dir.writeLock();
      try {
        assertThrows(IOException.class, () -> FSDirXAttrOp.unprotectedSetXAttrsForEditLog(dir,
            dir.getINodesInPath("/", FSDirectory.DirOp.WRITE), Collections.singletonList(
                XAttrHelper.buildXAttr(DatacenterAsyncNamespace.SEAL_XATTR, new byte[]{1})),
            EnumSet.of(XAttrSetFlag.CREATE), -70),
            "Replay must reject an old SOURCE header even when the actual writer uses -71");
        assertFalse(ns.getDatacenterAsyncNamespace().hasImageSection());
      } finally {
        dir.writeUnlock();
      }
      ns.getEditLog().rollEditLog(-70);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testOldAsyncSegment");
    }
    long oldSegmentTxId = ns.getEditLog().getLastWrittenTxId();
    assertThrows(IOException.class, this::installPreparedMetadata,
        "Effective layout support alone cannot put a new seal in an old edit segment");
    assertEquals(oldSegmentTxId, ns.getEditLog().getLastWrittenTxId());
    assertFalse(ns.getDatacenterAsyncNamespace().hasImageSection());
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.getEditLog().rollEditLog(-71);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "testCurrentAsyncSegment");
    }
    installPreparedMetadata();
    before = ns.getEditLog().getLastWrittenTxId();
    ExtendedBlock wrong = new ExtendedBlock(allocated.getBlock());
    wrong.setGenerationStamp(wrong.getGenerationStamp() + 1);
    for (Reservation invalid : Arrays.asList(new Reservation(contract, fileId + 10000,
        allocated.getBlock(), 4096, 3, epoch, "a066eb52-bc16-4fe8-86c3-6f33c0e93db4"),
        new Reservation(contract, fileId, wrong, 4096, 3, epoch,
            "a066eb52-bc16-4fe8-86c3-6f33c0e93db4"),
        new Reservation(contract, fileId, allocated.getBlock(), 4096, 4, epoch,
            "a066eb52-bc16-4fe8-86c3-6f33c0e93db4"))) {
      assertThrows(IOException.class,
          () -> ns.getDatacenterAsyncNamespace().journal().reserve(invalid));
    }
    assertEquals(before, ns.getEditLog().getLastWrittenTxId());
    assertTrue(ns.getDatacenterAsyncNamespace().allocations().isEmpty());
  }

  @Test
  public void testRpcContextWaitsForActualCommitAndOrdinaryRpcStaysDeferred() throws Exception {
    startAllocated(true);
    installPreparedMetadata();
    FSNamesystem ns = cluster.getNamesystem(0);
    DatacenterAsyncBacklog owner = restore(ns);
    Server.Call metadataCall = mock(Server.Call.class);
    Server.Call ordinaryCall = mock(Server.Call.class);
    when(metadataCall.getProcessingDetails()).thenReturn(
        mock(org.apache.hadoop.ipc.ProcessingDetails.class));
    when(ordinaryCall.getProcessingDetails()).thenReturn(
        mock(org.apache.hadoop.ipc.ProcessingDetails.class));
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Runnable previous = DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(() -> {
      entered.countDown();
      try {
        if (!release.await(10, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Native journal test gate timed out");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(interrupted);
      }
    });
    ExecutorService threads = Executors.newSingleThreadExecutor();
    try {
      Future<Reservation> pending = threads.submit(() -> {
        Server.Call saved = Server.getCurCall().get();
        Server.getCurCall().set(metadataCall);
        try {
          return owner.reserve(allocation, 1);
        } finally {
          Server.getCurCall().set(saved);
        }
      });
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> pending.get(250, TimeUnit.MILLISECONDS),
          "The coordinator callback must not return merely because an RPC response is postponed");
      assertThrows(IOException.class, () -> owner.requireWritable(allocation));
      assertThrows(IOException.class,
          () -> ns.getDatacenterAsyncNamespace().committedSnapshot(),
          "A live unsynced graph cannot be treated as a committed recovery snapshot");
      assertThrows(IOException.class, () -> restore(ns),
          "Atomic runtime recovery must refuse native edits whose sync is still pending");
      ns.readLock(RwLockMode.GLOBAL);
      try {
        assertThrows(IOException.class, () -> ns.getDatacenterAsyncNamespace().validateAll(false),
            "Checkpoint validation must reject an unsynced async graph");
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "unsyncedAsyncCheckpointControl");
      }
      Server.Call saved = Server.getCurCall().get();
      Server.getCurCall().set(ordinaryCall);
      try {
        ns.writeLock(RwLockMode.GLOBAL);
        try {
          ns.getEditLog().logGenerationStamp(
              ns.getBlockManager().getBlockIdManager().getGenerationStamp());
        } finally {
          ns.writeUnlock(RwLockMode.GLOBAL, "ordinaryRpcDeferredControl");
        }
        ns.getEditLog().logSync();
      } finally {
        Server.getCurCall().set(saved);
      }
      verify(ordinaryCall).postponeResponse();
      verify(ordinaryCall, never()).sendResponse();
      release.countDown();
      pending.get(10, TimeUnit.SECONDS);
      owner.requireWritable(allocation);
      assertEquals(1, ns.getDatacenterAsyncNamespace().allocations().size());
      verify(metadataCall, never()).postponeResponse();
      verify(ordinaryCall, timeout(5000)).sendResponse();
    } finally {
      release.countDown();
      DatacenterAsyncEditLogOp.setBeforeNativeWriteForTests(previous);
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testBoundedNativeEventAndLegacyLayoutRejection() throws Exception {
    DatacenterAsyncContract policy = DatacenterAsyncContract.create(
        DatacenterFilePolicy.synchronous("dc1", 1, Collections.singletonList("dc2")),
        1, DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
    Reservation value = new Reservation(policy, 41, new ExtendedBlock("BP-native", 101, 0, 7),
        4096, 2, 1, "a066eb52-bc16-4fe8-86c3-6f33c0e93db4");
    DatacenterAsyncEditLogOp event = DatacenterAsyncEditLogOp.reservation(value, false);
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    event.writeFields(new DataOutputStream(buffer), -71);
    byte[] encoded = buffer.toByteArray();
    DatacenterAsyncEditLogOp parsed = new DatacenterAsyncEditLogOp();
    parsed.readFields(new DataInputStream(new ByteArrayInputStream(encoded)), -71);
    assertArrayEquals(value.toBytes(), parsed.reservation().toBytes());
    assertThrows(IOException.class, () -> event.writeFields(new DataOutputStream(
        new ByteArrayOutputStream()), -70));
    assertThrows(IOException.class, () -> parsed.readFields(new DataInputStream(
        new ByteArrayInputStream(encoded)), -70));
    byte[] oversized = new byte[]{1, 127, -1, -1, -1};
    assertThrows(IOException.class, () -> parsed.readFields(new DataInputStream(
        new ByteArrayInputStream(oversized)), -71));
  }
}
