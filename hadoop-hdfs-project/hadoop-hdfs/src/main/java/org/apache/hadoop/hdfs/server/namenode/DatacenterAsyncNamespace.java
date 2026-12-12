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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTargetEvidence;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterBarrier;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAuthorization;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementRecovery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementFinish;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReclaimed;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbortIntent;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbort;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeStorageInfo;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.fs.XAttrSetFlag;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest;
import org.apache.hadoop.hdfs.protocol.datatransfer.DataTransferProtoUtil;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BaseHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.ClientOperationHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixDelivery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixRecord;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncPrefixRecordProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterFilePolicyProto;
import org.apache.hadoop.hdfs.server.namenode.NameNode.OperationCategory;
import org.apache.hadoop.hdfs.util.RwLockMode;

/** Native metadata owner. Public async file/pipeline admission is still absent. */
final class DatacenterAsyncNamespace {
  static final String SEAL_XATTR = "system.hdfs.multidc.async.namespace";
  private static final byte[] VERSION = {1};
  private static final int IMAGE_MAGIC = 0x41425331;
  private static final int BLOCK_RELEASE_IMAGE_VERSION = 22;
  private static final int BLOCK_RELEASE_JOBS_IMAGE_VERSION = 23;
  private final FSNamesystem ns;
  // Synchronized by native GLOBAL lock; the checkpoint coordinator holds its read lock.
  private final java.util.NavigableMap<String, DatacenterAsyncEditLogOp> graph = new TreeMap<>();
  // Native last-reference removals, kept independently of delivery and writer history.
  private final Map<Long, BlockRelease> blockReleases = new TreeMap<>();
  private final java.util.NavigableMap<String, BlockReleaseJob> blockReleaseJobs = new TreeMap<>();
  private final java.util.NavigableMap<String, org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt> deliveries = new TreeMap<>();
  private final java.util.NavigableMap<String, DatacenterAsyncPrefixDelivery> prefixDeliveries =
      new TreeMap<>();
  private static final int MAX_PREPARED_DELIVERIES = 1024;
  static final String PREPARED_ADMISSION_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_DELIVERY_MAX_PREPARED_ATTEMPTS;
  private final int preparedAdmission;
  // Historical prefix facts remain persisted, but only growing sources occupy live capacity.
  private int openPrefixCredits;

  // NameNode-local diagnostics sampled during allocation, under the GLOBAL write lock.
  private long writeBacklogCapacityRejections;
  private Map<String, Object> lastWriteBacklogSample = Collections.emptyMap();

  /** Volatile readiness only. Never persisted or reused as a continuing write lease. */
  private static final class DatanodeInstallation {
    private final byte[] witness;
    private final String boot;
    private final int freshWriterProtocol;
    private DatanodeInstallation(byte[] witness, String boot, int freshWriterProtocol) {
      this.witness = witness.clone();
      this.boot = boot;
      this.freshWriterProtocol = freshWriterProtocol;
    }
  }
  private final java.util.concurrent.ConcurrentMap<String, DatanodeInstallation> installations =
      new java.util.concurrent.ConcurrentHashMap<>();

  private long lastMutationTx;

  DatacenterAsyncNamespace(FSNamesystem ns) {
    this(ns, MAX_PREPARED_DELIVERIES);
  }

  DatacenterAsyncNamespace(FSNamesystem ns, int preparedAdmission) {
    this.ns = ns;
    if (preparedAdmission < 1 || preparedAdmission > MAX_PREPARED_DELIVERIES) {
      throw new IllegalArgumentException("Invalid " + PREPARED_ADMISSION_KEY + ": "
          + preparedAdmission);
    }
    this.preparedAdmission = preparedAdmission;
  }

  static int preparedAdmission(org.apache.hadoop.conf.Configuration conf) {
    return conf.getInt(PREPARED_ADMISSION_KEY, MAX_PREPARED_DELIVERIES);
  }

  private boolean mayAdmitDelivery(String slot, boolean growing) {
    return (deliveries.containsKey(slot)
        || deliveries.size() < preparedAdmission)
        && (!growing || prefixDeliveries.containsKey(slot)
            || openPrefixCredits < MAX_PREPARED_DELIVERIES);
  }

  static void validateSeal(XAttr seal) throws IOException {
    if (!Arrays.equals(VERSION, seal.getValue())) {
      throw new IOException("Unsupported async namespace seal");
    }
  }

  static DatacenterAsyncContract asyncProfile(List<XAttr> attributes) throws IOException {
    if (attributes != null) {
      for (XAttr attribute : attributes) {
        if (DatacenterFilePolicy.XATTR_NAME.equals(XAttrHelper.getPrefixedName(attribute))) {
          byte[] bytes = attribute.getValue();
          if (bytes == null || bytes.length == 0
              || bytes.length > DatacenterFilePolicy.MAX_ENCODED_LENGTH) {
            throw new IOException("Unsupported datacenter file profile");
          }
          DatacenterFilePolicyProto p = DatacenterFilePolicyProto.parseFrom(bytes);
          if (p.getFormatVersion() == DatacenterAsyncContract.FORMAT_VERSION) {
            return DatacenterAsyncContract.fromBytes(bytes);
          }
        }
      }
    }
    return null;
  }

  static boolean hasAsyncMetadata(List<XAttr> attributes) throws IOException {
    if (attributes != null) {
      for (XAttr attribute : attributes) {
        if (SEAL_XATTR.equals(XAttrHelper.getPrefixedName(attribute))) {
          return true;
        }
      }
    }
    return asyncProfile(attributes) != null;
  }

  private final java.util.NavigableMap<String, DatacenterAsyncRetirementReservation> retirements =
      new TreeMap<>();

  private final java.util.Map<String, DatacenterAsyncRetirementAuthorization>
      retirementAuthorizations = new TreeMap<>();

  private final java.util.Map<String, DatacenterAsyncRetirementRecovery> retirementRecoveries =
      new TreeMap<>();

  private final java.util.Map<String, DatacenterAsyncRetirementFinish> retirementFinishes =
      new TreeMap<>();
  // Derived index only; rebuilt from the permanent migration lineage on replay/load.
  private boolean loadingSuccessorSealImage;
  private boolean loadingWriterChainImage;
  private final java.util.Map<String, String> writerActivationTargets = new java.util.HashMap<>();
  // Permanent OLD source -> accepted namespace migration. Retained after graph rekeying.
  private final java.util.Map<String, DatacenterAsyncWriterReady> writerReady =
      new java.util.TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncWriterAdoptionOutcome> writerActivations =
      new java.util.TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncWriterAdoptionOutcome> writerOutcomes =
      new TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncWriterTarget> writerTargets = new TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncWriterSuccessor> writerSuccessors =
      new TreeMap<>();
  private final java.util.NavigableMap<String, DatacenterAsyncWriterBarrier> writerBarriers =
      new TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncWriterRecovery> writerRecoveries =
      new java.util.LinkedHashMap<>();

  private final java.util.Map<String, DatacenterAsyncRetirementAbortIntent> retirementAbortIntents =
      new TreeMap<>();
  private final java.util.Map<String, DatacenterAsyncRetirementAbort> retirementAborts =
      new TreeMap<>();

  private final java.util.Map<String, DatacenterAsyncRetirementReclaimed> retirementReclaimed =
      new TreeMap<>();

  // Derived index only: rebuilt by ordered FINISH/completion replay, never an authority.
  private final java.util.NavigableMap<String, DatacenterAsyncRetirementFinish> reclamationQueue =
      new TreeMap<>();
  // Counts unfinished physical cleanup by native file/block ID, across generations.
  private final Map<String, Integer> pendingReclamationsByBlock = new java.util.HashMap<>();

  // Monotonic suppression only, NOT a grant. BM may read it without taking GLOBAL under BM locks.
  private final java.util.Set<List<String>> retiredReplicaIndex =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  boolean isRetiredReplica(ExtendedBlock block, String uuid) {
    return block != null && uuid != null && retiredReplicaIndex.contains(Arrays.asList(
        block.getBlockPoolId(), Long.toString(block.getBlockId()), uuid));
  }

  private void applyRetirementFinish(DatacenterAsyncRetirementFinish value, boolean image)
      throws IOException {
    var origin = value.getRecovery().getOrigin();
    var id = origin.getReservation().getSource().getIdentity();
    key(id.getFileId(), id.getBlock()); // Historical ledger may outlive newer graph versions.
    if (retirementAborts.containsKey(value.getOperationId())) {
      throw new IOException("Aborted operation cannot also finish quarantine");
    }
    var old = retirementFinishes.get(value.getOperationId());
    if (old != null) {
      if (image || !Arrays.equals(old.toBytes(), value.toBytes())) {
        throw new IOException("Duplicate/conflicting retirement finish");
      }
      return;
    }
    String slot = retirementKey(id.getFileId(), id.getBlock());
    if (!image) {
      requireRetirementRecoverySource(value.getRecovery());
      var current = retirementRecoveries.get(slot);
      if (current == null || !Arrays.equals(current.toBytes(), value.getRecovery().toBytes())) {
        throw new IOException("Retirement finish no longer owns the recovery head");
      }
    } else {
      var pending = retirements.get(slot);
      if (pending != null && pending.getOperationId().equals(value.getOperationId())) {
        throw new IOException("Finish image also contains the same active operation");
      }
    }
    String uuid = origin.getReservation().getMembers().get(0).getDatanodeUuid();
    retiredReplicaIndex.add(List.of(id.getBlock().getBlockPoolId(),
        Long.toString(id.getBlock().getBlockId()), uuid));
    retirementFinishes.put(value.getOperationId(), value);
    reclamationQueue.put(value.getOperationId(), value);
    pendingReclamationsByBlock.merge(slot, 1, Integer::sum);
    if (!image) {
      retirementRecoveries.remove(slot);
      retirementAuthorizations.remove(slot);
      retirements.remove(slot);
    }
  }

  private void applyRetirementReclaimed(DatacenterAsyncRetirementReclaimed value, boolean image)
      throws IOException {
    var finish = retirementFinishes.get(value.getOperationId());
    if (finish == null || !Arrays.equals(finish.toBytes(), value.getFinish().toBytes())) {
      throw new IOException("Reclaimed record has no exact committed FINISH");
    }
    var old = retirementReclaimed.get(value.getOperationId());
    if (old != null && (image || !Arrays.equals(old.toBytes(), value.toBytes()))) {
      throw new IOException("Duplicate or conflicting reclaimed record");
    }
    var id = finish.getRecovery().getOrigin().getReservation().getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    retirementReclaimed.put(value.getOperationId(), value);
    reclamationQueue.remove(value.getOperationId());
    pendingReclamationsByBlock.compute(slot, (key, pending) -> pending == 1 ? null : pending - 1);
  }

  private void requireAbortSource(DatacenterAsyncRetirementAbortIntent value) throws IOException {
    requireRetirementAuthorizationSource(value.getOrigin());
    var id = value.getOrigin().getReservation().getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var base = retirementAuthorizations.get(slot);
    if (base == null || !Arrays.equals(base.toBytes(), value.getOrigin().toBytes())
        || retirementRecoveries.containsKey(slot)) {
      throw new IOException("Abort intent lost its frozen base or quarantine recovery owns it");
    }
  }

  private void applyAbortIntent(DatacenterAsyncRetirementAbortIntent value, boolean rebase,
      boolean image) throws IOException {
    requireAbortSource(value);
    var id = value.getOrigin().getReservation().getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var previous = retirementAbortIntents.get(slot);
    if (image) {
      if (previous != null) {
        throw new IOException("Duplicate abort intent image fact");
      }
    } else if (rebase) {
      value.requireSuccessor(previous);
    } else if (previous == null ? value.getRevision() != 1
        : !Arrays.equals(previous.toBytes(), value.toBytes())) {
      throw new IOException("Abort intent requires explicit revision transition");
    }
    retirementAbortIntents.put(slot, value);
  }

  private void applyRetirementAbort(DatacenterAsyncRetirementAbort value, boolean image)
      throws IOException {
    var intent = value.getIntent();
    var reservation = intent.getOrigin().getReservation();
    var id = reservation.getSource().getIdentity();
    key(id.getFileId(), id.getBlock()); // History may outlive later graph versions.
    var old = retirementAborts.get(value.getOperationId());
    if (old != null) {
      if (image || !Arrays.equals(old.toBytes(), value.toBytes())) {
        throw new IOException("Duplicate/conflicting retirement abort");
      }
      return;
    }
    if (retirementFinishes.containsKey(value.getOperationId())) {
      throw new IOException("Finished operation cannot also be aborted");
    }
    String slot = retirementKey(id.getFileId(), id.getBlock());
    if (image) {
      var pending = retirements.get(slot);
      if (pending != null && pending.getOperationId().equals(value.getOperationId())) {
        throw new IOException("Abort image also contains the same active operation");
      }
    } else {
      requireAbortSource(intent);
      var current = retirementAbortIntents.get(slot);
      if (current == null || !Arrays.equals(current.toBytes(), intent.toBytes())) {
        throw new IOException("Abort no longer owns the persisted intent head");
      }
      retirementAbortIntents.remove(slot);
      retirementAuthorizations.remove(slot);
      retirements.remove(slot);
    }
    retirementAborts.put(value.getOperationId(), value); // No replica suppression for cancellation.
  }

  private void requireRetirementRecoverySource(DatacenterAsyncRetirementRecovery value)
      throws IOException {
    var origin = value.getOrigin();
    requireRetirementAuthorizationSource(origin);
    var id = origin.getReservation().getSource().getIdentity();
    var stored = retirementAuthorizations.get(retirementKey(id.getFileId(), id.getBlock()));
    if (stored == null || !Arrays.equals(stored.toBytes(), origin.toBytes())) {
      throw new IOException("Recovery lost its exact persisted base authorization");
    }
  }

  private void applyRetirementRecovery(DatacenterAsyncRetirementRecovery value,
      boolean reauthorize, boolean image) throws IOException {
    requireRetirementRecoverySource(value);
    var id = value.getOrigin().getReservation().getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var previous = retirementRecoveries.get(slot);
    if (image) {
      if (previous != null) {
        throw new IOException("Duplicate recovery image fact");
      }
    } else if (reauthorize) {
      value.requireSuccessor(previous);
    } else if (previous == null ? value.getRevision() != 1
        : !Arrays.equals(previous.toBytes(), value.toBytes())) {
      throw new IOException("Recovery requires an explicit revision transition");
    }
    if (image && retirementAbortIntents.containsKey(slot)) {
      throw new IOException("Recovery image conflicts with abort intent");
    }
    // Fresh marked status23 + survivor19 admission permits this transition. A late24
    // cannot undo the permanent DN marker, so marker-first can safely recover to FINISH.
    retirementAbortIntents.remove(slot);
    retirementRecoveries.put(slot, value);
  }

  private void requireRetirementAuthorizationSource(DatacenterAsyncRetirementAuthorization value)
      throws IOException {
    var reservation = value.getReservation();
    var id = reservation.getSource().getIdentity();
    var stored = retirements.get(retirementKey(id.getFileId(), id.getBlock()));
    if (stored == null || !Arrays.equals(stored.toBytes(), reservation.toBytes())) {
      throw new IOException("Retirement authorization lost its exact unresolved reservation");
    }
    requireRetirementSource(reservation);
  }

  private void applyRetirementAuthorization(DatacenterAsyncRetirementAuthorization value,
      boolean reauthorize, boolean image) throws IOException {
    requireRetirementAuthorizationSource(value);
    var id = value.getReservation().getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    if (retirementRecoveries.containsKey(slot) || retirementAbortIntents.containsKey(slot)) {
      throw new IOException("Recovery head blocks replacing its base authorization");
    }
    var old = retirementAuthorizations.get(slot);
    if (!image) {
      if (reauthorize) {
        value.requireSuccessor(old);
      } else if (old == null ? value.getRevision() != 1
          : !Arrays.equals(old.toBytes(), value.toBytes())) {
        throw new IOException("Retirement authorization needs explicit revision transition");
      }
    } else if (old != null) {
      throw new IOException("Duplicate retirement authorization image fact");
    }
    retirementAuthorizations.put(slot, value);
  }

  private String retirementKey(long fileId, ExtendedBlock block) throws IOException {
    key(fileId, block); // Validate namespace pool; one unresolved operation spans all GS versions.
    return fileId + ":" + block.getBlockId();
  }

  private void requireNoRetirement(long fileId, ExtendedBlock block) throws IOException {
    if (retirements.containsKey(retirementKey(fileId, block))) {
      throw new IOException("Unresolved retirement blocks mutation/delivery of this block");
    }
  }

  private void requireRetirementSource(DatacenterAsyncRetirementReservation value)
      throws IOException {
    if (isRetiredReplica(value.getSource().getIdentity().getBlock(),
        value.getMembers().get(0).getDatanodeUuid())
        || retirementFinishes.containsKey(value.getOperationId())
        || retirementAborts.containsKey(value.getOperationId())) {
      throw new IOException("Retirement operation/target is already finished");
    }
    var source = value.getSource();
    var id = source.getIdentity();
    var current = graph.get(key(id.getFileId(), id.getBlock()));
    if (current == null || current.record() == null
        || !Arrays.equals(current.record().toBytes(), source.toBytes())) {
      throw new IOException("Retirement lost its exact sealed source");
    }
    for (var attempt : deliveries.values()) {
      if (key(attempt.getReservation().getFileId(), attempt.getBlock())
          .equals(key(id.getFileId(), id.getBlock()))) {
        throw new IOException("Retirement conflicts with unresolved delivery");
      }
    }
  }

  private void requireRetirementCompatible(long fileId, ExtendedBlock block,
      DatacenterAsyncBlockRecord record) throws IOException {
    var retiring = retirements.get(retirementKey(fileId, block));
    if (retiring != null && (record == null
        || !Arrays.equals(retiring.getSource().toBytes(), record.toBytes()))) {
      throw new IOException("Unresolved retirement prevents changing the sealed source");
    }
  }

  private void applyRetirement(DatacenterAsyncRetirementReservation value) throws IOException {
    requireRetirementSource(value);
    var id = value.getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var old = retirements.get(slot);
    if (old != null && !Arrays.equals(old.toBytes(), value.toBytes())) {
      throw new IOException("Retirement requires explicit reconciliation before replacement");
    }
    if (old == null && retirements.size() >= MAX_PREPARED_DELIVERIES) {
      throw new IOException("Retirement reservation capacity reached");
    }
    retirements.put(slot, value);
  }

  private void applyUnauthorizedRetirementDiscard(DatacenterAsyncRetirementReservation value)
      throws IOException {
    var id = value.getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var current = retirements.get(slot);
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || retirementAuthorizations.containsKey(slot)) {
      throw new IOException("Discard requires the exact unauthorized retirement reservation");
    }
    retirements.remove(slot);
  }

  private boolean sealed() throws IOException {
    XAttrFeature feature = ns.getFSDirectory().rootDir.getXAttrFeature();
    XAttr value = feature == null ? null : feature.getXAttr(SEAL_XATTR);
    if (value == null) {
      return false;
    }
    validateSeal(value);
    return true;
  }

  /** Called under the namespace write lock, before the active starts accepting writes. */
  void activateOnPromotion() throws IOException {
    if (sealed()) {
      return;
    }
    FSEditLog editLog = ns.getEditLog();
    if (!ns.isHaEnabled() || editLog.getActiveQJMWriterEpoch() <= 0
        || !ns.isUpgradeFinalized() || ns.isRollingUpgrade()) {
      throw new IOException("Async activation requires finalized HDFS HA with a QJM writer");
    }
    FSDirectory dir = ns.getFSDirectory();
    List<XAttr> marker = Collections.singletonList(XAttrHelper.buildXAttr(SEAL_XATTR, VERSION));
    dir.writeLock();
    try {
      FSDirXAttrOp.unprotectedSetXAttrs(dir, dir.getINodesInPath("/", FSDirectory.DirOp.WRITE),
          marker, EnumSet.of(XAttrSetFlag.CREATE));
      editLog.logSetXAttrs("/", marker, false);
    } finally {
      dir.writeUnlock();
    }
    editLog.logSyncAll();
  }

  void requireLegacyUpgradeAllowed() throws IOException {
    if (sealed()) {
      throw new IOException("Async namespace requires a feature-aware upgrade/rollback workflow");
    }
  }

  void requireNewAsyncFile() throws IOException {
    ns.requireEffectiveLayoutVersionForFeature(
        NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE);
    DatacenterAsyncEditLogOp.requireLayout(ns.getEditLog().getCurrentSegmentLayoutVersion());
    if (!sealed()) {
      throw new IOException("Async file creation requires explicit namespace format activation");
    }
  }

  void requireSealedAttributes(List<XAttr> attributes) throws IOException {
    if (asyncProfile(attributes) != null && !sealed()) {
      throw new IOException("Unsupported datacenter file profile: async namespace is not sealed");
    }
  }

  DatacenterAsyncBacklog.Journal journal() {
    return new DatacenterAsyncBacklog.Journal() {
      @Override
      public void reserve(Reservation value) throws IOException {
        write(DatacenterAsyncEditLogOp.reservation(value, false));
      }
      @Override
      public void record(DatacenterAsyncBlockRecord value) throws IOException {
        write(DatacenterAsyncEditLogOp.record(value));
      }
      @Override
      public void discard(Reservation value) throws IOException {
        write(DatacenterAsyncEditLogOp.reservation(value, true));
      }
    };
  }

  /** Internal bootstrap witness only. No RPC/client async admission is exposed. */
  byte[] confirmDatanodeAuthority(String datanodeUuid, String challenge, long deadline)
      throws IOException {
    if (datanodeUuid == null || datanodeUuid.isEmpty() || datanodeUuid.length() > 256
        || challenge == null || deadline <= org.apache.hadoop.util.Time.now()
        || Thread.currentThread().isInterrupted()) {
      throw new IOException("Invalid async DN authority request/deadline");
    }
    try {
      if (!java.util.UUID.fromString(challenge).toString().equals(challenge)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid async DN bootstrap challenge", invalid);
    }
    ns.checkOperation(OperationCategory.WRITE);
    var confirmed = confirmAuthorityOutsideNamespaceLock(challenge);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      if (deadline <= org.apache.hadoop.util.Time.now() || ns.isInSafeMode() || !sealed()) {
        throw new IOException("Async bootstrap requires writable sealed namespace");
      }
      ns.requireEffectiveLayoutVersionForFeature(
          NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE);
      DatacenterAsyncEditLogOp.requireLayout(ns.getEditLog().getCurrentSegmentLayoutVersion());
      requireCommittedGraph();
      org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor dn = ns.getBlockManager()
          .getDatanodeManager().getDatanode(datanodeUuid);
      if (dn == null || !dn.isAlive()) {
        throw new IOException("Async authority receiver is not a live registered DataNode");
      }
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager keys =
          ns.getBlockManager().getBlockTokenSecretManager();
      if (keys == null) {
        throw new IOException("Async bootstrap requires native block keys");
      }
      if (Thread.currentThread().isInterrupted()
          || ns.getEditLog().getActiveQJMWriterEpoch() != confirmed.getWriterEpoch()) {
        throw new IOException("Async authority changed during quorum confirmation");
      }
      byte[] witness = keys.generateDatacenterAsyncAuthorityProof(datanodeUuid, challenge,
          confirmed.getWriterEpoch(), confirmed.getSyncedTxId(), deadline);
      // A signed NN witness is only PENDING. A distinct authenticated DN round trip
      // must acknowledge its durable floor and drained older mutations first.
      installations.put(datanodeUuid, new DatanodeInstallation(witness, null, 0));
      return witness;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "confirmAsyncDatanodeAuthority");
    }
  }

  void forgetDatanodeInstallation(String uuid) {
    if (uuid != null) {
      installations.remove(uuid);
    }
  }

  void confirmDatanodeInstallation(String uuid, String boot, byte[] witness) throws IOException {
    confirmDatanodeInstallation(uuid, boot, witness, 0);
  }

  void confirmDatanodeInstallation(String uuid, String boot, byte[] witness,
      int freshWriterProtocol) throws IOException {
    if (freshWriterProtocol < 0 || freshWriterProtocol > 1) {
      throw new IOException("Unsupported fresh async writer protocol");
    }
    try {
      if (boot == null || !java.util.UUID.fromString(boot).toString().equals(boot)) {
        throw new IllegalArgumentException("Noncanonical DN boot identity");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid DN boot identity", invalid);
    }
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      if (ns.isInSafeMode() || !sealed()) {
        throw new IOException("DN installation acknowledgement requires writable sealed namespace");
      }
      requireCommittedGraph();
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof decoded =
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof
              .fromBytes(witness);
      var verified = ns.getBlockManager().getBlockTokenSecretManager()
          .verifyDatacenterAsyncAuthorityProof(witness);
      verified.requireScope(ns.getBlockPoolId(), uuid, decoded.getChallenge());
      if (verified.getEpoch() != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("DN installation acknowledges a different NN epoch");
      }
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      if (dn == null || !dn.isAlive()) {
        throw new IOException("DN installation receiver is not live and registered");
      }
      DatanodeInstallation pending = installations.get(uuid);
      if (pending == null || !java.security.MessageDigest.isEqual(pending.witness, witness)
          || (pending.boot != null && (!pending.boot.equals(boot)
              || pending.freshWriterProtocol != freshWriterProtocol))) {
        throw new IOException("Stale or different DN bootstrap/boot acknowledgement");
      }
      if (pending.boot == null && !installations.replace(uuid, pending,
          new DatanodeInstallation(witness, boot, freshWriterProtocol))) {
        throw new IOException("DN bootstrap changed during installation acknowledgement");
      }
      if (pending.boot == null) {
        deliveryInventoryRevision.incrementAndGet();
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "confirmAsyncDatanodeInstallation");
    }
  }

  /** Point-in-time readiness prerequisite; caller still owes native write/commit authority. */
  String installedDatanodeBoot(String uuid, long epoch) throws IOException {
    return installedDatanodeBoot(uuid, epoch, false);
  }

  private String installedDatanodeBoot(String uuid, long epoch, boolean retryPendingInstallation)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      DatanodeInstallation state = installations.get(uuid);
      if (ns.isInSafeMode() || !sealed() || dn == null || !dn.isAlive()
          || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("No installed DN boot at current native epoch");
      }
      if (state == null || state.boot == null
          || org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof
              .fromBytes(state.witness).getEpoch() != epoch) {
        if (retryPendingInstallation) {
          throw new org.apache.hadoop.hdfs.protocol.DatacenterAsyncWriterRefreshException(
              "Waiting for writer freeze DataNode installation in the current epoch");
        }
        throw new IOException("No installed DN boot at current native epoch");
      }
      return state.boot;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getAsyncInstalledDatanodeBoot");
    }
  }

  String installedFreshWriterBoot(String uuid, long epoch) throws IOException {
    return installedFreshWriterBoot(uuid, epoch, false);
  }

  private String installedFreshWriterBoot(String uuid, long epoch,
      boolean retryPendingInstallation) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      String boot = installedDatanodeBoot(uuid, epoch, retryPendingInstallation);
      var installed = installations.get(uuid);
      if (installed == null || !boot.equals(installed.boot)
          || installed.freshWriterProtocol != 1 || installations.get(uuid) != installed) {
        throw new IOException("DN acknowledged fencing but not the fresh async writer protocol");
      }
      return boot;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getAsyncFreshWriterBoot");
    }
  }

  String installedDatanodeObservation(String uuid, long epoch) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      String boot = installedDatanodeBoot(uuid, epoch);
      DatanodeInstallation current = installations.get(uuid);
      if (current == null || !boot.equals(current.boot)) {
        throw new IOException("DN observation changed or is pending installation");
      }
      var proof = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof
          .fromBytes(current.witness);
      if (proof.getEpoch() != epoch || installations.get(uuid) != current) {
        throw new IOException("DN installation changed during observation lookup");
      }
      return proof.getChallenge();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getAsyncDatanodeObservation");
    }
  }

  /** Internal only;RPC caller must authenticate file/lease ownership before invoking this. */
  byte[] issueInitialWriterGrant(Reservation reservation, boolean sync, long deadline)
      throws IOException {
    return issueReservedGrant(reservation, sync, deadline, false);
  }

  /** Read-only inspection of a historical source;never reopens a packet writer after failover. */
  byte[] issueSourceInspectionGrant(Reservation reservation, boolean sync, long deadline)
      throws IOException {
    boolean force = sync || (reservation != null && reservation.getContract().isHflushLocalSync());
    return issueReservedGrant(reservation, force, deadline, true);
  }

  /** Probe without namespace locks; callers must revalidate state/epoch after reacquiring. */
  private org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary
      confirmAuthorityOutsideNamespaceLock(String receiver) throws IOException {
    if (ns.hasReadLock(RwLockMode.GLOBAL) || ns.hasWriteLock(RwLockMode.GLOBAL)) {
      throw new IOException("Async quorum confirmation requires no namespace lock");
    }
    ns.checkOperation(OperationCategory.WRITE);
    return ns.getEditLog().confirmAutonomousReadBoundary(ns.getBlockPoolId(), receiver,
        ns.getEditLog().getSyncTxId());
  }

  private byte[] issueReservedGrant(Reservation reservation, boolean sync, long deadline,
      boolean inspection) throws IOException {
    if (reservation == null || reservation.getPipelineIntent() == null
        || deadline <= org.apache.hadoop.util.Time.now()) {
      throw new IOException("Committed native pipeline intent and live deadline required");
    }
    ns.checkOperation(OperationCategory.WRITE);
    var boundary = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString());
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      if (deadline <= org.apache.hadoop.util.Time.now() || ns.isInSafeMode() || !sealed()) {
        throw new IOException("Grant issuance requires writable sealed namespace");
      }
      requireCommittedGraph();
      if (!inspection) {
        requireNoWriterRecovery(reservation.getFileId(), reservation.getAllocatedBlock());
      }
      var old = graph.get(key(reservation.getFileId(), reservation.getAllocatedBlock()));
      var retained = old == null ? null : old.record() == null ? old.reservation()
          : old.record().getReservation();
      if (retained == null
          || !java.util.Arrays.equals(retained.toBytes(), reservation.toBytes())) {
        throw new IOException("No matching committed native reservation for grant");
      }
      var block = ns.getBlockManager().getStoredBlock(
          reservation.getAllocatedBlock().getLocalBlock());
      INode inode = ns.getFSDirectory().getInode(reservation.getFileId());
      if (block == null || inode == null || !inode.isFile()
          || block.getBlockCollectionId() != reservation.getFileId()
          || block.getGenerationStamp() != reservation.getAllocatedBlock().getGenerationStamp()
          || !reservation.getContract().equals(asyncProfile(XAttrStorage.readINodeXAttrs(inode)))
          || inode.asFile().getFileReplication() != reservation.getReplication()) {
        throw new IOException("Native file/block contract changed before grant");
      }
      long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
      var intent = reservation.getPipelineIntent();
      if (!inspection) {
        if (block.isComplete() || old.record() != null) {
          throw new IOException("Completed async block cannot obtain fresh writer admission");
        }
        if (epoch != reservation.getAuthorityEpoch() || epoch != intent.getAuthorityEpoch()) {
          throw new IOException("Initial writer cannot reuse an old epoch intent");
        }
        var policy = ns.getBlockManager().getBlockPlacementPolicy();
        if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
            .BlockPlacementPolicyDatacenter)) {
          throw new IOException("Initial async writer requires native datacenter placement");
        }
        for (var member : intent.getMembers()) {
          var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
          ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter) policy)
              .validateAsyncIntentStorage(reservation.getContract(), member,
                  dn == null ? null : dn.getStorageInfo(member.getStorageId()));
          if (!member.getBootId().equals(installedFreshWriterBoot(
              member.getDatanodeUuid(), epoch))) {
            throw new IOException("Initial pipeline no longer matches installed native DN boots");
          }
        }
      }
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      if (keys == null) {
        throw new IOException("Native block keys required for grant");
      }
      if (boundary.getWriterEpoch() != epoch
          || ns.getEditLog().getActiveQJMWriterEpoch() != epoch) {
        throw new IOException("Native quorum authority changed during grant issuance");
      }
      boolean force = sync || reservation.getContract().isHflushLocalSync();
      var claim = inspection
          ? org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
              .sourceInspectionGrant(intent, epoch, force)
          : org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.writeAttemptGrant(
              intent, force);
      return keys.generateDatacenterAsyncProof(claim, deadline);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueAsyncReservedGrant");
    }
  }

  @FunctionalInterface
  interface PrefixAdmission {
    void check() throws IOException;
  }

  void requireNoWriterRecovery(long fileId, ExtendedBlock block) throws IOException {
    String slot = key(fileId, block);
    if (writerRecoveries.containsKey(slot)) {
      throw new IOException("Writer recovery owns this exact block; old mutation refused");
    }
    if (writerActivationTargets.containsKey(slot)) {
      throw new IOException("Migrated writer requires explicit native publication");
    }
  }

  private void validateWriterRecoverySource(DatacenterAsyncWriterRecovery value)
      throws IOException {
    var source = value.getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    String predecessor = writerActivationTargets.get(slot);
    var old = graph.get(slot);
    if (predecessor != null) {
      requireRepeatedWriterCheckpoint(value, predecessor);
    }
    var migrated = writerActivations.get(slot);
    if (old == null && migrated != null) {
      if (!Arrays.equals(migrated.getTarget().getDecision().getHead().toBytes(), value.toBytes())) {
        throw new IOException("Migration changes its frozen original writer head");
      }
      validateWriterActivationGraph(migrated);
      return;
    }
    if (old == null || old.record() != null || old.reservation() == null
        || !Arrays.equals(old.reservation().toBytes(), source.toBytes())
        || ((old.prefix() == null) != (value.getPrefix() == null))
        || (old.prefix() != null
            && !Arrays.equals(old.prefix().toBytes(), value.getPrefix().toBytes()))) {
      throw new IOException("Writer recovery lost its frozen allocation/confirmed prefix");
    }
  }

  private void requireRepeatedWriterCheckpoint(DatacenterAsyncWriterRecovery value,
      String predecessor) throws IOException {
    var ready = writerReady.get(predecessor);
    var outcome = writerOutcomes.get(predecessor);
    var prefix = value.getPrefix();
    if (prefix == null || ready == null || outcome == null
        || !Arrays.equals(ready.outcome().toBytes(), outcome.toBytes())
        || !Arrays.equals(outcome.getTarget().getTarget().toBytes(), value.getSource().toBytes())) {
      throw new IOException("Repeated recovery requires READY and a confirmed writer checkpoint");
    }
    var adoption = DatacenterAsyncPrefixRecord.fromAdoptionOutcome(outcome);
    if (prefix.isAdoptionPrefix()) {
      if (!Arrays.equals(adoption.toBytes(), prefix.toBytes())
          || value.getAcknowledged() != adoption.toProto().getDurableLength()) {
        throw new IOException("Recovery without a writer checkpoint requires the adopted cut");
      }
      return;
    }
    requireReadyWriterPrefix(prefix);
    adoption.requireSuccessor(prefix);
  }

  private void applyWriterRecovery(DatacenterAsyncWriterRecovery value) throws IOException {
    validateWriterRecoverySource(value);
    var source = value.getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var previous = writerRecoveries.get(slot);
    if (previous != null && !Arrays.equals(previous.toBytes(), value.toBytes())) {
      throw new IOException("Another writer recovery already owns this block");
    }
    writerRecoveries.put(slot, value);
  }

  DatacenterAsyncWriterRecovery prepareWriterRecovery(Reservation source, String operation,
      long acknowledged, long sent, PrefixAdmission admission) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    DatacenterAsyncWriterRecovery result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (admission == null) {
        throw new IOException("Writer recovery needs current file/lease admission");
      }
      admission.check();
      String slot = key(source.getFileId(), source.getAllocatedBlock());
      result = writerRecoveries.get(slot);
      if (result != null) {
        if (!Arrays.equals(source.toBytes(), result.getSource().toBytes())
            || !result.getOperationId().equals(operation)
            || result.getAcknowledged() != acknowledged || result.getSent() != sent) {
          throw new IOException("Writer recovery retry changes source, operation or client bounds");
        }
        validateWriterRecoverySource(result);
      } else {
        var old = graph.get(slot);
        if (old == null || old.record() != null || old.reservation() == null
            || !Arrays.equals(source.toBytes(), old.reservation().toBytes())) {
          throw new IOException("Writer recovery requires an exact unsealed native allocation");
        }
        result = new DatacenterAsyncWriterRecovery(source, old.prefix(), operation,
            ns.getEditLog().getActiveQJMWriterEpoch(), acknowledged, sent);
        appendUnderWriteLock(DatacenterAsyncEditLogOp.writerRecovery(result), null, null);
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterRecovery");
    }
    ns.getEditLog().logSync(); // Historical fact only; no DN/WRITE capability before commit.
    return result;
  }

  DatacenterAsyncWriterRecovery writerRecovery(long fileId, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerRecoveries.get(key(fileId, block));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterRecovery");
    }
  }

  private void requireCurrentWriterFreeze(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze command,
      long epoch) throws IOException {
    requireCurrentWriterBarrier(head, command, epoch);
    var source = head.getSource();
    if (writerSuccessors.containsKey(key(source.getFileId(), source.getAllocatedBlock()))) {
      throw new IOException("Committed successor refuses new authority for the original writer");
    }
  }

  private void requireCurrentWriterBarrier(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze command,
      long epoch) throws IOException {
    if (head == null || command == null) {
      throw new IOException("Missing committed writer recovery head or freeze command");
    }
    requireCommittedGraph();
    var source = head.getSource();
    var current = writerRecoveries.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (ns.isInSafeMode() || current == null || !Arrays.equals(current.toBytes(), head.toBytes())
        || epoch != ns.getEditLog().getActiveQJMWriterEpoch() || command.getEpoch() != epoch
        || !command.getOperationId().equals(head.getOperationId())
        || !Arrays.equals(command.getIntent().toBytes(), source.getPipelineIntent().toBytes())
        || !Arrays.equals(command.getHeadDigest(), head.digest())) {
      throw new IOException("Writer freeze lost its exact committed head or current authority");
    }
    validateWriterRecoverySource(head);
    var target = command.getReceiver();
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(target.getDatanodeUuid());
    if (dn == null || !dn.isInService() || dn.getStorageInfo(target.getStorageId()) == null
        || !command.getBoot().equals(installedFreshWriterBoot(target.getDatanodeUuid(), epoch))
        || !command.getObservation().equals(installedDatanodeObservation(
            target.getDatanodeUuid(), epoch))) {
      throw new IOException("Writer freeze target boot, storage or observation changed");
    }
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request
      prepareWriterFreeze(DatacenterAsyncWriterRecovery head, String target, long waitMillis,
      PrefixAdmission admission) throws IOException {
    if (head == null || admission == null) {
      throw new IOException("Writer freeze requires committed head and current owner admission");
    }
    var boundary = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString());
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      var member = head.getSource().getPipelineIntent().getMembers().stream()
          .filter(m -> m.getDatanodeUuid().equals(target)).findFirst()
          .orElseThrow(() -> new IOException("Writer freeze target is not a source member"));
      long epoch = boundary.getWriterEpoch();
      var command = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          head.getSource().getPipelineIntent(), head.digest(), head.getOperationId(), epoch,
          new DatacenterAsyncProof.Target(target, member.getStorageId()),
          installedFreshWriterBoot(target, epoch, true), installedDatanodeObservation(target,
              epoch), java.util.UUID.randomUUID().toString(), waitMillis);
      requireCurrentWriterFreeze(head, command, epoch);
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerFreeze(command, false),
          org.apache.hadoop.util.Time.now() + 30000);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request(
          command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterFreeze");
    }
  }

  void verifyWriterDrain(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request request,
      byte[] receipt, PrefixAdmission admission) throws IOException {
    if (head == null || request == null || receipt == null || admission == null) {
      throw new IOException("Writer drain result needs head, request and current owner admission");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireCurrentWriterFreeze(head, request.getCommand(), epoch);
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
          .WRITER_FREEZE_GRANT).requireWriterFreeze(request.getCommand());
      keys.verifyDatacenterAsyncProof(receipt, DatacenterAsyncProof.Purpose
          .WRITER_DRAINED_RECEIPT).requireWriterFreeze(request.getCommand());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncWriterDrain");
    }
  }

  /** Server-side liveness only. A failed client RPC cannot remove a writer member. */
  private List<Member> writerRecoverySources(DatacenterAsyncWriterRecovery head)
      throws IOException {
    var original = head.getSource().getPipelineIntent().getMembers();
    var servers = ns.getBlockManager().getDatanodeManager();
    List<Member> retained = new ArrayList<>();
    for (var member : original) {
      var dn = servers.getDatanode(member.getDatanodeUuid());
      if (dn != null && dn.isAlive()) {
        retained.add(member);
      }
    }
    if (retained.size() != original.size()) {
      if (retained.size() != original.size() - 1) {
        throw new IOException("Replacement requires exactly one unavailable pipeline member");
      }
      DatacenterAsyncWriterSuccessor.requireReplacementCut(head);
    }
    return retained;
  }

  private List<Member> snapshotWriterRecoverySources(DatacenterAsyncWriterRecovery head,
      PrefixAdmission admission) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      return writerRecoverySources(head);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "snapshotWriterRecoverySources");
    }
  }

  void freezeWriterPipeline(long file, ExtendedBlock source, String operation,
      PrefixAdmission admission, Configuration conf) throws IOException {
    var head = writerRecovery(file, source);
    if (head == null || !head.getOperationId().equals(operation)) {
      throw new IOException("Writer freeze needs the matching committed recovery operation");
    }
    if (hasCommittedWriterSuccessor(head, null, admission)) {
      return; // A retry can continue from the immutable replacement decision.
    }
    long deadline = Time.monotonicNow() + 30000;
    var members = snapshotWriterRecoverySources(head, admission);
    for (var member : members) {
      freezeWriterMember(head, member.getDatanodeUuid(), deadline, admission, conf);
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireWriterControlTime(deadline);
      if (!members.equals(writerRecoverySources(head))) {
        throw new IOException("Writer source membership changed during freeze");
      }
      for (var member : members) {
        var barrier = writerBarriers.get(key(file, source) + ":" + member.getDatanodeUuid());
        if (barrier == null) {
          throw new IOException("Writer freeze lost a committed member barrier");
        }
        requireCurrentWriterFreeze(head, barrier.getRequest().getCommand(), epoch);
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyWriterPipelineFrozen");
    }
  }

  private void freezeWriterMember(DatacenterAsyncWriterRecovery head, String uuid, long deadline,
      PrefixAdmission admission, Configuration conf) throws IOException {
    var request = prepareWriterFreeze(head, uuid,
        Math.min(5000, requireWriterControlTime(deadline)), admission);
    var command = request.getCommand();
    String slot = key(command.getIntent().getFileId(), command.getIntent().getCapacity())
        + ":" + uuid;
    DatanodeInfo target;
    long revision;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireCurrentWriterFreeze(head, command, command.getEpoch());
      var old = writerBarriers.get(slot);
      if (old != null) {
        var prior = old.getRequest().getCommand();
        if (prior.getEpoch() == command.getEpoch() && prior.getBoot().equals(command.getBoot())
            && prior.getObservation().equals(command.getObservation())) {
          requireCurrentWriterFreeze(head, prior, command.getEpoch());
          return;
        }
      }
      revision = old == null ? 0 : old.getRevision();
      target = new DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(uuid)).build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "snapshotWriterFreezeTarget");
    }
    long grantDeadline = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
    long budget = Math.min(requireWriterControlTime(deadline), grantDeadline - Time.now());
    if (budget <= 0) {
      throw new IOException("Writer freeze grant expired before dispatch");
    }
    byte[] receipt = SecurityUtil.doAsLoginUser(() -> {
      try (var rpc = new ClientDatanodeProtocolTranslatorPB(target, conf, (int) budget, false)) {
        return rpc.freezeDatacenterAsyncWriter(request.toBytes());
      }
    });
    requireWriterControlTime(deadline);
    recordWriterBarrier(head, request, receipt, revision, admission);
  }

  private long requireWriterControlTime(long deadline) throws IOException {
    long remaining = deadline - Time.monotonicNow();
    if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException(
          "Writer pipeline operation expired or interrupted");
    }
    return remaining;
  }

  void prepareWriterSuccessorFromPipeline(long file, ExtendedBlock source, String operation,
      String attempt, PrefixAdmission admission, Configuration conf) throws IOException {
    requireWriterSuccessorAttempt(attempt);
    var head = writerRecovery(file, source);
    if (head == null || !head.getOperationId().equals(operation)) {
      throw new IOException("Writer inspection needs the matching committed recovery operation");
    }
    if (hasCommittedWriterSuccessor(head, attempt, admission)) {
      return;
    }
    long cut = head.getAcknowledged();
    long deadline = Time.monotonicNow() + 30000;
    var requests = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Request>();
    var responses = new ArrayList<byte[]>();
    for (var member : snapshotWriterRecoverySources(head, admission)) {
      requireWriterControlTime(deadline);
      var request = prepareWriterInspection(head, member.getDatanodeUuid(), cut, admission);
      responses.add(dispatchWriterInspection(head, request, deadline, admission, conf));
      requests.add(request);
    }
    requireWriterControlTime(deadline);
    prepareWriterSuccessor(head, attempt, requests, responses, admission);
  }

  private boolean hasCommittedWriterSuccessor(DatacenterAsyncWriterRecovery head,
      String attempt, PrefixAdmission admission) throws IOException {
    var source = head.getSource();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      var old = writerSuccessors.get(key(source.getFileId(), source.getAllocatedBlock()));
      if (old == null) {
        return false;
      }
      requireWriterSuccessorSource(old);
      if (attempt == null) {
        return old.isReplacement(); // Only replacement pipeline freeze uses this replay path.
      }
      if (!attempt.equals(old.getTarget().getPipelineIntent().getAttemptId())) {
        throw new IOException("Writer successor retry changes the committed attempt");
      }
      return true; // Historical decision only.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "lookupCommittedWriterSuccessor");
    }
  }

  private byte[] dispatchWriterInspection(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request request,
      long deadline, PrefixAdmission admission, Configuration conf) throws IOException {
    var command = request.getCommand();
    var barrier = command.getBarrier();
    DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireCurrentWriterInspection(head, command, barrier.getEpoch());
      target = new DatanodeInfo.DatanodeInfoBuilder().setFrom(ns.getBlockManager()
          .getDatanodeManager().getDatanode(barrier.getReceiver().getDatanodeUuid())).build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "snapshotWriterInspectionTarget");
    }
    long grantDeadline = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
    long budget = Math.min(requireWriterControlTime(deadline), grantDeadline - Time.now());
    if (budget <= 0) {
      throw new IOException("Writer inspection grant expired before dispatch");
    }
    return SecurityUtil.doAsLoginUser(() -> {
      try (var rpc = new ClientDatanodeProtocolTranslatorPB(target, conf, (int) budget, false)) {
        return rpc.inspectDatacenterAsyncWriter(request.toBytes());
      }
    });
  }

  void prepareWriterTargetFromPipeline(long file, ExtendedBlock source, String operation,
      String attempt, PrefixAdmission admission, Configuration conf) throws IOException {
    requireWriterSuccessorAttempt(attempt);
    DatacenterAsyncWriterSuccessor decision;
    DatacenterAsyncWriterTarget previous;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      decision = writerSuccessors.get(slot);
      if (decision == null || !decision.getHead().getOperationId().equals(operation)
          || !decision.getTarget().getPipelineIntent().getAttemptId().equals(attempt)) {
        throw new IOException("Writer target needs the matching committed successor");
      }
      requireWriterSuccessorSource(decision);
      previous = writerTargets.get(slot);
      if (previous != null) {
        if (!decision.isReplacement() || hasCurrentWriterTargetBoots(previous)) {
          return; // Historical retry or current authority already confirmed.
        }
        requireReplacementRefreshWindow(slot, decision);
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "lookupWriterTargetPreparation");
    }

    long deadline = Time.monotonicNow() + 30000;
    if (previous != null) {
      refreshPreparedReplacement(previous, deadline, admission, conf);
      return;
    }
    var requests = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterTransitionCommand.Request>();
    var receipts = new ArrayList<byte[]>();
    var members = decision.getTarget().getPipelineIntent().getMembers();
    if (decision.isReplacement()) {
      var spare = members.get(decision.inspectedMemberCount());
      var request = prepareWriterTransition(decision, spare.getDatanodeUuid(),
          Math.min(5000, requireWriterControlTime(deadline)), admission);
      byte[] receipt;
      try {
        receipt = dispatchWriterTargetPrepare(decision, request, deadline, admission, conf);
      } catch (IOException absent) {
        try {
          installWriterReplacementPrefix(decision, admission, conf);
          request = prepareWriterTransition(decision, spare.getDatanodeUuid(),
              Math.min(5000, requireWriterControlTime(deadline)), admission);
          receipt = dispatchWriterTargetPrepare(decision, request, deadline, admission, conf);
        } catch (IOException failure) {
          failure.addSuppressed(absent);
          throw failure;
        }
      }
      // Prepare the spare before withdrawing any surviving source from inventory.
      receipts.add(receipt);
      requests.add(request);
    }
    for (int n = 0; n < decision.inspectedMemberCount(); n++) {
      var request = prepareWriterTransition(decision, members.get(n).getDatanodeUuid(),
          Math.min(5000, requireWriterControlTime(deadline)), admission);
      receipts.add(n, dispatchWriterTargetPrepare(decision, request, deadline, admission, conf));
      requests.add(n, request);
    }
    requireWriterControlTime(deadline);
    pinWriterTarget(decision, 0, requests, receipts, admission);
  }

  private void requireReplacementRefreshWindow(String slot,
      DatacenterAsyncWriterSuccessor decision) throws IOException {
    if (!decision.isReplacement() || !writerActivations.containsKey(slot)) {
      return;
    }
    var allocation = decision.getTarget();
    String destination = key(allocation.getFileId(), allocation.getAllocatedBlock());
    var current = graph.get(destination);
    var ready = writerReady.get(slot);
    if ((ready != null && ready.outcome().getEpoch() >= ns.getEditLog().getActiveQJMWriterEpoch())
        || writerRecoveries.containsKey(destination) || current == null
        || current.prefix() == null || !current.prefix().isAdoptionPrefix()) {
      throw new IOException("Replacement refresh cannot reopen published or advanced writer state");
    }
    requireNoMigrationObligations(current.prefix().getReservation());
  }

  private boolean hasCurrentWriterTargetBoots(DatacenterAsyncWriterTarget target)
      throws IOException {
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    if (target.getEpoch() != epoch) {
      return false;
    }
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      if (!member.getBootId().equals(installedFreshWriterBoot(member.getDatanodeUuid(), epoch))) {
        return false;
      }
    }
    return true;
  }

  private void refreshPreparedReplacement(DatacenterAsyncWriterTarget previous,
      long deadline, PrefixAdmission admission, Configuration conf) throws IOException {
    var decision = previous.getDecision();
    var evidence = new ArrayList<DatacenterAsyncWriterTargetEvidence>();
    // Refresh the pinned members in place. The original copy path remains epoch-bound.
    for (var member : previous.getTarget().getPipelineIntent().getMembers()) {
      evidence.add(refreshReplacementMember(previous, member, deadline, admission, conf));
    }
    requireWriterControlTime(deadline);
    pinWriterTargetEvidence(decision, previous.getRevision(), evidence, admission);
  }

  private DatacenterAsyncWriterTargetEvidence refreshReplacementMember(
      DatacenterAsyncWriterTarget previous, Member member, long deadline,
      PrefixAdmission admission, Configuration conf) throws IOException {
    String uuid = member.getDatanodeUuid();
    try {
      return fetchWriterAdoptedStatus(previous, uuid, deadline, admission, conf);
    } catch (IOException noAdoptedStatus) {
      // A member may still be PREPARED. The namespace validates either receipt before pinning.
      try {
        var decision = previous.getDecision();
        var request = prepareWriterTransition(decision, uuid,
            Math.min(5000, requireWriterControlTime(deadline)), admission);
        byte[] receipt = dispatchWriterTargetPrepare(decision, request, deadline, admission, conf);
        return DatacenterAsyncWriterTargetEvidence.prepared(request, receipt);
      } catch (IOException failure) {
        failure.addSuppressed(noAdoptedStatus);
        throw failure;
      }
    }
  }

  private void installWriterReplacementPrefix(DatacenterAsyncWriterSuccessor decision,
      PrefixAdmission admission, Configuration conf) throws IOException {
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    long deadline = Time.now() + 30000;
    long expires = Time.monotonicNow() + 30000;
    var head = decision.getHead();
    var origin = head.getSource().getPipelineIntent();
    var cut = head.getSource().getAllocatedBlock();
    cut.setNumBytes(decision.getCut());
    var successor = decision.getTarget().getPipelineIntent();
    var member = successor.getMembers().get(decision.inspectedMemberCount());
    var sender = successor.getMembers().get(0);
    DatacenterAsyncPipelineIntent intent;
    DatacenterAsyncDeliveryCommand command;
    DatanodeInfo source;
    DatanodeInfo destination;
    String observation;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      admission.check();
      requireCurrentReplacementCopy(decision, member, epoch);
      var barrier = writerBarriers.get(key(origin.getFileId(), cut) + ":"
          + sender.getDatanodeUuid());
      requireCurrentWriterBarrier(head, barrier.getRequest().getCommand(), epoch);
      var manager = ns.getBlockManager().getDatanodeManager();
      source = new DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(manager.getDatanode(sender.getDatanodeUuid())).build();
      destination = new DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(manager.getDatanode(member.getDatanodeUuid())).build();
      observation = installedDatanodeObservation(member.getDatanodeUuid(), epoch);
      intent = decision.replacementPrefixIntent();
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      var copy = keys.generateDatacenterAsyncProof(
          DatacenterAsyncProof.deliveryPrefixGrant(intent, decision.getContentDigest()), deadline);
      var token = keys.generateDatacenterAsyncTransportToken("native-delivery", intent, deadline);
      var request = DatacenterAsyncDeliveryRequest.create(intent, token, copy);
      var read = keys.generateDatacenterAsyncProof(
          DatacenterAsyncProof.sourceInspectionGrant(origin, epoch, false), deadline);
      command = DatacenterAsyncDeliveryCommand.create(origin, read, destination, request, deadline);
      var target = new DatacenterAsyncProof.Target(sender.getDatanodeUuid(), sender.getStorageId());
      var dispatch = DatacenterAsyncProof.prefixDeliveryDispatchGrant(origin, cut, epoch, target,
          command.dispatchDigest());
      command = command.withDispatchGrant(keys.generateDatacenterAsyncProof(dispatch, deadline));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareWriterReplacementCopy");
    }

    var request = new java.io.ByteArrayOutputStream();
    command.getReceiver().writeDelimitedTo(request);
    byte[] receipt = sendDeliveryCopy(command, source, destination, request.toByteArray(), conf,
        deadline, expires);
    long current = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      admission.check();
      requireCurrentReplacementCopy(decision, member, current);
      var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          receipt, DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT);
      proof.requirePipelineIntent(intent);
      proof.requireScope(origin.getFileId(), cut, epoch, intent.getStreamId(),
          intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      proof.requireObservationNonce(observation);
      if (proof.getClaims().getBlock().getNumBytes() != cut.getNumBytes()
          || !Arrays.equals(proof.getClaims().getContentDigest(), decision.getContentDigest())
          || !observation.equals(installedDatanodeObservation(member.getDatanodeUuid(), epoch))) {
        throw new IOException("Replacement copy changed checkpoint or storage observation");
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyWriterReplacementCopy");
    }
  }

  private void requireCurrentReplacementCopy(DatacenterAsyncWriterSuccessor decision,
      Member member, long epoch) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    requireWriterSuccessorSource(decision);
    var source = decision.getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var current = writerSuccessors.get(slot);
    if (current == null || !Arrays.equals(current.toBytes(), decision.toBytes())
        || ns.isInSafeMode() || decision.getEpoch() != epoch
        || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
      throw new IOException("Replacement copy requires the current committed writer decision");
    }
    requireNoRetirement(source.getFileId(), source.getAllocatedBlock());
    if (isRetiredReplica(source.getAllocatedBlock(), member.getDatanodeUuid())
        || !member.getBootId().equals(installedFreshWriterBoot(member.getDatanodeUuid(), epoch))) {
      throw new IOException("Replacement copy lost its selected DataNode incarnation");
    }
    var manager = ns.getBlockManager();
    if (!(manager.getBlockPlacementPolicy() instanceof BlockPlacementPolicyDatacenter policy)) {
      throw new IOException("Replacement copy requires datacenter placement");
    }
    var dn = manager.getDatanodeManager().getDatanode(member.getDatanodeUuid());
    policy.validateAsyncIntentStorage(source.getContract(), member,
        dn == null ? null : dn.getStorageInfo(member.getStorageId()));
  }

  private byte[] dispatchWriterTargetPrepare(DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
          request, long deadline, PrefixAdmission admission, Configuration conf)
      throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireCurrentWriterTransition(decision, command, scope.getEpoch());
      target = new DatanodeInfo.DatanodeInfoBuilder().setFrom(ns.getBlockManager()
          .getDatanodeManager().getDatanode(scope.getReceiver().getDatanodeUuid())).build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "snapshotWriterTargetPrepare");
    }
    long grantDeadline = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
    long budget = Math.min(requireWriterControlTime(deadline), grantDeadline - Time.now());
    if (budget <= 0) {
      throw new IOException("Writer target prepare grant expired before dispatch");
    }
    return SecurityUtil.doAsLoginUser(() -> {
      try (var rpc = new ClientDatanodeProtocolTranslatorPB(target, conf, (int) budget, false)) {
        return rpc.prepareDatacenterAsyncWriterTransition(request.toBytes());
      }
    });
  }

  void adoptWriterTargetFromPipeline(long file, ExtendedBlock source, String operation,
      String attempt, PrefixAdmission admission, Configuration conf) throws IOException {
    requireWriterSuccessorAttempt(attempt);
    DatacenterAsyncWriterTarget target;
    long previousRevision;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      target = writerTargets.get(slot);
      if (target == null || !target.getDecision().getHead().getOperationId().equals(operation)
          || !target.getTarget().getPipelineIntent().getAttemptId().equals(attempt)) {
        throw new IOException("Writer adoption needs the matching committed target");
      }
      requireWriterTargetSource(target);
      var old = writerOutcomes.get(slot);
      if (old != null) {
        requireWriterOutcomeSource(old);
        if (Arrays.equals(target.toBytes(), old.getTarget().toBytes())) {
          return; // Historical outcome only.
        }
      }
      previousRevision = old == null ? 0 : old.getTarget().getRevision();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "lookupWriterTargetAdoption");
    }

    long deadline = Time.monotonicNow() + 30000;
    var evidence = new ArrayList<DatacenterAsyncWriterTargetEvidence>();
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      requireWriterControlTime(deadline);
      String uuid = member.getDatanodeUuid();
      var mutation = prepareWriterAdoption(target, uuid, admission);
      dispatchWriterAdoption(target, mutation, deadline, admission, conf, false);
      evidence.add(fetchWriterAdoptedStatus(target, uuid, deadline, admission, conf));
    }
    requireWriterControlTime(deadline);
    commitWriterOutcome(target, previousRevision, evidence, admission);
  }

  void migrateWriterFromPipeline(long file, ExtendedBlock source, String operation,
      String attempt, PrefixAdmission admission, Configuration conf) throws IOException {
    requireWriterSuccessorAttempt(attempt);
    DatacenterAsyncWriterAdoptionOutcome outcome;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      var migrated = writerActivations.get(slot);
      outcome = migrated == null ? writerOutcomes.get(slot) : migrated;
      if (outcome == null || !outcome.getTarget().getDecision().getHead().getOperationId()
          .equals(operation)
          || !outcome.getTarget().getTarget().getPipelineIntent().getAttemptId().equals(attempt)) {
        throw new IOException("Writer migration needs the matching committed adoption outcome");
      }
      if (migrated != null) {
        validateWriterActivationGraph(migrated);
        return;
      }
      requireWriterOutcomeSource(outcome);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "lookupWriterMigrationOutcome");
    }
    long deadline = Time.monotonicNow() + 30000;
    var target = outcome.getTarget();
    var evidence = new ArrayList<DatacenterAsyncWriterTargetEvidence>();
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      evidence.add(fetchWriterAdoptedStatus(target, member.getDatanodeUuid(), deadline,
          admission, conf));
    }
    requireWriterControlTime(deadline);
    activateWriter(outcome, evidence, admission);
  }

  private DatacenterAsyncWriterTargetEvidence fetchWriterAdoptedStatus(
      DatacenterAsyncWriterTarget target, String uuid, long deadline, PrefixAdmission admission,
      Configuration conf) throws IOException {
    requireWriterControlTime(deadline);
    var status = prepareWriterAdoptedStatus(target, uuid, admission);
    byte[] response = dispatchWriterAdoption(target, status, deadline, admission, conf, true);
    return DatacenterAsyncWriterTargetEvidence.adopted(status, response);
  }

  private byte[] dispatchWriterAdoption(DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
          request, long deadline, PrefixAdmission admission, Configuration conf, boolean status)
      throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    DatanodeInfo node;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      if (status) {
        requireCurrentWriterAdoptedStatus(target, command, scope.getEpoch());
      } else {
        requireCurrentWriterAdoption(target, command, scope.getEpoch());
      }
      node = new DatanodeInfo.DatanodeInfoBuilder().setFrom(ns.getBlockManager()
          .getDatanodeManager().getDatanode(scope.getReceiver().getDatanodeUuid())).build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "snapshotWriterAdoptionTarget");
    }
    long grantDeadline = DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt();
    return SecurityUtil.doAsLoginUser(() -> {
      byte[] encoded = request.toBytes();
      try (var rpc = writerAdoptionProxy(node, conf, deadline, grantDeadline)) {
        if (status) {
          return rpc.getDatacenterAsyncWriterAdoptedStatus(encoded);
        }
        rpc.beginDatacenterAsyncWriterAdoption(encoded);
      }
      try (var rpc = writerAdoptionProxy(node, conf, deadline, grantDeadline)) {
        rpc.commitDatacenterAsyncWriterAdoption(encoded);
      }
      return null;
    });
  }

  private ClientDatanodeProtocolTranslatorPB writerAdoptionProxy(DatanodeInfo node,
      Configuration conf, long deadline, long grantDeadline) throws IOException {
    long budget = Math.min(requireWriterControlTime(deadline), grantDeadline - Time.now());
    if (budget <= 0) {
      throw new IOException("Writer adoption grant expired before dispatch");
    }
    return new ClientDatanodeProtocolTranslatorPB(node, conf, (int) budget, false);
  }

  byte[] publishWriterFromPipeline(long file, ExtendedBlock source, String operation,
      String attempt, String holder, PrefixAdmission admission, Configuration conf)
      throws IOException {
    requireWriterSuccessorAttempt(attempt);
    DatacenterAsyncWriterAdoptionOutcome outcome;
    var nodes = new ArrayList<DatanodeInfo>();
    var storages = new ArrayList<org.apache.hadoop.fs.StorageType>();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      var accepted = writerOutcomes.get(slot);
      if (accepted == null || !accepted.getTarget().getDecision().getHead().getOperationId()
          .equals(operation)
          || !accepted.getTarget().getTarget().getPipelineIntent().getAttemptId().equals(attempt)) {
        throw new IOException("Writer publication needs the matching adoption outcome");
      }
      var target = accepted.getTarget();
      if (target.getDecision().isReplacement() && writerActivations.containsKey(slot)
          && !hasCurrentWriterTargetBoots(target)) {
        requireReplacementRefreshWindow(slot, target.getDecision());
        throw new org.apache.hadoop.hdfs.protocol.DatacenterAsyncWriterRefreshException(
            "Replacement publication requires the current migration and fresh authority");
      }
      var members = target.getTarget().getPipelineIntent().getMembers();
      outcome = requireReadyOutcome(slot, ns.getEditLog().getActiveQJMWriterEpoch(),
          members.size());
      for (var member : members) {
        var node = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
        var storage = node == null ? null : node.getStorageInfo(member.getStorageId());
        if (storage == null) {
          throw new IOException("Writer publication lost a pipeline member or storage");
        }
        nodes.add(new DatanodeInfo.DatanodeInfoBuilder().setFrom(node).build());
        storages.add(storage.getStorageType());
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "lookupWriterPublication");
    }

    long deadline = Time.monotonicNow() + 30000;
    var target = outcome.getTarget();
    var evidence = new ArrayList<DatacenterAsyncWriterTargetEvidence>();
    for (var node : nodes) {
      evidence.add(fetchWriterAdoptedStatus(target, node.getDatanodeUuid(), deadline,
          admission, conf));
    }
    var requests = new ArrayList<DatacenterAsyncWriterPublicationCommand.Request>();
    var receipts = new ArrayList<byte[]>();
    for (var node : nodes) {
      var request = prepareWriterPublication(file, source, node.getDatanodeUuid(), evidence,
          admission);
      requests.add(request);
      receipts.add(SecurityUtil.doAsLoginUser(() -> {
        try (var rpc = writerAdoptionProxy(node, conf, deadline,
            DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt())) {
          return rpc.beginDatacenterAsyncWriterPublication(request.toBytes());
        }
      }));
    }
    requireWriterControlTime(deadline);
    commitWriterReady(file, source, requests, receipts, evidence, admission);
    var activate = issueWriterReadyGrants(file, source, requests, receipts, evidence, admission,
        DatacenterAsyncProof.Purpose.WRITER_ACTIVATION_GRANT);
    var resume = issueWriterReadyGrants(file, source, requests, receipts, evidence, admission,
        DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT);
    for (int i = 0; i < nodes.size(); i++) {
      finishWriterPublication(nodes.get(i), requests.get(i).getCommand(), activate.get(i),
          resume.get(i), deadline, conf);
    }

    requireWriterControlTime(deadline);
    long expiry = Long.MAX_VALUE;
    for (byte[] grant : resume) {
      expiry = Math.min(expiry, DatacenterAsyncProof.fromBytes(grant).getExpiresAt());
    }
    byte[] response = encodeWriterResume(outcome, nodes, storages, resume, expiry, holder,
        admission);
    var hook = beforeWriterResumeResponse;
    if (hook != null) {
      hook.run();
    }
    return response;
  }

  @FunctionalInterface
  interface WriterResumeResponseHook {
    void run() throws IOException;
  }

  private volatile WriterResumeResponseHook beforeWriterResumeResponse;

  void setBeforeWriterResumeResponseForTests(WriterResumeResponseHook hook) {
    beforeWriterResumeResponse = hook;
  }

  private void finishWriterPublication(DatanodeInfo node,
      DatacenterAsyncWriterPublicationCommand command, byte[] activate, byte[] resume,
      long deadline, Configuration conf) throws IOException {
    SecurityUtil.doAsLoginUser(() -> {
      try (var rpc = writerAdoptionProxy(node, conf, deadline,
          DatacenterAsyncProof.fromBytes(activate).getExpiresAt())) {
        rpc.activateDatacenterAsyncWriterReplica(
            new DatacenterAsyncWriterPublicationCommand.Request(command, activate).toBytes());
      }
      try (var rpc = writerAdoptionProxy(node, conf, deadline,
          DatacenterAsyncProof.fromBytes(resume).getExpiresAt())) {
        rpc.persistDatacenterAsyncWriterResume(
            new DatacenterAsyncWriterPublicationCommand.Request(command, resume).toBytes());
      }
      return null;
    });
  }

  private byte[] encodeWriterResume(DatacenterAsyncWriterAdoptionOutcome outcome,
      List<DatanodeInfo> nodes, List<org.apache.hadoop.fs.StorageType> storages,
      List<byte[]> grants, long expiry, String holder, PrefixAdmission admission)
      throws IOException {
    var target = outcome.getTarget();
    var intent = target.getTarget().getPipelineIntent();
    var origin = target.getDecision().getHead().getSource().getAllocatedBlock();
    var version = intent.getCapacity();
    long cut = target.getDecision().getCut();
    version.setNumBytes(cut);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      var current = requireReadyOutcome(key(intent.getFileId(), origin),
          ns.getEditLog().getActiveQJMWriterEpoch(), nodes.size());
      if (!Arrays.equals(current.toBytes(), outcome.toBytes()) || expiry <= Time.now()) {
        throw new IOException("Writer resume response lost current authority");
      }
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      var token = keys.generateDatacenterAsyncTransportToken(holder, intent, expiry);
      var base = BaseHeaderProto.newBuilder().setBlock(PBHelperClient.convert(version))
          .setToken(PBHelperClient.convert(token));
      var header = ClientOperationHeaderProto.newBuilder().setBaseHeader(base)
          .setClientName(holder);
      var members = intent.getMembers();
      var write = OpWriteBlockProto.newBuilder().setHeader(header)
          .setStage(OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_STREAMING_RECOVERY)
          .setPipelineSize(nodes.size()).setMinBytesRcvd(cut).setMaxBytesRcvd(cut)
          .setLatestGenerationStamp(0)
          .setRequestedChecksum(DataTransferProtoUtil.toProto(intent.getChecksum()))
          .setStorageType(PBHelperClient.convertStorageType(storages.get(0)))
          .setStorageId(members.get(0).getStorageId());
      for (int i = 1; i < nodes.size(); i++) {
        write.addTargets(PBHelperClient.convertDatanodeInfo(nodes.get(i)))
            .addTargetStorageIds(members.get(i).getStorageId())
            .addTargetStorageTypes(PBHelperClient.convertStorageType(storages.get(i)));
      }
      var request = DatacenterAsyncWriteRequest.resume(write.build(), intent, grants.get(0),
          nodes.get(0).getDatanodeUuid(), grants.subList(1, grants.size()));
      var bytes = new java.io.ByteArrayOutputStream();
      request.writeDelimitedTo(bytes);
      return bytes.toByteArray();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "encodeWriterResume");
    }
  }

  private String writerBarrierKey(DatacenterAsyncWriterBarrier value) throws IOException {
    var command = value.getRequest().getCommand();
    var intent = command.getIntent();
    return key(intent.getFileId(), intent.getCapacity()) + ":"
        + command.getReceiver().getDatanodeUuid();
  }

  private void requireWriterBarrierSource(DatacenterAsyncWriterBarrier value) throws IOException {
    var command = value.getRequest().getCommand();
    var intent = command.getIntent();
    var head = writerRecoveries.get(key(intent.getFileId(), intent.getCapacity()));
    if (head == null || !Arrays.equals(command.getHeadDigest(), head.digest())
        || !command.getOperationId().equals(head.getOperationId())
        || !Arrays.equals(intent.toBytes(), head.getSource().getPipelineIntent().toBytes())) {
      throw new IOException("Writer barrier lost its immutable recovery head");
    }
    validateWriterRecoverySource(head);
  }

  private void applyWriterBarrier(DatacenterAsyncWriterBarrier value, boolean image)
      throws IOException {
    requireWriterBarrierSource(value);
    String slot = writerBarrierKey(value);
    var old = writerBarriers.get(slot);
    if (old != null && Arrays.equals(old.toBytes(), value.toBytes())) {
      return;
    }
    var command = value.getRequest().getCommand();
    if (writerSuccessors.containsKey(key(command.getIntent().getFileId(),
        command.getIntent().getCapacity()))) {
      throw new IOException("Committed successor freezes original writer barrier revisions");
    }
    if ((old == null && !image && value.getRevision() != 1)
        || (old != null && (old.getRevision() == Long.MAX_VALUE
            || value.getRevision() != old.getRevision() + 1
            || value.getEpoch() < old.getEpoch()))) {
      throw new IOException("Writer barrier revision or authority regressed");
    }
    writerBarriers.put(slot, value);
  }

  List<DatacenterAsyncWriterBarrier> writerBarriers(long fileId, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      var head = writerRecoveries.get(key(fileId, block));
      var result = new ArrayList<DatacenterAsyncWriterBarrier>();
      if (head != null) {
        for (var member : head.getSource().getPipelineIntent().getMembers()) {
          var fact = writerBarriers.get(key(fileId, block) + ":" + member.getDatanodeUuid());
          if (fact != null) {
            result.add(fact);
          }
        }
      }
      return List.copyOf(result); // Historical facts, never live authority or readiness.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterBarriers");
    }
  }

  DatacenterAsyncWriterBarrier recordWriterBarrier(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze.Request request,
      byte[] receipt, long expectedRevision, PrefixAdmission admission) throws IOException {
    if (head == null || admission == null || expectedRevision < 0
        || expectedRevision == Long.MAX_VALUE) {
      throw new IOException("Writer barrier needs head, admission and bounded expected revision");
    }
    // Snapshot all caller-owned bytes BEFORE validation and append.
    var candidate = new DatacenterAsyncWriterBarrier(request, receipt, expectedRevision + 1);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      if (ns.isInSafeMode() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Writer barrier lost current writer authority");
      }
      requireWriterBarrierSource(candidate);
      var old = writerBarriers.get(writerBarrierKey(candidate));
      if (old != null && old.matches(candidate.getRequest(), candidate.getReceipt())
          && old.getRevision() != candidate.getRevision()) {
        throw new IOException("Writer barrier refresh needs fresh request evidence");
      }
      if (old == null || !Arrays.equals(old.toBytes(), candidate.toBytes())) {
        if ((old == null ? 0 : old.getRevision()) != expectedRevision) {
          throw new IOException("Writer barrier compare-and-set revision changed");
        }
        var frozen = candidate.getRequest();
        requireCurrentWriterFreeze(head, frozen.getCommand(), epoch);
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        keys.verifyDatacenterAsyncProof(frozen.getGrant(), DatacenterAsyncProof.Purpose
            .WRITER_FREEZE_GRANT).requireWriterFreeze(frozen.getCommand());
        keys.verifyDatacenterAsyncProof(candidate.getReceipt(), DatacenterAsyncProof.Purpose
            .WRITER_DRAINED_RECEIPT).requireWriterFreeze(frozen.getCommand());
        appendUnderWriteLock(DatacenterAsyncEditLogOp.writerBarrier(candidate), null, null);
      } // Exact committed retry returns history, even after expiry/reboot/HA; no new authority.
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "recordDatacenterAsyncWriterBarrier");
    }
    ns.getEditLog().logSync();
    return candidate;
  }

  private void requireCurrentWriterInspection(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection command,
      long epoch) throws IOException {
    requireCurrentWriterFreeze(head, command.getBarrier(), epoch);
    var barrier = command.getBarrier();
    var intent = barrier.getIntent();
    String slot = key(intent.getFileId(), intent.getCapacity());
    var fact = writerBarriers.get(slot + ":"
        + barrier.getReceiver().getDatanodeUuid());
    if (fact == null || fact.getRevision() != command.getRevision()
        || !Arrays.equals(command.getBarrierDigest(),
            org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
                .hash(fact.toBytes()))
        || !fact.getRequest().getCommand().getBoot().equals(barrier.getBoot())
        || !Arrays.equals(head.toBytes(), command.getHead())
        || command.getCut() < head.getAcknowledged() || command.getCut() > head.getSent()) {
      throw new IOException("Writer inspection lost its committed barrier revision, boot or cut");
    }
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request
      prepareWriterInspection(DatacenterAsyncWriterRecovery head, String target, long cut,
      PrefixAdmission admission) throws IOException {
    var fresh = prepareWriterFreeze(head, target, 5000, admission).getCommand();
    long epoch = fresh.getEpoch(); // Already quorum-confirmed outside GLOBAL; recheck below.
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      var source = head.getSource();
      var fact = writerBarriers.get(key(source.getFileId(), source.getAllocatedBlock())
          + ":" + target);
      if (fact == null) {
        throw new IOException("Writer inspection needs a committed member barrier");
      }
      var command = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection(
          fresh, head.toBytes(), org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterInspection.hash(fact.toBytes()), fact.getRevision(), cut);
      requireCurrentWriterInspection(head, command, epoch);
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerInspection(command, null),
          org.apache.hadoop.util.Time.now() + 30000);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .Request(
          command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterInspection");
    }
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Result
      verifyWriterInspection(DatacenterAsyncWriterRecovery head,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request request,
      byte[] response, PrefixAdmission admission) throws IOException {
    var result = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Result
        .fromBytes(request.getCommand(), response);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      requireCurrentWriterInspection(head, request.getCommand(), epoch);
      verifyWriterInspectionProofs(request, result);
      return result;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncWriterInspection");
    }
  }

  private void verifyWriterInspectionProofs(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request request,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Result result)
      throws IOException {
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
        .WRITER_INSPECTION_GRANT).requireWriterInspection(request.getCommand(), null);
    keys.verifyDatacenterAsyncProof(result.getReceipt(), DatacenterAsyncProof.Purpose
        .WRITER_INSPECTION_RECEIPT).requireWriterInspection(request.getCommand(), result.digest());
  }

  /** Live validation only; this number is NOT persisted successor/read/WRITE authority. */
  long validateWriterRecoveryCut(DatacenterAsyncWriterRecovery head,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request>
          requests, List<byte[]> responses, PrefixAdmission admission) throws IOException {
    if (head == null || requests == null || responses == null || admission == null) {
      throw new IOException("Writer cut needs committed head, owner and complete source evidence");
    }
    var source = head.getSource();
    var members = source.getPipelineIntent().getMembers();
    if (requests.size() != members.size() || responses.size() != members.size()) {
      throw new IOException("Writer cut needs every required independent local source");
    }
    var copied = List.copyOf(requests);
    var observations = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Result>();
    for (int n = 0; n < copied.size(); n++) {
      observations.add(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .Result.fromBytes(copied.get(n).getCommand(), responses.get(n).clone()));
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      return validateWriterRecoveryCutUnderLock(head, head.getSource().getPipelineIntent()
          .getMembers(), copied, observations, epoch);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "validateDatacenterAsyncWriterRecoveryCut");
    }
  }

  private long validateWriterRecoveryCutUnderLock(DatacenterAsyncWriterRecovery head,
      List<Member> members,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request>
          copied, List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
              .Result> observations, long epoch) throws IOException {
    var source = head.getSource();
    boolean replacement = members.size() != source.getPipelineIntent().getMembers().size();
    if (copied.size() != members.size() || observations.size() != members.size()) {
      throw new IOException("Writer decision lost complete source evidence");
    }
    var policy = ns.getBlockManager().getBlockPlacementPolicy();
    if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Writer recovery requires datacenter placement");
    }
    var racks = new java.util.HashSet<String>();
    var nodes = new java.util.HashSet<String>();
    long cut = copied.get(0).getCommand().getCut();
    byte[] digest = observations.get(0).getContentDigest();
    for (int n = 0; n < copied.size(); n++) {
      var request = copied.get(n);
      var command = request.getCommand();
      var member = members.get(n);
      requireCurrentWriterInspection(head, command, epoch);
      verifyWriterInspectionProofs(request, observations.get(n));
      if (command.getCut() != cut || !Arrays.equals(digest,
          observations.get(n).getContentDigest()) || !member.getDatanodeUuid().equals(
              command.getBarrier().getReceiver().getDatanodeUuid())
          || !nodes.add(member.getDatanodeUuid())) {
        throw new IOException("Writer cut differs between independently verified sources");
      }
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
      ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter) policy)
          .validateAsyncIntentStorage(source.getContract(), member,
              dn == null ? null : dn.getStorageInfo(member.getStorageId()));
      racks.add(member.getRack());
    }
    if (replacement && (cut != head.getAcknowledged() || !Arrays.equals(digest,
        head.getPrefix().toProto().getDurableDigest().toByteArray()))) {
      throw new IOException("Surviving writer data differs from the journaled checkpoint");
    }
    if (!replacement && (nodes.size() < source.getContract().getLocalMinimum()
        || racks.size() < source.getContract().getLocalRackMinimum())) {
      throw new IOException("Writer cut lost the configured primary DN/rack minima");
    }
    return cut;
  }

  private void requireWriterSuccessorSource(DatacenterAsyncWriterSuccessor value)
      throws IOException {
    var head = value.getHead();
    var source = head.getSource();
    var current = writerRecoveries.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (current == null || !Arrays.equals(current.toBytes(), head.toBytes())) {
      throw new IOException("Writer successor lost its immutable committed recovery head");
    }
    validateWriterRecoverySource(head);
    var members = value.getTarget().getPipelineIntent().getMembers();
    for (var member : members.subList(0, value.inspectedMemberCount())) {
      var fact = writerBarriers.get(key(source.getFileId(), source.getAllocatedBlock()) + ":"
          + member.getDatanodeUuid());
      if (fact == null || !fact.getRequest().getCommand().getBoot().equals(member.getBootId())) {
        throw new IOException("Writer successor lost its committed source barrier");
      }
    }
  }

  private void applyWriterSuccessor(DatacenterAsyncWriterSuccessor value) throws IOException {
    requireWriterSuccessorSource(value);
    var source = value.getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var old = writerSuccessors.get(slot);
    if (old != null && !Arrays.equals(old.toBytes(), value.toBytes())) {
      throw new IOException("Another writer successor already owns this recovery head");
    }
    writerSuccessors.put(slot, value); // Old graph/debt/BlockInfo deliberately retained.
  }

  DatacenterAsyncWriterSuccessor writerSuccessor(long fileId, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerSuccessors.get(key(fileId, block));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterSuccessor");
    }
  }

  private static void requireWriterSuccessorAttempt(String attempt) throws IOException {
    try {
      if (attempt == null || !java.util.UUID.fromString(attempt).toString().equals(attempt)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Noncanonical successor attempt UUID", invalid);
    }
  }

  DatacenterAsyncWriterSuccessor prepareWriterSuccessor(DatacenterAsyncWriterRecovery head,
      String attempt,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request>
          requests, List<byte[]> responses, PrefixAdmission admission) throws IOException {
    requireWriterSuccessorAttempt(attempt);
    if (head == null || admission == null || requests == null || responses == null
        || attempt.equals(head.getSource().getPipelineIntent().getAttemptId())
        || requests.isEmpty()
        || requests.size() > head.getSource().getPipelineIntent().getMembers().size()
        || responses.size() != requests.size()) {
      throw new IOException("Writer successor needs canonical attempt and complete evidence");
    }
    var copied = List.copyOf(requests);
    var observations = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterInspection.Result>();
    var evidence = new ArrayList<byte[]>();
    for (int n = 0; n < copied.size(); n++) {
      byte[] response = responses.get(n).clone();
      observations.add(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .Result.fromBytes(copied.get(n).getCommand(), response));
      evidence.add(DatacenterAsyncWriterSuccessor.evidenceDigest(copied.get(n).toBytes(),
          response));
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    boolean sync = false;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      if (ns.isInSafeMode() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Writer successor lost current QJM authority");
      }
      var source = head.getSource();
      String slot = key(source.getFileId(), source.getAllocatedBlock());
      var current = writerRecoveries.get(slot);
      if (current == null || !Arrays.equals(current.toBytes(), head.toBytes())) {
        throw new IOException("Writer successor head compare-and-set changed");
      }
      var old = writerSuccessors.get(slot);
      if (old != null) {
        requireWriterSuccessorSource(old);
        if (!old.matches(attempt, evidence)) {
          throw new IOException("Writer successor retry changes attempt or evidence");
        }
        return old; // Already committed history, not renewed WRITE authority or a new GS.
      }
      var survivors = writerRecoverySources(head);
      long cut = validateWriterRecoveryCutUnderLock(head, survivors, copied, observations, epoch);
      var original = source.getPipelineIntent();
      boolean replacement = survivors.size() != original.getMembers().size();
      var members = new ArrayList<Member>();
      for (int n = 0; n < survivors.size(); n++) {
        var member = survivors.get(n);
        members.add(new Member(member.getDatanodeUuid(), member.getStorageId(), copied.get(n)
            .getCommand().getBarrier().getBoot(), member.getRack(), member.getDatacenter()));
      }
      if (replacement) {
        members.add(chooseWriterReplacement(source, survivors, epoch));
      }
      sync = true; // Native GS edit must sync even if later bounded construction refuses.
      var block = source.getAllocatedBlock();
      block.setGenerationStamp(ns.nextGenerationStamp(false));
      block.setNumBytes(0);
      var capacity = new ExtendedBlock(block);
      capacity.setNumBytes(source.getMaximumLength());
      var intent = DatacenterAsyncPipelineIntent.create(
          source.getFileId(), capacity, epoch, original.getStreamId(), attempt,
          original.getContractDigest(), source.getReplication(), members, original.getChecksum());
      var target = new Reservation(source.getContract(), source.getFileId(), block,
          source.getMaximumLength(), source.getReplication(), epoch, intent.getStreamId(), intent);
      byte[] digest = observations.get(0).getContentDigest();
      var result = replacement
          ? DatacenterAsyncWriterSuccessor.replacement(head, target, cut, digest, evidence)
          : new DatacenterAsyncWriterSuccessor(head, target, cut, digest, evidence);
      for (int n = 0; n < copied.size(); n++) {
        requireCurrentWriterInspection(head, copied.get(n).getCommand(), epoch);
        verifyWriterInspectionProofs(copied.get(n), observations.get(n));
      } // Recheck the signed windows after bounded decision/GS construction, before append.
      appendUnderWriteLock(DatacenterAsyncEditLogOp.writerSuccessor(result), null, null);
      return result;
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterSuccessor");
      if (sync) {
        ns.getEditLog().logSync(); // Decision + native GS BEFORE returning any decision bytes.
      }
    }
  }

  private Member chooseWriterReplacement(Reservation source, List<Member> survivors, long epoch)
      throws IOException {
    var manager = ns.getBlockManager();
    if (!(manager.getBlockPlacementPolicy() instanceof BlockPlacementPolicyDatacenter)) {
      throw new IOException("Writer replacement requires datacenter placement");
    }
    var policy = (BlockPlacementPolicyDatacenter) manager.getBlockPlacementPolicy();
    var nodes = manager.getDatanodeManager();
    var excluded = new java.util.HashSet<org.apache.hadoop.net.Node>();
    var retained = new ArrayList<DatanodeStorageInfo>();
    var previous = new java.util.HashSet<String>();
    for (var member : source.getPipelineIntent().getMembers()) {
      previous.add(member.getDatanodeUuid());
      var dn = nodes.getDatanode(member.getDatanodeUuid());
      if (survivors.contains(member)) {
        retained.add(dn.getStorageInfo(member.getStorageId()));
      } else if (dn != null) {
        excluded.add(dn);
      }
    }
    var inode = ns.getFSDirectory().getInode(source.getFileId()).asFile();
    var targets = policy.chooseAsyncReplacementTargets(source.getContract(),
        source.getReplication(), inode.getFullPathName(), retained, excluded,
        source.getMaximumLength(), manager.getStoragePolicy(inode.getStoragePolicyID()), dn -> {
          if (previous.contains(dn.getDatanodeUuid())
              && survivors.stream().noneMatch(m -> m.getDatanodeUuid().equals(
                  dn.getDatanodeUuid()))) {
            return false;
          }
          try {
            installedFreshWriterBoot(dn.getDatanodeUuid(), epoch);
            return true;
          } catch (IOException unavailable) {
            return false;
          }
        });
    var target = targets[retained.size()];
    var dn = target.getDatanodeDescriptor();
    var replacement = new Member(dn.getDatanodeUuid(), target.getStorageID(),
        installedFreshWriterBoot(dn.getDatanodeUuid(), epoch), dn.getNetworkLocation(),
        source.getContract().getPrimaryDatacenter());
    policy.validateAsyncIntentStorage(source.getContract(), replacement, target);
    return replacement;
  }

  private DatacenterAsyncPipelineIntent writerTransitionIntent(
      DatacenterAsyncWriterSuccessor decision, String receiver) throws IOException {
    if (decision.isReplacement()) {
      if (decision.getTarget().getPipelineIntent().getMembers().stream()
          .noneMatch(member -> member.getDatanodeUuid().equals(receiver))) {
        throw new IOException("Writer replacement excludes this source member");
      }
      var replacement = decision.replacementPrefixIntent();
      if (replacement.getMembers().get(0).getDatanodeUuid().equals(receiver)) {
        return replacement;
      }
    }
    return decision.getHead().getSource().getPipelineIntent();
  }

  private void requireCurrentWriterTransition(DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand command,
      long epoch) throws IOException {
    requireCommittedGraph();
    var head = decision.getHead();
    var source = head.getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var current = writerSuccessors.get(slot);
    var scope = command.getScope();
    var intent = writerTransitionIntent(decision, scope.getReceiver().getDatanodeUuid());
    if (current == null || ns.isInSafeMode()
        || !Arrays.equals(current.toBytes(), decision.toBytes())
        || !Arrays.equals(command.getDecision(), decision.toBytes())
        || epoch != ns.getEditLog().getActiveQJMWriterEpoch() || scope.getEpoch() != epoch
        || !Arrays.equals(scope.getIntent().toBytes(), intent.toBytes())
        || (decision.isReplacement() && decision.getEpoch() != epoch
            && !writerTargets.containsKey(slot))
        || !Arrays.equals(scope.getHeadDigest(), head.digest())
        || !scope.getOperationId().equals(head.getOperationId())) {
      throw new IOException("Writer transition lost its committed decision or current authority");
    }
    requireWriterSuccessorSource(decision);
    var target = scope.getReceiver();
    var member = intent.getMembers().stream().filter(m ->
        m.getDatanodeUuid().equals(target.getDatanodeUuid())
            && m.getStorageId().equals(target.getStorageId())).findFirst()
        .orElseThrow(() -> new IOException("Writer transition changes its original target"));
    if (!scope.getBoot().equals(installedFreshWriterBoot(target.getDatanodeUuid(), epoch))
        || !scope.getObservation().equals(installedDatanodeObservation(
            target.getDatanodeUuid(), epoch))) {
      throw new IOException("Writer transition receiver boot/observation changed");
    }
    var policy = ns.getBlockManager().getBlockPlacementPolicy();
    if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Writer transition requires datacenter placement");
    }
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(target.getDatanodeUuid());
    ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter) policy)
        .validateAsyncIntentStorage(source.getContract(), member,
            dn == null ? null : dn.getStorageInfo(target.getStorageId()));
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
      prepareWriterTransition(DatacenterAsyncWriterSuccessor decision, String target, long wait,
      PrefixAdmission admission) throws IOException {
    if (decision == null || admission == null) {
      throw new IOException("Writer transition needs a committed successor decision and owner");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      var head = decision.getHead();
      var intent = writerTransitionIntent(decision, target);
      var member = intent.getMembers().stream().filter(m -> m.getDatanodeUuid().equals(target))
          .findFirst().orElseThrow(() -> new IOException("No original writer transition target"));
      var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          intent, head.digest(), head.getOperationId(), epoch,
          new DatacenterAsyncProof.Target(target, member.getStorageId()),
          installedFreshWriterBoot(target, epoch), installedDatanodeObservation(target, epoch),
          java.util.UUID.randomUUID().toString(), wait);
      var command = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterTransitionCommand(scope, decision.toBytes());
      requireCurrentWriterTransition(decision, command, epoch);
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerTransition(command, null),
          org.apache.hadoop.util.Time.now() + 30000);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand
          .Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterTransition");
    }
  }

  byte[] verifyWriterPrepared(DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
          request, byte[] receipt, PrefixAdmission admission) throws IOException {
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      return verifyWriterPreparedUnderLock(decision, request, receipt.clone(), epoch);
      // Durable PREPARED marker only, not DATA sync or successor installation.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncWriterPrepared");
    }
  }

  private void requireCurrentWriterAdoption(DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      long epoch) throws IOException {
    requireCommittedGraph();
    requireWriterTargetSource(target);
    var source = target.getDecision().getHead().getSource();
    var current = writerTargets.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (current == null || !Arrays.equals(current.toBytes(), target.toBytes())
        || epoch != target.getEpoch() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()
        || command.getRevision() != target.getRevision()
        || !Arrays.equals(command.getTarget(), target.toBytes())
        || !Arrays.equals(command.getMarker(), target.markerFor(command.getScope()
            .getReceiver().getDatanodeUuid()))) {
      throw new IOException("Writer adoption lost latest committed target revision or epoch");
    }
    // A change in ANY member boot invalidates authority for EVERY receiver of this revision.
    for (var member : target.getTarget().getPipelineIntent().getMembers()) {
      if (!member.getBootId().equals(installedFreshWriterBoot(member.getDatanodeUuid(), epoch))) {
        throw new IOException("Writer adoption target boot vector changed; rebase required");
      }
      var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          writerTransitionIntent(target.getDecision(), member.getDatanodeUuid()),
          target.getDecision().getHead().digest(),
          target.getDecision().getHead().getOperationId(), epoch,
          new DatacenterAsyncProof.Target(member.getDatanodeUuid(), member.getStorageId()),
          member.getBootId(), installedDatanodeObservation(member.getDatanodeUuid(), epoch),
          java.util.UUID.randomUUID().toString(), command.getScope().getWaitMillis());
      requireCurrentWriterTransition(target.getDecision(), new org.apache.hadoop.hdfs.security
          .token.block.DatacenterAsyncWriterTransitionCommand(scope,
              target.getDecision().toBytes()), epoch);
    }
    requireCurrentWriterTransition(target.getDecision(), new org.apache.hadoop.hdfs.security
        .token.block.DatacenterAsyncWriterTransitionCommand(command.getScope(),
            target.getDecision().toBytes()), epoch);
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
      prepareWriterAdoption(DatacenterAsyncWriterTarget target, String receiver,
      PrefixAdmission admission) throws IOException {
    if (target == null || admission == null) {
      throw new IOException("Writer adoption needs committed target and current owner");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      var head = target.getDecision().getHead();
      var member = target.getTarget().getPipelineIntent().getMembers().stream()
          .filter(m -> m.getDatanodeUuid().equals(receiver)).findFirst()
          .orElseThrow(() -> new IOException("No original writer adoption target"));
      var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          writerTransitionIntent(target.getDecision(), receiver), head.digest(),
          head.getOperationId(), epoch,
          new DatacenterAsyncProof.Target(receiver, member.getStorageId()), member.getBootId(),
          installedDatanodeObservation(receiver, epoch),
          java.util.UUID.randomUUID().toString(), 5000);
      var command = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterAdoptionCommand(scope, target.toBytes(), target.getRevision(),
              target.markerFor(receiver));
      requireCurrentWriterAdoption(target, command, epoch);
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerAdoption(command), org.apache.hadoop.util.Time.now() + 30000);
      requireCurrentWriterAdoption(target, command, epoch);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand
          .Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterAdoption");
    }
  }

  private void requireCurrentWriterAdoptedStatus(DatacenterAsyncWriterTarget target,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      long epoch) throws IOException {
    requireCommittedGraph();
    requireWriterTargetSource(target);
    var source = target.getDecision().getHead().getSource();
    var latest = writerTargets.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (latest == null || !Arrays.equals(latest.toBytes(), target.toBytes())
        || !Arrays.equals(command.getTarget(), target.toBytes())
        || command.getRevision() != target.getRevision() || epoch < target.getEpoch()
        || !Arrays.equals(command.getMarker(), target.markerFor(command.getScope()
            .getReceiver().getDatanodeUuid()))) {
      throw new IOException("Adopted-status lost latest namespace target or original marker");
    }
    // Unlike mutation34, observation35 uses fresh receiver boot/epoch over historical target.
    requireCurrentWriterTransition(target.getDecision(), new org.apache.hadoop.hdfs.security
        .token.block.DatacenterAsyncWriterTransitionCommand(command.getScope(),
            target.getDecision().toBytes()), epoch);
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand.Request
      prepareWriterAdoptedStatus(DatacenterAsyncWriterTarget target, String receiver,
      PrefixAdmission admission) throws IOException {
    if (target == null || admission == null) {
      throw new IOException("Adopted-status needs latest committed target and current owner");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      var head = target.getDecision().getHead();
      var member = target.getTarget().getPipelineIntent().getMembers().stream()
          .filter(m -> m.getDatanodeUuid().equals(receiver)).findFirst()
          .orElseThrow(() -> new IOException("No original adopted-status receiver"));
      var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          writerTransitionIntent(target.getDecision(), receiver), head.digest(),
          head.getOperationId(), epoch,
          new DatacenterAsyncProof.Target(receiver, member.getStorageId()),
          installedFreshWriterBoot(receiver, epoch), installedDatanodeObservation(receiver, epoch),
          java.util.UUID.randomUUID().toString(), 5000);
      var command = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterAdoptionCommand(scope, target.toBytes(), target.getRevision(),
              target.markerFor(receiver));
      requireCurrentWriterAdoptedStatus(target, command, epoch);
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerAdoptionStatus(command, null),
          org.apache.hadoop.util.Time.now() + 30000);
      requireCurrentWriterAdoptedStatus(target, command, epoch);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand
          .Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterAdoptedStatus");
    }
  }

  org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
      verifyWriterAdoptedStatus(org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterAdoptionCommand.Request request, byte[] encoded,
      PrefixAdmission admission) throws IOException {
    if (request == null || admission == null || encoded == null || encoded.length == 0
        || encoded.length > org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncWriterAdoptionStatus.MAX_BYTES) {
      throw new IOException("Missing adopted-status request or owner");
    }
    byte[] snapshot = encoded.clone();
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      admission.check();
      return verifyWriterAdoptedStatusUnderLock(request, snapshot, epoch, null);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncWriterAdoptedStatus");
    }
  }

  private org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
      verifyWriterAdoptedStatusUnderLock(org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterAdoptionCommand.Request request, byte[] encoded, long epoch,
      List<VerifiedAsyncProof> windows) throws IOException {
    var target = DatacenterAsyncWriterTarget.fromBytes(request.getCommand().getTarget());
    var response = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus
        .fromBytes(encoded);
    byte[] state = response.getState();
    byte[] fingerprint = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
        .hash(state);
    var command = request.getCommand();
    requireCurrentWriterAdoptedStatus(target, command, epoch);
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
        .WRITER_ADOPTED_STATUS_GRANT);
    var receipt = keys.verifyDatacenterAsyncProof(response.getReceipt(),
        DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_RECEIPT);
    grant.requireWriterAdoptionStatus(command, null);
    receipt.requireWriterAdoptionStatus(command, fingerprint);
    var value = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState
        .fromBytes(state);
    value.getPlan().requireStatusQuery(command);
    requireCurrentWriterAdoptedStatus(target, command, epoch);
    grant.requireWriterAdoptionStatus(command, null);
    receipt.requireWriterAdoptionStatus(command, fingerprint);
    if (windows != null) {
      windows.add(grant);
      windows.add(receipt);
    }
    return value; // Point-in-time observation, never an authority that survives return.
  }

  private void requireWriterTargetSource(DatacenterAsyncWriterTarget value) throws IOException {
    var source = value.getDecision().getHead().getSource();
    var decision = writerSuccessors.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (decision == null || !Arrays.equals(decision.toBytes(), value.getDecision().toBytes())) {
      throw new IOException("Writer target lost its immutable committed successor decision");
    }
    requireWriterSuccessorSource(decision);
  }

  private void applyWriterTarget(DatacenterAsyncWriterTarget value, boolean refresh, boolean image)
      throws IOException {
    requireWriterTargetSource(value);
    var source = value.getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var old = writerTargets.get(slot);
    if (old != null && Arrays.equals(old.toBytes(), value.toBytes())) {
      return;
    }
    if (old == null ? !image && (refresh || value.getRevision() != 1)
        : !refresh || old.getRevision() == Long.MAX_VALUE
            || value.getRevision() != old.getRevision() + 1 || value.getEpoch() < old.getEpoch()
            || !value.sameMarkers(old)) {
      throw new IOException("Writer target revision, epoch or original marker lineage changed");
    }
    writerTargets.put(slot, value);
  }

  DatacenterAsyncWriterTarget writerTarget(long fileId, ExtendedBlock block) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerTargets.get(key(fileId, block)); // History only, never a writable grant.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterTarget");
    }
  }

  private byte[] verifyWriterPreparedUnderLock(DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
          request, byte[] receipt, long epoch) throws IOException {
    return verifyWriterPreparedUnderLock(decision, request, receipt, epoch, null);
  }

  private byte[] verifyWriterPreparedUnderLock(DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand.Request
          request, byte[] receipt, long epoch, List<VerifiedAsyncProof> windows)
      throws IOException {
    requireCurrentWriterTransition(decision, request.getCommand(), epoch);
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(request.getGrant(), DatacenterAsyncProof.Purpose
        .WRITER_TRANSITION_PREPARE_GRANT);
    grant.requireWriterTransition(request.getCommand(), null);
    var proof = keys.verifyDatacenterAsyncProof(receipt, DatacenterAsyncProof.Purpose
        .WRITER_TRANSITION_PREPARED_RECEIPT);
    byte[] marker = proof.getClaims().getContentDigest();
    proof.requireWriterTransition(request.getCommand(), marker);
    if (windows != null) {
      windows.add(grant);
      windows.add(proof);
    }
    return marker;
  }

  DatacenterAsyncWriterTarget pinWriterTarget(DatacenterAsyncWriterSuccessor decision,
      long expectedRevision,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand
          .Request> requests, List<byte[]> receipts, PrefixAdmission admission) throws IOException {
    if (requests == null || receipts == null || requests.size() != receipts.size()) {
      throw new IOException("Missing prepared writer-target evidence");
    }
    var input = new ArrayList<DatacenterAsyncWriterTargetEvidence>();
    for (int n = 0; n < requests.size(); n++) {
      input.add(DatacenterAsyncWriterTargetEvidence.prepared(requests.get(n), receipts.get(n)));
    }
    return pinWriterTargetEvidence(decision, expectedRevision, input, admission);
  }

  private byte[] verifyWriterTargetEvidence(DatacenterAsyncWriterSuccessor decision,
      DatacenterAsyncWriterTargetEvidence input, long epoch, List<VerifiedAsyncProof> windows)
      throws IOException {
    if (input.getPrepared() != null) {
      return verifyWriterPreparedUnderLock(decision, input.getPrepared(), input.getResponse(),
          epoch, windows);
    }
    var state = verifyWriterAdoptedStatusUnderLock(input.getAdopted(), input.getResponse(), epoch,
        windows);
    if (!Arrays.equals(state.getPlan().getTarget().getDecision().toBytes(), decision.toBytes())) {
      throw new IOException("Adopted target evidence belongs to another successor decision");
    }
    return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
        .hash(state.getPlan().getMarker().toBytes()); // Original marker, NOT36 DATA/STATE digest.
  }

  private void requireWriterTargetWindows(List<VerifiedAsyncProof> windows) throws IOException {
    VerifiedAsyncProof earliest = null;
    for (var proof : windows) {
      var claim = proof.getClaims();
      proof.requireScope(claim.getFileId(), claim.getBlock(), claim.getEpoch(),
          claim.getOperation(), claim.getContractDigest(), claim.getTargets().get(0), false);
      if (earliest == null || proof.getExpiresAt() < earliest.getExpiresAt()) {
        earliest = proof;
      }
    }
    if (earliest != null) {
      var claim = earliest.getClaims();
      earliest.requireScope(claim.getFileId(), claim.getBlock(), claim.getEpoch(),
          claim.getOperation(), claim.getContractDigest(), claim.getTargets().get(0), false);
    } // Conservative key/skew-adjusted earliest expiry is checked LAST, before append.
  }

  DatacenterAsyncWriterTarget pinWriterTargetEvidence(DatacenterAsyncWriterSuccessor decision,
      long expectedRevision, List<DatacenterAsyncWriterTargetEvidence> input,
      PrefixAdmission admission) throws IOException {
    if (decision == null || admission == null || input == null || expectedRevision < 0
        || expectedRevision == Long.MAX_VALUE
        || input.size() != decision.getTarget().getPipelineIntent().getMembers().size()
        || input.stream().anyMatch(java.util.Objects::isNull)) {
      throw new IOException("Writer target needs bounded CAS and all independent typed sources");
    }
    var copied = List.copyOf(input);
    var evidence = new ArrayList<byte[]>();
    for (var entry : copied) {
      evidence.add(entry.getAudit());
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncWriterTarget result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      if (ns.isInSafeMode() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Writer target lost current QJM authority");
      }
      requireWriterSuccessorSource(decision);
      var source = decision.getHead().getSource();
      String slot = key(source.getFileId(), source.getAllocatedBlock());
      var currentDecision = writerSuccessors.get(slot);
      if (currentDecision == null
          || !Arrays.equals(currentDecision.toBytes(), decision.toBytes())) {
        throw new IOException("Writer target successor decision changed");
      }
      var old = writerTargets.get(slot);
      if (old != null && old.getRevision() == expectedRevision + 1
          && old.matchesEvidence(evidence)) {
        return old; // Exact committed retry is history, even across HA; no fresh capability.
      }
      if ((old == null ? 0 : old.getRevision()) != expectedRevision) {
        throw new IOException("Writer target compare-and-set revision changed");
      }
      requireReplacementRefreshWindow(slot, decision);
      var original = decision.getTarget().getPipelineIntent();
      var members = new ArrayList<org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncPipelineIntent.Member>();
      var markers = new ArrayList<byte[]>();
      for (int n = 0; n < copied.size(); n++) {
        var request = copied.get(n);
        var member = original.getMembers().get(n);
        if (!member.getDatanodeUuid().equals(request.getScope().getReceiver()
            .getDatanodeUuid())) {
          throw new IOException("Writer target repeats or reorders independent sources");
        }
        markers.add(verifyWriterTargetEvidence(decision, request, epoch, null));
        members.add(new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .Member(member.getDatanodeUuid(), member.getStorageId(), request.getScope()
                .getBoot(), member.getRack(), member.getDatacenter()));
      }
      var target = decision.getTarget();
      var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
          source.getFileId(), original.getCapacity(), epoch, original.getStreamId(),
          original.getAttemptId(), original.getContractDigest(), target.getReplication(), members,
          original.getChecksum());
      var reservation = new Reservation(target.getContract(), target.getFileId(),
          target.getAllocatedBlock(), target.getMaximumLength(), target.getReplication(), epoch,
          intent.getStreamId(), intent);
      result = new DatacenterAsyncWriterTarget(decision, reservation, expectedRevision + 1,
          markers, evidence);
      if (old != null && Arrays.equals(old.getTarget().toBytes(), reservation.toBytes())
          && result.sameMarkers(old)) {
        return old; // Fresh proofs of the same epoch/boot vector do not churn native edits.
      }
      var windows = new ArrayList<VerifiedAsyncProof>();
      for (var entry : copied) {
        verifyWriterTargetEvidence(decision, entry, epoch, windows);
      }
      requireWriterTargetWindows(windows);
      appendUnderWriteLock(DatacenterAsyncEditLogOp.writerTarget(result, old != null), null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "pinDatacenterAsyncWriterTarget");
    }
    ns.getEditLog().logSync(); // One shared target revision must commit before any future adoption.
    return result;
  }

  private void requireWriterOutcomeSource(DatacenterAsyncWriterAdoptionOutcome value)
      throws IOException {
    var target = value.getTarget();
    requireWriterTargetSource(target);
    var source = target.getDecision().getHead().getSource();
    var latest = writerTargets.get(key(source.getFileId(), source.getAllocatedBlock()));
    if (latest == null || target.getRevision() > latest.getRevision()
        || target.getEpoch() > latest.getEpoch() || !target.sameMarkers(latest)
        || !Arrays.equals(target.getDecision().toBytes(), latest.getDecision().toBytes())
        || (target.getRevision() == latest.getRevision()
            && !Arrays.equals(target.toBytes(), latest.toBytes()))) {
      throw new IOException("Adoption outcome lost its namespace target history");
    }
  }

  private void applyWriterOutcome(DatacenterAsyncWriterAdoptionOutcome value, boolean image)
      throws IOException {
    requireWriterOutcomeSource(value);
    var source = value.getTarget().getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var old = writerOutcomes.get(slot);
    if (old != null && Arrays.equals(old.toBytes(), value.toBytes())) {
      return;
    }
    if (old == null) {
      if (!image && value.getPreviousRevision() != 0) {
        throw new IOException("Missing preceding adoption outcome");
      }
    } else {
      old.requireSuccessor(value);
    }
    var migration = writerActivations.get(slot);
    if (migration != null && !Arrays.equals(migration.toBytes(), value.toBytes())) {
      migration.requireForwardPhysicalLineage(value);
      // The original migration remains the history anchor. Rebind the existing allocation
      // to current writer authority without allocating a block or charging the debt again.
      var prefix = DatacenterAsyncPrefixRecord.fromAdoptionOutcome(value);
      var updated = DatacenterAsyncEditLogOp.prefix(prefix);
      var allocation = prefix.getReservation();
      String destination = key(allocation.getFileId(), allocation.getAllocatedBlock());
      var current = graph.get(destination);
      if (writerActivations.containsKey(destination)
          || (current != null && current.record() != null)) {
        throw new IOException("Adoption outcome cannot reopen a sealed or replaced successor");
      }
      graph.put(destination, updated);
    }
    writerOutcomes.put(slot, value);
    writerReady.remove(slot); // A new accepted outcome requires fresh READY from every member.
  }

  DatacenterAsyncWriterAdoptionOutcome writerOutcome(long fileId, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerOutcomes.get(key(fileId, block));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterAdoptionOutcome");
    }
  }

  DatacenterAsyncWriterAdoptionOutcome commitWriterOutcome(DatacenterAsyncWriterTarget target,
      long expectedRevision, List<DatacenterAsyncWriterTargetEvidence> input,
      PrefixAdmission admission) throws IOException {
    if (target == null || input == null || admission == null || expectedRevision < 0
        || input.size() != target.getTarget().getPipelineIntent().getMembers().size()
        || input.stream().anyMatch(e -> e == null || e.getAdopted() == null)) {
      throw new IOException("Adoption outcome needs every current member's genuine35/36 status");
    }
    var copied = List.copyOf(input);
    var evidence = new ArrayList<byte[]>();
    for (var entry : copied) {
      evidence.add(entry.getAudit());
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncWriterAdoptionOutcome result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      requireWriterTargetSource(target);
      var source = target.getDecision().getHead().getSource();
      String slot = key(source.getFileId(), source.getAllocatedBlock());
      var latest = writerTargets.get(slot);
      if (latest == null || !Arrays.equals(latest.toBytes(), target.toBytes()) || ns.isInSafeMode()
          || epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Adoption outcome lost latest target or current QJM authority");
      }
      var old = writerOutcomes.get(slot);
      if (old != null && old.getPreviousRevision() == expectedRevision
          && Arrays.equals(old.getTarget().toBytes(), target.toBytes())
          && old.sameEvidence(evidence)) {
        return old; // Exact committed retry is history; never a fresh packet permission.
      }
      if ((old == null ? 0 : old.getTarget().getRevision()) != expectedRevision
          || target.getEpoch() != epoch) {
        throw new IOException("Adoption outcome CAS or target authority epoch changed");
      }
      requireReplacementRefreshWindow(slot, target.getDecision());
      var destination = target.getTarget().getAllocatedBlock();
      if (writerActivations.containsKey(key(source.getFileId(), destination))) {
        throw new IOException("Adoption outcome cannot reopen a replaced successor");
      }
      var windows = new ArrayList<VerifiedAsyncProof>();
      var states = verifyAllAdopted(target, copied, epoch, windows);
      if (old != null && Arrays.equals(old.getTarget().toBytes(), target.toBytes())
          && old.sameStates(states)) {
        return old; // Fresh observations of identical committed physical facts do not churn edits.
      }
      result = DatacenterAsyncWriterAdoptionOutcome.fromStates(target, expectedRevision, states,
          evidence);
      if (old != null) {
        old.requireSuccessor(result);
      }
      for (var entry : copied) {
        verifyWriterAdoptedStatusUnderLock(entry.getAdopted(), entry.getResponse(), epoch, windows);
      }
      requireWriterTargetWindows(windows);
      appendUnderWriteLock(DatacenterAsyncEditLogOp.writerOutcome(result), null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitDatacenterAsyncWriterAdoptionOutcome");
    }
    ns.getEditLog()
        .logSync(); // All physical acceptance facts committed BEFORE any future writer grant.
    return result;
  }

  private List<org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState>
      verifyAllAdopted(DatacenterAsyncWriterTarget target,
      List<DatacenterAsyncWriterTargetEvidence> copied, long epoch,
      List<VerifiedAsyncProof> windows) throws IOException {
    var states = new ArrayList<org.apache.hadoop.hdfs.server.datanode
        .DatacenterAsyncWriterAdoptedState>();
    if (copied.size() != target.getTarget().getPipelineIntent().getMembers().size()) {
      throw new IOException("Adoption requires every independent original member");
    }
    for (int n = 0; n < copied.size(); n++) {
      var entry = copied.get(n);
      var member = target.getTarget().getPipelineIntent().getMembers().get(n);
      if (entry == null || entry.getAdopted() == null
          || !member.getDatanodeUuid().equals(entry.getScope().getReceiver().getDatanodeUuid())
          || !member.getBootId().equals(entry.getScope().getBoot())) {
        throw new IOException("Adoption repeats/reorders sources or uses historical boot");
      }
      var state = verifyWriterAdoptedStatusUnderLock(entry.getAdopted(), entry.getResponse(),
          epoch, windows);
      if (!Arrays.equals(state.getPlan().getTarget().toBytes(), target.toBytes())) {
        throw new IOException("Adopted member has not installed the current full target");
      }
      states.add(state);
    }
    return states;
  }

  private void requireNoMigrationObligations(Reservation source) throws IOException {
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (deliveries.keySet().stream().anyMatch(k -> k.startsWith(slot + ":"))
        || prefixDeliveries.keySet().stream().anyMatch(k -> k.startsWith(slot + ":"))
        || retirements.containsKey(retirementKey(source.getFileId(), source.getAllocatedBlock()))) {
      throw new IOException(
          "Writer migration with old delivery/credit/retirement is not supported");
    }
  }

  private BlockInfo validateWriterActivationOwner(DatacenterAsyncWriterAdoptionOutcome value,
      boolean migrated) throws IOException {
    return validateWriterActivationOwner(value, migrated, false);
  }

  private BlockInfo validateWriterActivationOwner(DatacenterAsyncWriterAdoptionOutcome value,
      boolean migrated, boolean sealedOrLoading) throws IOException {
    return validateWriterActivationOwner(value, migrated, sealedOrLoading, false);
  }

  private BlockInfo validateWriterActivationOwner(DatacenterAsyncWriterAdoptionOutcome value,
      boolean migrated, boolean sealedOrLoading, boolean allowLaterGeneration) throws IOException {
    var allocation = value.getTarget().getTarget();
    var source = value.getTarget().getDecision().getHead().getSource();
    var inode = ns.getFSDirectory().getInode(source.getFileId());
    var block = ns.getBlockManager().getStoredBlock(source.getAllocatedBlock().getLocalBlock());
    long expected = (migrated ? allocation : source).getAllocatedBlock().getGenerationStamp();
    if (inode == null || !inode.isFile() || inode.asFile().isStriped() || block == null
        || (!sealedOrLoading && (!inode.asFile().isUnderConstruction()
            || block.isComplete() || block != inode.asFile().getLastBlock()))
        || block.getBlockCollectionId() != source.getFileId()
        || (block.getGenerationStamp() != expected
            && (!allowLaterGeneration || block.getGenerationStamp() < expected))
        || !allocation.getContract().equals(asyncProfile(XAttrStorage.readINodeXAttrs(inode)))
        || inode.asFile().getFileReplication() != allocation.getReplication()
        || allocation.getMaximumLength() > inode.asFile().getPreferredBlockSize()
        || block.getNumBytes() > allocation.getMaximumLength()
        || (!sealedOrLoading && block.getNumBytes() > value.getTarget().getDecision().getCut())) {
      throw new IOException("Writer migration lost native owner/contract/GS/cut");
    }
    return block;
  }

  private void validateWriterActivationGraph(DatacenterAsyncWriterAdoptionOutcome value)
      throws IOException {
    var source = value.getTarget().getDecision().getHead().getSource();
    var allocation = value.getTarget().getTarget();
    String origin = key(source.getFileId(), source.getAllocatedBlock());
    String destination = key(allocation.getFileId(), allocation.getAllocatedBlock());
    var event = graph.get(destination);
    var latest = writerOutcomes.get(origin);
    if (latest != null && !Arrays.equals(value.toBytes(), latest.toBytes())) {
      value.requireForwardPhysicalLineage(latest);
    }
    if (graph.containsKey(origin) || !origin.equals(writerActivationTargets.get(destination))) {
      throw new IOException("Writer migration lost its reserved generation lineage");
    }
    var successor = writerActivations.get(destination);
    if (successor != null) {
      var head = successor.getTarget().getDecision().getHead();
      if (event != null || !Arrays.equals(head.getSource().toBytes(),
          (latest == null ? allocation : latest.getTarget().getTarget()).toBytes())) {
        throw new IOException("Later writer migration changes its source reservation");
      }
      requireRepeatedWriterCheckpoint(head, origin);
      requireNoMigrationObligations(source);
      return; // Terminal migration validates the current native generation.
    }
    if (event == null) {
      throw new IOException("Writer migration lost its new reservation");
    }
    var current = latest == null ? value : latest;
    if (event.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR) {
      requireSuccessorSealLineage(current, event.record());
      var block = validateWriterActivationOwner(value, true, true);
      if (!block.isComplete() || block.getNumBytes() != event.record().getIdentity().getBlock()
          .getNumBytes()) {
        throw new IOException("Migrated seal lost the completed native block");
      }
      requireNoMigrationObligations(source);
      return;
    }
    var prefix = DatacenterAsyncPrefixRecord.fromAdoptionOutcome(current);
    var recorded = event.prefix();
    if (recorded == null) {
      throw new IOException("Writer migration lost its new reservation and confirmed prefix");
    }
    if (recorded.isAdoptionPrefix()) {
      if (!Arrays.equals(recorded.toBytes(), prefix.toBytes())) {
        throw new IOException("Writer migration changed its adopted prefix");
      }
      validateWriterActivationOwner(value, true, loadingSuccessorSealImage,
          loadingWriterChainImage);
    } else {
      requireReadyWriterPrefix(recorded);
      prefix.requireSuccessor(recorded);
      var block = validateWriterActivationOwner(value, true, true);
      var inode = ns.getFSDirectory().getInode(source.getFileId()).asFile();
      if (!inode.isUnderConstruction() || block.isComplete() || inode.getLastBlock() != block
          || block.getNumBytes() != recorded.toProto().getVisibleLength()) {
        throw new IOException("Recovered prefix lost its native open-block boundary");
      }
    }
    requireNoMigrationObligations(source);
  }

  private void applyWriterActivation(DatacenterAsyncWriterAdoptionOutcome value, boolean image)
      throws IOException {
    var source = value.getTarget().getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var existing = writerActivations.get(slot);
    if (existing != null) {
      if (!Arrays.equals(existing.toBytes(), value.toBytes())) {
        throw new IOException("Writer activation changes its immutable migration lineage");
      }
      validateWriterActivationGraph(existing);
      return;
    }
    var prefix = DatacenterAsyncPrefixRecord.fromAdoptionOutcome(value);
    // Bound all encodings before native mutation.
    var event = DatacenterAsyncEditLogOp.prefix(prefix);
    String next = key(prefix.getReservation().getFileId(),
        prefix.getReservation().getAllocatedBlock());
    if (graph.containsKey(next) || (image && graph.containsKey(slot)
        && !writerActivationTargets.containsKey(slot))) {
      throw new IOException("Writer migration collides with existing allocation");
    }
    if (!image) {
      requireWriterOutcomeSource(value);
      var accepted = writerOutcomes.get(slot);
      if (accepted == null || !Arrays.equals(accepted.toBytes(), value.toBytes())) {
        throw new IOException("Writer activation lacks its exact accepted all-member outcome");
      }
    }
    requireNoMigrationObligations(source);
    var block = validateWriterActivationOwner(value, image, image && loadingSuccessorSealImage,
        image && loadingWriterChainImage);
    if (!image || !loadingSuccessorSealImage) {
      block.setGenerationStamp(prefix.getReservation().getAllocatedBlock().getGenerationStamp());
      block.setNumBytes(value.getTarget().getDecision().getCut());
    }
    graph.remove(slot);
    graph.put(next, event);
    writerActivations.put(slot, value);
    writerActivationTargets.put(next, slot);
    // Same capacity/RF: one graph allocation, no second quota charge or old-GS credit.
  }

  ExtendedBlock writerControlBlock(long fileId, ExtendedBlock source) throws IOException {
    requireCommittedGraph();
    var version = source;
    if (!writerActivations.containsKey(key(fileId, version))) {
      return source;
    }
    while (true) {
      var migration = writerActivations.get(key(fileId, version));
      if (migration == null) {
        var event = graph.get(key(fileId, version));
        return event == null || event.record() == null ? version
            : event.record().getIdentity().getBlock();
      }
      validateWriterActivationGraph(migration);
      version = migration.getTarget().getTarget().getAllocatedBlock();
    }
  }

  DatacenterAsyncWriterAdoptionOutcome writerActivation(long fileId, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerActivations.get(key(fileId, block));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncWriterActivation");
    }
  }

  DatacenterAsyncWriterAdoptionOutcome activateWriter(DatacenterAsyncWriterAdoptionOutcome value,
      List<DatacenterAsyncWriterTargetEvidence> input, PrefixAdmission admission)
      throws IOException {
    if (value == null || input == null || admission == null
        || input.stream().anyMatch(e -> e == null)) {
      throw new IOException("Writer activation requires current owner and all physical evidence");
    }
    var copied = List.copyOf(input);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      var source = value.getTarget().getDecision().getHead().getSource();
      var old = writerActivations.get(key(source.getFileId(), source.getAllocatedBlock()));
      if (old != null) {
        if (!Arrays.equals(old.toBytes(), value.toBytes())) {
          throw new IOException("Activation retry changes its committed outcome");
        }
        validateWriterActivationGraph(old);
        return old; // History only; never grants WRITE or refreshes authority.
      }
      requireWriterOutcomeSource(value);
      if (ns.isInSafeMode() || value.getEpoch() != epoch
          || ns.getEditLog().getActiveQJMWriterEpoch() != epoch
          || !Arrays.equals(value.getTarget().toBytes(), writerTargets.get(
              key(source.getFileId(), source.getAllocatedBlock())).toBytes())) {
        throw new IOException("Writer activation lost latest target or current quorum epoch");
      }
      var windows = new ArrayList<VerifiedAsyncProof>();
      if (!value.sameStates(verifyAllAdopted(value.getTarget(), copied, epoch, windows))) {
        throw new IOException("Writer activation physical states changed since outcome commit");
      }
      requireNoMigrationObligations(source);
      validateWriterActivationOwner(value, false);
      var event = DatacenterAsyncEditLogOp.writerActivation(value);
      verifyAllAdopted(value.getTarget(), copied, epoch, windows);
      requireWriterTargetWindows(windows);
      appendUnderWriteLock(event, null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "activateDatacenterAsyncWriter");
    }
    ns.getEditLog().logSync(); // Migration durability precedes any future aware writer publication.
    return value;
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand.Request
      prepareWriterPublication(long fileId, ExtendedBlock block, String receiver,
      List<DatacenterAsyncWriterTargetEvidence> input, PrefixAdmission admission)
      throws IOException {
    if (input == null || admission == null || input.stream().anyMatch(e -> e == null)) {
      throw new IOException("Publication needs current owner and complete physical evidence");
    }
    var copied = List.copyOf(input);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      var migration = writerActivations.get(key(fileId, block));
      if (migration == null) {
        throw new IOException("Publication requires committed native namespace migration");
      }
      validateWriterActivationGraph(migration);
      var allocation = migration.getTarget().getTarget();
      var current = graph.get(key(fileId, allocation.getAllocatedBlock()));
      if (current == null || current.record() != null) {
        throw new IOException("Sealed or replaced successor cannot reopen writer publication");
      }
      var accepted = writerOutcomes.get(key(fileId, block));
      if (accepted == null) {
        throw new IOException("Publication requires a committed all-member outcome");
      }
      var target = accepted.getTarget();
      var head = target.getDecision().getHead();
      var member = target.getTarget().getPipelineIntent().getMembers().stream()
          .filter(m -> m.getDatanodeUuid().equals(receiver)).findFirst()
          .orElseThrow(() -> new IOException("Publication target is outside the successor"));
      var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze(
          writerTransitionIntent(target.getDecision(), receiver), head.digest(),
          head.getOperationId(), epoch,
          new DatacenterAsyncProof.Target(receiver, member.getStorageId()), member.getBootId(),
          installedDatanodeObservation(receiver, epoch), java.util.UUID.randomUUID().toString(),
          5000);
      var physical = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterAdoptionCommand(scope, target.toBytes(), target.getRevision(),
              target.markerFor(receiver));
      requireCurrentWriterAdoption(target, physical, epoch);
      var windows = new ArrayList<VerifiedAsyncProof>();
      if (!accepted.sameStates(verifyAllAdopted(target, copied, epoch, windows))) {
        throw new IOException("Publication no longer has every accepted physical member");
      }
      var command = new org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterPublicationCommand(physical, accepted.toBytes());
      long deadline = org.apache.hadoop.util.Time.now() + 30000;
      for (var window : windows) {
        deadline = Math.min(deadline, window.getExpiresAt());
      }
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.writerPublication(command), deadline);
      requireCurrentWriterAdoption(target, physical, epoch);
      verifyAllAdopted(target, copied, epoch, windows);
      requireWriterTargetWindows(windows);
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand
          .Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncWriterPublication");
    }
  }

  DatacenterAsyncWriterReady commitWriterReady(long file, ExtendedBlock source,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand
          .Request> requests, List<byte[]> receipts,
      List<DatacenterAsyncWriterTargetEvidence> input, PrefixAdmission admission)
      throws IOException {
    if (admission == null) {
      throw new IOException("Writer readiness requires a file and lease owner");
    }
    var evidence = new WriterReadyEvidence(requests, receipts, input);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncWriterReady ready;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      var windows = new ArrayList<VerifiedAsyncProof>();
      var accepted = requireReadyOutcome(slot, epoch, evidence.commands.size());
      byte[] audit = verifyCurrentWriterReady(accepted, evidence, windows, null, null);
      requireWriterTargetWindows(windows);
      var existing = writerReady.get(slot);
      if (existing != null) {
        return existing;
      }
      ready = new DatacenterAsyncWriterReady(accepted, audit);
      appendUnderWriteLock(DatacenterAsyncEditLogOp.writerReady(ready), null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitDatacenterAsyncWriterReady");
    }
    ns.getEditLog().logSync();
    return ready;
  }

  List<byte[]> issueWriterReadyGrants(long file, ExtendedBlock source,
      List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand
          .Request> requests, List<byte[]> receipts,
      List<DatacenterAsyncWriterTargetEvidence> input, PrefixAdmission admission,
      DatacenterAsyncProof.Purpose purpose)
      throws IOException {
    if (purpose != DatacenterAsyncProof.Purpose.WRITER_ACTIVATION_GRANT
        && purpose != DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT) {
      throw new IOException("Unsupported READY grant purpose");
    }
    if (admission == null) {
      throw new IOException("Writer readiness requires a file and lease owner");
    }
    var evidence = new WriterReadyEvidence(requests, receipts, input);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      admission.check();
      String slot = key(file, source);
      var accepted = requireReadyOutcome(slot, epoch, evidence.commands.size());
      var ready = writerReady.get(slot);
      if (ready == null || !Arrays.equals(ready.outcome().toBytes(), accepted.toBytes())) {
        throw new IOException("Writer grant needs a committed all-member READY");
      }
      var windows = new ArrayList<VerifiedAsyncProof>();
      var claims = new ArrayList<DatacenterAsyncProof.Claims>();
      verifyCurrentWriterReady(accepted, evidence, windows, claims, purpose);
      long deadline = org.apache.hadoop.util.Time.now() + 30000;
      for (var window : windows) {
        deadline = Math.min(deadline, window.getExpiresAt());
      }
      requireWriterTargetWindows(windows);
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      var grants = new ArrayList<byte[]>();
      for (var claim : claims) {
        grants.add(keys.generateDatacenterAsyncProof(claim, deadline));
      }
      requireWriterTargetWindows(windows);
      return List.copyOf(grants);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncWriterReadyGrants");
    }
  }

  private static final class WriterReadyEvidence {
    private final List<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand.Request> commands;
    private final List<byte[]> replies;
    private final List<DatacenterAsyncWriterTargetEvidence> adoption;

    private WriterReadyEvidence(
        List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand
            .Request> requests, List<byte[]> receipts,
        List<DatacenterAsyncWriterTargetEvidence> input) throws IOException {
      if (requests == null || receipts == null || input == null
          || requests.size() != receipts.size() || requests.size() != input.size()
          || requests.size() > DatacenterAsyncProof.MAX_TARGETS
          || requests.stream().anyMatch(java.util.Objects::isNull)
          || receipts.stream().anyMatch(b -> b == null || b.length > DatacenterAsyncProof.MAX_BYTES)
          || input.stream().anyMatch(java.util.Objects::isNull)) {
        throw new IOException("Writer READY needs complete publication evidence");
      }
      commands = List.copyOf(requests);
      replies = new ArrayList<byte[]>();
      receipts.forEach(r -> replies.add(r.clone()));
      adoption = List.copyOf(input);
    }
  }

  private DatacenterAsyncWriterAdoptionOutcome requireReadyOutcome(String slot, long epoch,
      int count) throws IOException {
    var accepted = writerOutcomes.get(slot);
    var migration = writerActivations.get(slot);
    if (migration == null || accepted == null || ns.isInSafeMode() || accepted.getEpoch() != epoch
        || accepted.getTarget().getTarget().getPipelineIntent().getMembers().size() != count) {
      throw new IOException("Writer READY requires the current migration and every member");
    }
    validateWriterActivationGraph(migration);
    var allocation = accepted.getTarget().getTarget();
    String successor = key(allocation.getFileId(), allocation.getAllocatedBlock());
    if (graph.get(successor).record() != null || writerRecoveries.containsKey(successor)) {
      throw new IOException("Sealed or recovering successor cannot issue writer READY or grants");
    }
    return accepted;
  }

  private byte[] verifyCurrentWriterReady(DatacenterAsyncWriterAdoptionOutcome outcome,
      WriterReadyEvidence evidence, List<VerifiedAsyncProof> windows,
      List<DatacenterAsyncProof.Claims> grants, DatacenterAsyncProof.Purpose purpose)
      throws IOException {
    var states = verifyAllAdopted(outcome.getTarget(), evidence.adoption, outcome.getEpoch(),
        windows);
    if (!outcome.sameStates(states)) {
      throw new IOException("Writer READY changed accepted adoption states");
    }
    var target = outcome.getTarget();
    var members = target.getTarget().getPipelineIntent().getMembers();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var audit = new java.io.ByteArrayOutputStream();
    for (int i = 0; i < members.size(); i++) {
      var request = evidence.commands.get(i);
      var command = request.getCommand();
      var scope = command.getScope();
      var member = members.get(i);
      if (!member.getDatanodeUuid().equals(scope.getReceiver().getDatanodeUuid())
          || !member.getStorageId().equals(scope.getReceiver().getStorageId())
          || !member.getBootId().equals(scope.getBoot())
          || !Arrays.equals(command.getMigration(), outcome.toBytes())) {
        throw new IOException("Writer READY evidence belongs to another member or revision");
      }
      requireCurrentWriterAdoption(target, command.getTarget(), outcome.getEpoch());
      var grant = keys.verifyDatacenterAsyncProof(request.getGrant(),
          DatacenterAsyncProof.Purpose.WRITER_PUBLICATION_GRANT);
      grant.requireWriterPublication(command);
      var proof = keys.verifyDatacenterAsyncProof(evidence.replies.get(i),
          DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT);
      var state = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterPublicationIntent
          .create(outcome, states.get(i));
      byte[] binding = writerEvidenceHash(state.toBytes());
      proof.requireWriterReady(command, binding);
      if (purpose == DatacenterAsyncProof.Purpose.WRITER_ACTIVATION_GRANT) {
        grants.add(DatacenterAsyncProof.writerActivation(command, binding));
      } else if (purpose == DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT) {
        var reservation = target.getTarget();
        grants.add(DatacenterAsyncProof.writerResume(reservation.getPipelineIntent(),
            target.getDecision().getCut(), scope.getReceiver(), binding,
            reservation.getContract().isHflushLocalSync()));
      }
      windows.add(grant);
      windows.add(proof);
      audit.write(writerEvidenceHash(evidence.replies.get(i)));
    }
    return writerEvidenceHash(audit.toByteArray());
  }

  private static byte[] writerEvidenceHash(byte[] bytes) throws IOException {
    return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.hash(bytes);
  }

  private void applyWriterReady(DatacenterAsyncWriterReady value) throws IOException {
    var source = value.outcome().getTarget().getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    var accepted = writerOutcomes.get(slot);
    if (!writerActivations.containsKey(slot) || accepted == null
        || !Arrays.equals(accepted.toBytes(), value.outcome().toBytes())
        || writerReady.putIfAbsent(slot, value) != null) {
      throw new IOException("Duplicate writer READY or missing accepted migration");
    }
  }

  DatacenterAsyncWriterReady recordedWriterReady(long file, ExtendedBlock block)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return writerReady.get(key(file, block));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getRecordedWriterReady");
    }
  }

  Reservation reservationForWriter(long fileId, ExtendedBlock block) throws IOException {
    requireCommittedGraph();
    var event = graph.get(key(fileId, block));
    if (event == null || event.record() != null || event.reservation() == null
        || event.reservation().getPipelineIntent() == null) {
      throw new IOException("No bound allocation for this native async writer");
    }
    return event.reservation();
  }

  Reservation reservationForSeal(long fileId, ExtendedBlock block) throws IOException {
    requireCommittedGraph();
    var event = graph.get(key(fileId, block));
    var allocation = event == null ? null : event.record() == null ? event.reservation()
        : event.record().getReservation();
    if (allocation == null || allocation.getPipelineIntent() == null) {
      throw new IOException("No bound allocation for native async seal");
    }
    return allocation;
  }

  /** Validate current all-member successor evidence before a journaled close can be proposed. */
  byte[] verifyWriterFinalizedReceipts(long file, ExtendedBlock source, ExtendedBlock exact,
      List<byte[]> receipts, PrefixAdmission admission) throws IOException {
    var proofs = decodeSuccessorReceipts(receipts);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrentSuccessorSealOwner(epoch, admission);
      return verifyWriterFinalizedUnderLock(file, source, exact, proofs, epoch);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyWriterFinalizedReceipts");
    }
  }

  private List<VerifiedAsyncProof> decodeSuccessorReceipts(List<byte[]> receipts)
      throws IOException {
    if (receipts == null || receipts.isEmpty()
        || receipts.size() > DatacenterAsyncProof.MAX_TARGETS) {
      throw new IOException("Successor seal requires every current FINALIZED receipt");
    }
    var proofs = new ArrayList<VerifiedAsyncProof>();
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    for (byte[] frame : receipts) {
      proofs.add(keys.verifyDatacenterAsyncProof(frame,
          DatacenterAsyncProof.Purpose.WRITER_FINALIZED_RECEIPT));
    }
    return proofs;
  }

  private void requireCurrentSuccessorSealOwner(long epoch, PrefixAdmission admission)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    if (admission == null || epoch != ns.getEditLog().getActiveQJMWriterEpoch()
        || ns.isInSafeMode()) {
      throw new IOException("Successor seal lost current owner or QJM writer authority");
    }
    admission.check();
  }

  private byte[] verifyWriterFinalizedUnderLock(long file, ExtendedBlock source,
      ExtendedBlock exact, List<VerifiedAsyncProof> proofs, long epoch) throws IOException {
    String slot = key(file, source);
    var outcome = requireReadyOutcome(slot, epoch, proofs.size());
    var ready = writerReady.get(slot);
    var target = outcome.getTarget();
    var allocation = target.getTarget();
    var capacity = allocation.getPipelineIntent().getCapacity();
    if (ready == null || !Arrays.equals(ready.outcome().toBytes(), outcome.toBytes())
        || !capacity.equals(exact) || exact.getGenerationStamp() != capacity.getGenerationStamp()
        || exact.getNumBytes() < target.getDecision().getCut()
        || exact.getNumBytes() > capacity.getNumBytes()) {
      throw new IOException("Successor seal differs from the current READY block or cut");
    }
    validateReceiptSet(allocation, exact, epoch, true, proofs);
    byte[] digest = proofs.get(0).getClaims().getContentDigest();
    for (var proof : proofs) {
      if (!java.security.MessageDigest.isEqual(digest, proof.getClaims().getContentDigest())) {
        throw new IOException("Recovered FINALIZED replicas disagree on content");
      }
    }
    if (exact.getNumBytes() == target.getDecision().getCut()
        && !java.security.MessageDigest.isEqual(digest,
            target.getDecision().getContentDigest())) {
      throw new IOException("Successor seal changes its confirmed recovered prefix");
    }
    return digest;
  }

  DatacenterAsyncBlockRecord commitWriterSuccessorSeal(long file, ExtendedBlock source,
      ExtendedBlock exact, String boundary, List<byte[]> receipts, PrefixAdmission admission)
      throws IOException {
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncBlockRecord result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      requireCurrentSuccessorSealOwner(epoch, admission);
      var event = graph.get(key(file, exact));
      if (event != null && event.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR) {
        var record = event.record();
        if (!record.getIdentity().getOperationId().equals(boundary)
            || record.getIdentity().getBlock().getNumBytes() != exact.getNumBytes()) {
          throw new IOException("Successor seal retry changes its committed result");
        }
        var migration = writerActivations.get(key(file, source));
        if (migration == null) {
          throw new IOException("Successor seal retry lost its original migration");
        }
        requireSuccessorSealLineage(writerOutcomes.get(key(file, source)), record);
        return record; // History only, never new packet or inventory authority.
      }
      byte[] digest = verifyWriterFinalizedUnderLock(file, source, exact,
          decodeSuccessorReceipts(receipts), epoch);
      var outcome = writerOutcomes.get(key(file, source));
      var allocation = outcome.getTarget().getTarget();
      var identity = new DatacenterAsyncBlockRecord.Identity(file, exact, epoch, boundary,
          allocation.getPipelineIntent().getContractDigest(), digest);
      var evidence = new ArrayList<DatacenterAsyncBlockRecord.Evidence>();
      for (var member : allocation.getPipelineIntent().getMembers()) {
        evidence.add(new DatacenterAsyncBlockRecord.Evidence(identity, member.getDatanodeUuid(),
            member.getStorageId(), member.getRack(), member.getDatacenter(), epoch, true));
      }
      result = DatacenterAsyncBlockRecord.seal(allocation.getContract(), identity,
          allocation.getReplication(), 1, true, evidence).withReservation(allocation);
      appendUnderWriteLock(DatacenterAsyncEditLogOp.successorSeal(result), null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitWriterSuccessorSeal");
    }
    ns.getEditLog().logSync();
    return result;
  }

  private void requireSuccessorSealLineage(DatacenterAsyncWriterAdoptionOutcome outcome,
      DatacenterAsyncBlockRecord record) throws IOException {
    if (outcome == null) {
      throw new IOException("Successor seal requires a committed adoption outcome");
    }
    var target = outcome.getTarget();
    var allocation = target.getTarget();
    var head = target.getDecision().getHead().getSource();
    var ready = writerReady.get(key(head.getFileId(), head.getAllocatedBlock()));
    var version = record.getIdentity().getBlock();
    long cut = target.getDecision().getCut();
    if (ready == null || !Arrays.equals(ready.outcome().toBytes(), outcome.toBytes())
        || record.isCancelled() || !record.isLocalBarrierSynced() || !record.isSyncRequired()
        || record.getIdentity().getEpoch() != outcome.getEpoch()
        || record.getAuthorityEpoch() < outcome.getEpoch()
        || record.getReservation() == null
        || !Arrays.equals(record.getReservation().toBytes(), allocation.toBytes())
        || version.getNumBytes() < cut || version.getNumBytes() > allocation.getMaximumLength()
        || (version.getNumBytes() == cut && !Arrays.equals(
            record.getIdentity().getChecksumDigest(), target.getDecision().getContentDigest()))) {
      throw new IOException("Successor seal does not match its committed READY or cut");
    }
    allocation.requireCoveredSeal(record);
  }

  private void requireSuccessorSealEvent(DatacenterAsyncBlockRecord record,
      String slot, DatacenterAsyncEditLogOp old) throws IOException {
    String origin = writerActivationTargets.get(slot);
    if (origin == null || old == null || old.prefix() == null
        || writerRecoveries.containsKey(slot)) {
      throw new IOException("Successor seal requires a migrated prefix without active recovery");
    }
    requireSuccessorSealLineage(writerOutcomes.get(origin), record);
  }

  /** Authenticated exact FINALIZED copies; no implicit force or client-supplied sync assertion. */
  DatacenterAsyncBlockRecord commitSeal(Reservation allocation, String boundary, long length,
      boolean sync, List<byte[]> receipts, PrefixAdmission admission) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    DatacenterAsyncBlockRecord proposal;
    var verified = new ArrayList<VerifiedAsyncProof>();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (admission != null) {
        admission.check();
      }
      if (allocation == null || allocation.getPipelineIntent() == null || boundary == null
          || length <= 0 || receipts == null
          || receipts.size() != allocation.getPipelineIntent().getMembers().size()) {
        throw new IOException("Native seal requires exact reserved local FINALIZED receipts");
      }
      var old = graph.get(key(allocation.getFileId(), allocation.getAllocatedBlock()));
      if (old == null || !Arrays.equals(reservationForSeal(allocation.getFileId(),
          allocation.getAllocatedBlock()).toBytes(), allocation.toBytes())) {
        throw new IOException("Native seal changes committed allocation");
      }
      boolean force = sync || allocation.getContract().isHflushLocalSync();
      if (old.record() != null) {
        var record = old.record();
        if (!record.getIdentity().getOperationId().equals(boundary)
            || record.getIdentity().getBlock().getNumBytes() != length) {
          throw new IOException("Seal retry changes its committed boundary/result");
        }
        if (record.isSyncRequired() == force
            || (force && record.getDurablePrefix() == length)) {
          return record; // Historical ACK only; not renewed authority or inventory.
        }
        if (!force) {
          throw new IOException("Seal retry cannot weaken its committed sync requirement");
        }
      }
      long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
      if (old.record() == null && epoch != allocation.getAuthorityEpoch()) {
        throw new IOException("Old writer attempt requires aware recovery before new seal");
      }
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      if (keys == null) {
        throw new IOException("Native seal requires block signing keys");
      }
      byte[] digest = null;
      boolean allSynced = true;
      for (byte[] encoded : receipts) {
        var proof = keys.verifyDatacenterAsyncProof(encoded,
            DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT);
        verified.add(proof);
        byte[] hash = proof.getClaims().getContentDigest();
        if (digest != null && !java.security.MessageDigest.isEqual(digest, hash)) {
          throw new IOException("Native FINALIZED replicas disagree on content");
        }
        digest = hash;
        allSynced &= proof.getClaims().getSync();
      }
      var version = allocation.getAllocatedBlock();
      version.setNumBytes(length);
      validateReceiptSet(allocation, version, epoch, force, verified);
      var identity = old.record() == null ? new DatacenterAsyncBlockRecord.Identity(
          allocation.getFileId(), version, epoch, boundary,
          allocation.getPipelineIntent().getContractDigest(), digest) : old.record().getIdentity();
      if (!java.security.MessageDigest.isEqual(identity.getChecksumDigest(), digest)) {
        throw new IOException("Durability upgrade changes sealed block contents");
      }
      var evidence = new ArrayList<DatacenterAsyncBlockRecord.Evidence>();
      var members = allocation.getPipelineIntent().getMembers();
      for (int i = 0; i < members.size(); i++) {
        var member = members.get(i);
        evidence.add(new DatacenterAsyncBlockRecord.Evidence(identity, member.getDatanodeUuid(),
            member.getStorageId(), member.getRack(), member.getDatacenter(), epoch,
            verified.get(i).getClaims().getSync()));
      }
      long durable = old.prefix() == null ? 0 : old.prefix().toProto().getDurableLength();
      byte[] durableHash = old.prefix() == null ? DatacenterAsyncPrefixRecord.emptyDigest()
          : old.prefix().toProto().getDurableDigest().toByteArray();
      proposal = old.record() == null ? DatacenterAsyncBlockRecord.seal(
          allocation.getContract(), identity,
          allocation.getReplication(), 1, force, evidence)
          .withDurablePrefix(allSynced ? length : durable, allSynced ? digest : durableHash)
          .withReservation(allocation) : old.record().withDurabilityEvidence(epoch, evidence);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareNativeAsyncSeal");
    }
    write(DatacenterAsyncEditLogOp.record(proposal), verified, admission);
    return proposal;
  }

  /** Internal barrier adapter; the public caller still owes file/lease authorization. */
  DatacenterAsyncPrefixRecord commitPrefix(Reservation allocation, String boundary,
      long length, boolean sync, List<byte[]> receipts) throws IOException {
    return commitPrefix(allocation, boundary, length, sync, receipts, null);
  }

  DatacenterAsyncPrefixRecord commitPrefix(Reservation allocation, String boundary,
      long length, boolean sync, List<byte[]> receipts, PrefixAdmission admission)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    DatacenterAsyncPrefixRecord proposal;
    List<VerifiedAsyncProof> verified = new ArrayList<>();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (admission != null) {
        admission.check();
      }
      if (allocation == null || allocation.getPipelineIntent() == null || boundary == null
          || length <= 0 || receipts == null
          || receipts.size() != allocation.getPipelineIntent().getMembers().size()) {
        throw new IOException("Native prefix requires the exact reserved pipeline receipts");
      }
      var old = graph.get(key(allocation.getFileId(), allocation.getAllocatedBlock()));
      if (old == null || old.reservation() == null
          || !Arrays.equals(old.reservation().toBytes(), allocation.toBytes())) {
        throw new IOException("Native prefix has no matching committed allocation");
      }
      boolean force = sync || allocation.getContract().isHflushLocalSync();
      if (old.prefix() != null && old.prefix().toProto().getBoundaryId().equals(boundary)) {
        if (old.prefix().toProto().getVisibleLength() != length
            || old.prefix().toProto().getSyncRequired() != force) {
          throw new IOException("Prefix boundary retry changes its original request");
        }
        return old.prefix(); // Already committed; historical result is not fresh authorization.
      }
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      if (keys == null) {
        throw new IOException("Native prefix requires block signing keys");
      }
      long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
      var builder = DatacenterAsyncPrefixRecordProto.newBuilder().setFormatVersion(1)
          .setReservation(ByteString.copyFrom(allocation.toBytes())).setAuthorityEpoch(epoch)
          .setBoundaryId(boundary).setVisibleLength(length).setSyncRequired(force);
      byte[] digest = null;
      boolean allSynced = true;
      for (byte[] encoded : receipts) {
        var purpose = DatacenterAsyncProof.fromBytes(encoded).getClaims().getPurpose();
        if (purpose != DatacenterAsyncProof.Purpose.BOUND_PREFIX_RECEIPT
            && purpose != DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT) {
          throw new IOException("Native prefix accepts only bound physical receipts");
        }
        var proof = keys.verifyDatacenterAsyncProof(encoded, purpose);
        verified.add(proof);
        var claim = proof.getClaims();
        if (digest != null && !java.security.MessageDigest.isEqual(digest,
            claim.getContentDigest())) {
          throw new IOException("Local prefix replicas disagree on content");
        }
        digest = claim.getContentDigest();
        allSynced &= claim.getSync();
        var target = claim.getTargets().get(0);
        builder.addObservations(DatacenterAsyncPrefixRecordProto.Observation.newBuilder()
            .setDatanodeUuid(target.getDatanodeUuid()).setStorageId(target.getStorageId())
            .setNonce(target.getObservationNonce()).setExpiresAt(proof.getExpiresAt())
            .setSynced(claim.getSync()));
      }
      long durable = old.prefix() == null ? 0 : old.prefix().toProto().getDurableLength();
      byte[] durableDigest = old.prefix() == null ? DatacenterAsyncPrefixRecord.emptyDigest()
          : old.prefix().toProto().getDurableDigest().toByteArray();
      builder.setVisibleDigest(ByteString.copyFrom(digest))
          .setDurableLength(allSynced ? length : durable)
          .setDurableDigest(ByteString.copyFrom(allSynced ? digest : durableDigest));
      proposal = DatacenterAsyncPrefixRecord.fromProto(builder.build());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareNativeAsyncPrefix");
    }
    write(DatacenterAsyncEditLogOp.prefix(proposal), verified, admission);
    return proposal; // Only after the native shared journal logSync completed.
  }

  private void validateLivePrefix(DatacenterAsyncPrefixRecord prefix,
      List<VerifiedAsyncProof> receipts) throws IOException {
    var value = prefix.toProto();
    var allocation = prefix.getReservation();
    var version = allocation.getAllocatedBlock();
    version.setNumBytes(value.getVisibleLength());
    validateReceiptSet(allocation, version, value.getAuthorityEpoch(), value.getSyncRequired(),
        receipts);
  }

  private void validateReceiptSet(Reservation allocation, ExtendedBlock version, long epoch,
      boolean requireSync, List<VerifiedAsyncProof> receipts) throws IOException {
    var intent = allocation.getPipelineIntent();
    if (receipts == null || receipts.size() != intent.getMembers().size()) {
      throw new IOException("Prefix mutation requires live authenticated receipts");
    }
    var policy = ns.getBlockManager().getBlockPlacementPolicy();
    if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Native prefix requires datacenter placement");
    }
    for (int i = 0; i < receipts.size(); i++) {
      var proof = receipts.get(i);
      var member = intent.getMembers().get(i);
      proof.requirePipelineIntent(intent);
      proof.requireScope(allocation.getFileId(), version, epoch,
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), requireSync);
      proof.requireObservationNonce(installedDatanodeObservation(member.getDatanodeUuid(),
          epoch));
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
      ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter) policy)
          .validateAsyncIntentStorage(allocation.getContract(), member,
              dn == null ? null : dn.getStorageInfo(member.getStorageId()));
    }
  }

  private void write(DatacenterAsyncEditLogOp event) throws IOException {
    write(event, null, null);
  }

  private void write(DatacenterAsyncEditLogOp event, List<VerifiedAsyncProof> receipts,
      PrefixAdmission admission) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      appendUnderWriteLock(event, receipts, admission);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitAsyncBlockState");
    }
    ns.getEditLog().logSync();
  }

  private void appendUnderWriteLock(DatacenterAsyncEditLogOp event,
      List<VerifiedAsyncProof> receipts, PrefixAdmission admission) throws IOException {
    if (!ns.hasWriteLock(RwLockMode.GLOBAL)) {
      throw new IOException("Native async append requires the namespace write lock");
    }
    ns.checkOperation(OperationCategory.WRITE);
    if (ns.isInSafeMode()) {
      throw new IOException("Cannot commit async state in safe mode");
    }
    ns.requireEffectiveLayoutVersionForFeature(
        NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE);
    DatacenterAsyncEditLogOp.requireLayout(ns.getEditLog().getCurrentSegmentLayoutVersion());
    if (!sealed()) {
      throw new IOException("Async native journal requires a persistent namespace seal");
    }
    long writerEpoch = ns.getEditLog().getActiveQJMWriterEpoch();
    long eventEpoch = event.blockReleaseReceipt() != null
        ? event.blockReleaseReceipt().getClaims().getEpoch()
        : event.writerReady() != null ? event.writerReady().outcome().getEpoch()
        : event.writerActivation() != null ? event.writerActivation().getEpoch()
        : event.writerOutcome() != null ? event.writerOutcome().getEpoch()
        : event.writerTarget() != null ? event.writerTarget().getEpoch()
        : event.writerSuccessor() != null ? event.writerSuccessor().getEpoch()
        : event.writerBarrier() != null ? event.writerBarrier().getEpoch()
        : event.writerRecovery() != null ? event.writerRecovery().getEpoch()
        : event.retirementReclaimed() != null ? event.retirementReclaimed().getEpoch()
        : event.retirementAbort() != null ? event.retirementAbort().getEpoch()
        : event.retirementAbortIntent() != null ? event.retirementAbortIntent().getEpoch()
        : event.retirementFinish() != null ? event.retirementFinish().getEpoch()
        : event.retirementRecovery() != null ? event.retirementRecovery().getEpoch()
        : event.retirementAuthorization() != null
        ? event.retirementAuthorization().getEpoch()
        : event.retirement() != null ? event.retirement().getEpoch()
        : event.prefixDelivery() != null
        ? event.prefixDelivery().getAttempt().getAuthorityEpoch()
        : event.delivery() != null ? event.delivery().getAuthorityEpoch()
        : event.prefix() != null ? event.prefix().toProto().getAuthorityEpoch()
        : event.record() == null ? event.reservation().getAuthorityEpoch()
        : event.record().getAuthorityEpoch();
    boolean discardsOldState = event.kind() == DatacenterAsyncEditLogOp.Kind.DISCARD
        || event.kind() == DatacenterAsyncEditLogOp.Kind.DISCARD_UNAUTHORIZED_RETIREMENT;
    if (eventEpoch > writerEpoch || (!discardsOldState && eventEpoch != writerEpoch)) {
      throw new IOException("Async metadata uses stale writer authority");
    }
    if (event.writerRecovery() == null && event.reservation() != null && event.prefix() == null) {
      requireNoWriterRecovery(event.reservation().getFileId(),
          event.reservation().getAllocatedBlock());
    }
    if (event.record() != null
        && event.kind() != DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR
        && !isRecoveredSealUpdate(event, graph.get(key(event.record().getIdentity().getFileId(),
            event.record().getIdentity().getBlock())))) {
      requireNoWriterRecovery(event.record().getIdentity().getFileId(),
          event.record().getIdentity().getBlock());
    }
    if (lastMutationTx == Long.MAX_VALUE) {
      throw new IOException("Async journal outcome requires namespace recovery");
    }
    if (event.prefix() != null) {
      requireReadyWriterPrefix(event.prefix());
      if (admission != null) {
        admission.check(); // Recheck lease/ACL after obtaining the native write lock.
      }
      validateLivePrefix(event.prefix(), receipts);
    } else if (event.record() != null && receipts != null) {
      requireNoWriterRecovery(event.record().getIdentity().getFileId(),
          event.record().getIdentity().getBlock());
      if (admission != null) {
        admission.check();
      }
      for (var proof : receipts) {
        if (proof.getClaims().getPurpose()
            != DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT) {
          throw new IOException("Seal requires physical FINALIZED receipt purpose");
        }
      }
      var record = event.record();
      validateReceiptSet(record.getReservation(), record.getIdentity().getBlock(),
          record.getAuthorityEpoch(), record.isSyncRequired(), receipts);
    }
    // Semantic/owner validation precedes effects; logEdit uses the same native
    // transaction stream as the inode/block changes, not a side database.
    apply(event, false);
    long previousTx = lastMutationTx;
    lastMutationTx = Long.MAX_VALUE;
    lastMutationTx = Math.max(previousTx, ns.getEditLog().logDatacenterAsync(event));
  }

  void stageAllocation(Reservation value) throws IOException {
    appendUnderWriteLock(DatacenterAsyncEditLogOp.reservation(value, false), null, null);
  }

  /** Capacity preflight only. The real allocation/reservation is staged under this SAME lock. */
  void checkAllocationCapacity(Reservation value, DatacenterAsyncBacklog.Limits limits)
      throws IOException {
    if (!ns.hasWriteLock(RwLockMode.GLOBAL)) {
      throw new IOException("Async admission requires the namespace write lock");
    }
    if (lastMutationTx != Long.MAX_VALUE && lastMutationTx > ns.getEditLog().getSyncTxId()) {
      throw new NotReplicatedYetException("Awaiting native async graph commit before allocation");
    }
    var journal = new DatacenterAsyncBacklog.Journal() {
      @Override
      public void reserve(Reservation proposed) {
        java.util.Objects.requireNonNull(proposed); // Pure capacity check, no side database.
      }
      @Override
      public void record(DatacenterAsyncBlockRecord record) throws IOException {
        throw new IOException("Capacity-only journal cannot publish a seal");
      }
      @Override
      public void discard(Reservation allocation) throws IOException {
        throw new IOException("Capacity-only journal cannot discard an obligation");
      }
    };
    var cut = committedSnapshot();
    // Historical receipts identify candidates, while current native membership and
    // topology determine debt. Missing/stale/corrupt copies remain conservatively charged.
    var check = DatacenterAsyncBacklog.restore(limits, journal, cut.allocations(), cut.records(),
        ns.getBlockManager()::getDatacenterAsyncReplicaLocation);
    lastWriteBacklogSample = Map.of(
        "sampleTimeMs", Time.now(),
        "graphTxId", cut.mutationTxId(),
        "pendingBytes", check.getPendingBytes(),
        "pendingBlocks", check.getPendingBlocks(),
        "pendingBytesByDatacenter", check.getPendingBytesByDatacenter());
    try {
      check.reserve(value, 1);
    } catch (DatacenterAsyncBacklog.CapacityExceededException atCapacity) {
      writeBacklogCapacityRejections++;
      throw new IOException(atCapacity.getMessage(), atCapacity);
    }
  }

  private String key(long fileId, ExtendedBlock block) throws IOException {
    if (!ns.getBlockPoolId().equals(block.getBlockPoolId())) {
      throw new IOException("Async metadata belongs to another block pool");
    }
    return fileId + ":" + block.getBlockId() + ":" + block.getGenerationStamp();
  }

  void replay(DatacenterAsyncEditLogOp event, int layout) throws IOException {
    DatacenterAsyncEditLogOp.requireLayout(layout);
    if (!sealed()) {
      throw new IOException("Unsealed async edit metadata");
    }
    apply(event, false);
    lastMutationTx = Math.max(lastMutationTx, event.getTransactionId());
  }

  private boolean applyAuxiliaryEvent(DatacenterAsyncEditLogOp event, boolean image)
      throws IOException {
    if (event.blockReleaseReceipt() != null) {
      completeBlockRelease(event.blockReleaseReceipt());
      return true;
    }
    if (event.writerReady() != null) {
      applyWriterReady(event.writerReady());
      return true;
    }
    if (event.writerActivation() != null) {
      applyWriterActivation(event.writerActivation(), image);
      return true;
    }
    if (event.writerOutcome() != null) {
      applyWriterOutcome(event.writerOutcome(), image);
      return true;
    }
    if (event.writerTarget() != null) {
      applyWriterTarget(event.writerTarget(),
          event.kind() == DatacenterAsyncEditLogOp.Kind.REAUTHORIZE_WRITER_TARGET, image);
      return true;
    }
    if (event.writerSuccessor() != null) {
      applyWriterSuccessor(event.writerSuccessor());
      return true;
    }
    if (event.writerBarrier() != null) {
      applyWriterBarrier(event.writerBarrier(), image);
      return true;
    }
    if (event.writerRecovery() != null) {
      applyWriterRecovery(event.writerRecovery());
      return true;
    }
    if (event.retirementReclaimed() != null) {
      applyRetirementReclaimed(event.retirementReclaimed(), image);
      return true;
    }
    if (event.retirementAbort() != null) {
      applyRetirementAbort(event.retirementAbort(), image);
      return true;
    }
    if (event.retirementAbortIntent() != null) {
      applyAbortIntent(event.retirementAbortIntent(),
          event.kind() == DatacenterAsyncEditLogOp.Kind.REBASE_RETIREMENT_ABORT, image);
      return true;
    }
    if (event.retirementFinish() != null) {
      applyRetirementFinish(event.retirementFinish(), image);
      return true;
    }
    if (event.retirementRecovery() != null) {
      applyRetirementRecovery(event.retirementRecovery(),
          event.kind() == DatacenterAsyncEditLogOp.Kind.REAUTHORIZE_RETIREMENT_RECOVERY, image);
      return true;
    }
    if (event.retirementAuthorization() != null) {
      applyRetirementAuthorization(event.retirementAuthorization(),
          event.kind() == DatacenterAsyncEditLogOp.Kind.REAUTHORIZE_RETIREMENT, image);
      return true;
    }
    if (event.retirement() != null) {
      if (event.kind() == DatacenterAsyncEditLogOp.Kind.DISCARD_UNAUTHORIZED_RETIREMENT) {
        if (image) {
          throw new IOException("Retirement discard is journal-only");
        }
        applyUnauthorizedRetirementDiscard(event.retirement());
      } else {
        applyRetirement(event.retirement());
      }
      return true;
    }
    return false;
  }

  private void requireReadyWriterPrefix(DatacenterAsyncPrefixRecord prefix) throws IOException {
    var reservation = prefix.getReservation();
    String slot = key(reservation.getFileId(), reservation.getAllocatedBlock());
    String origin = writerActivationTargets.get(slot);
    if (origin == null) {
      requireNoWriterRecovery(reservation.getFileId(), reservation.getAllocatedBlock());
      return;
    }
    var outcome = writerOutcomes.get(origin);
    var ready = writerReady.get(origin);
    if (prefix.isAdoptionPrefix() || outcome == null || ready == null
        || !Arrays.equals(ready.outcome().toBytes(), outcome.toBytes())
        || prefix.toProto().getAuthorityEpoch() != outcome.getEpoch()
        || !Arrays.equals(outcome.getTarget().getTarget().toBytes(), reservation.toBytes())) {
      throw new IOException("Recovered prefix does not match the recorded READY");
    }
  }

  private boolean isRecoveredSealUpdate(DatacenterAsyncEditLogOp event,
      DatacenterAsyncEditLogOp old) throws IOException {
    return old != null && old.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR
        && event.kind() == DatacenterAsyncEditLogOp.Kind.RECORD && !event.record().isCancelled()
        && old.record().sameSeal(event.record())
        && event.record().getAuthorityEpoch() >= old.record().getAuthorityEpoch();
  }

  private void requireMutationOrExactImage(DatacenterAsyncEditLogOp event, boolean image,
      long fileId, ExtendedBlock version, DatacenterAsyncEditLogOp old) throws IOException {
    if (event.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR) {
      requireSuccessorSealEvent(event.record(), key(fileId, version), old);
      return;
    }
    if (isRecoveredSealUpdate(event, old)) {
      requireSuccessorSealLineage(writerOutcomes.get(writerActivationTargets.get(
          key(fileId, version))), event.record());
      return;
    }
    if (!image || old == null || !old.same(event)) {
      if (event.prefix() != null) {
        if (writerRecoveries.containsKey(key(fileId, version))) {
          throw new IOException("Writer recovery owns this checkpoint generation");
        }
        requireReadyWriterPrefix(event.prefix());
      } else {
        requireNoWriterRecovery(fileId, version);
      }
    } // Startup validation may recheck the exact frozen historical prefix.
    if (event.prefix() != null && event.prefix().isAdoptionPrefix()
        && (!image || old == null || !old.same(event))) {
      throw new IOException("Adoption prefix requires its namespace migration event");
    }
  }

  private void applyCancelledSeal(String key, ExtendedBlock version,
      DatacenterAsyncBlockRecord record, DatacenterAsyncEditLogOp old) throws IOException {
    BlockInfo block = ns.getBlockManager().getStoredBlock(version.getLocalBlock());
    if (block != null && block.getBlockCollectionId() == record.getIdentity().getFileId()) {
      throw new IOException(
          "Cannot cancel an async obligation with a remaining native reference");
    }
    if (old == null || old.record() == null || !old.record().sameSeal(record)
        || record.getAuthorityEpoch() < old.record().getAuthorityEpoch()) {
      throw new IOException("Async cancellation changes its committed block");
    }
    graph.remove(key);
    forgetSealedDeliveryWork(key);
  }

  private void apply(DatacenterAsyncEditLogOp event, boolean image) throws IOException {
    if (applyAuxiliaryEvent(event, image)) {
      return;
    }
    if (event.prefixDelivery() != null) {
      applyPrefixDelivery(event.prefixDelivery(), image);
      return;
    }
    if (event.delivery() != null) {
      applyDelivery(event.delivery(),
          event.kind() == DatacenterAsyncEditLogOp.Kind.REBASE_DELIVERY);
      return;
    }
    Reservation allocation = event.reservation();
    DatacenterAsyncBlockRecord record = event.record();
    long fileId = record == null ? allocation.getFileId() : record.getIdentity().getFileId();
    ExtendedBlock version = record == null ? allocation.getAllocatedBlock()
        : record.getIdentity().getBlock();
    String key = key(fileId, version);
    DatacenterAsyncEditLogOp old = graph.get(key);
    requireMutationOrExactImage(event, image, fileId, version, old);
    requireRetirementCompatible(fileId, version, record);
    if (event.kind() == DatacenterAsyncEditLogOp.Kind.DISCARD) {
      if (old == null) {
        return;
      }
      if (old.kind() != DatacenterAsyncEditLogOp.Kind.RESERVE
          || !old.same(DatacenterAsyncEditLogOp.reservation(allocation, false))) {
        throw new IOException("Async discard changes an allocation or discards confirmed data");
      }
      graph.remove(key);
      return;
    }
    if (record != null && record.isCancelled()) {
      applyCancelledSeal(key, version, record, old);
      return;
    }
    INode inode = ns.getFSDirectory().getInode(fileId);
    if (inode == null || !inode.isFile()) {
      throw new IOException("Async state has no native file owner");
    }
    INodeFile file = inode.asFile();
    DatacenterAsyncContract policy = asyncProfile(XAttrStorage.readINodeXAttrs(file));
    DatacenterAsyncContract proposed = record == null ? allocation.getContract()
        : record.getContract();
    int replication = record == null ? allocation.getReplication() : record.getReplication();
    if (policy == null || !policy.equals(proposed) || file.isStriped()
        || replication != file.getFileReplication()) {
      throw new IOException("Async state changes the native file contract");
    }
    BlockInfo block = ns.getBlockManager().getStoredBlock(version.getLocalBlock());
    if (block == null || block.getBlockCollectionId() != fileId
        || block.getGenerationStamp() != version.getGenerationStamp()) {
      throw new IOException("Async state changes native block owner/generation");
    }
    if (record == null) {
      if (allocation.getMaximumLength() > file.getPreferredBlockSize()
          || block.getNumBytes() > allocation.getMaximumLength()) {
        throw new IOException("Async allocation exceeds native block capacity");
      }
      if (event.prefix() != null) {
        if (block.isComplete()) {
          throw new IOException("Async growing prefix cannot reopen a completed block");
        }
        if (old == null && !image) {
          throw new IOException("Async prefix lacks committed allocation");
        }
        if (old != null) {
          if (old.prefix() != null) {
            old.prefix().requireSuccessor(event.prefix());
          } else if (old.kind() != DatacenterAsyncEditLogOp.Kind.RESERVE
              || !java.util.Arrays.equals(old.reservation().toBytes(), allocation.toBytes())) {
            throw new IOException("Async prefix changes committed allocation or seal");
          }
        }
        long visible = event.prefix().toProto().getVisibleLength();
        if (block.getNumBytes() > visible) {
          throw new IOException("Async prefix truncates native visible length");
        }
        block.setNumBytes(visible);
      } else if (old != null && !old.same(event)) {
        throw new IOException("Async allocation conflicts with committed state");
      }
    } else {
      if (old != null && old.prefix() != null) {
        var prefix = old.prefix().toProto();
        if (version.getNumBytes() < prefix.getVisibleLength()
            || record.getDurablePrefix() < prefix.getDurableLength()
            || (record.getDurablePrefix() == prefix.getDurableLength()
                && !Arrays.equals(record.getDurableDigest(),
                    prefix.getDurableDigest().toByteArray()))
            || (record.getDurablePrefix() != prefix.getDurableLength()
                && !record.isLocalBarrierSynced())
            || (version.getNumBytes() == prefix.getVisibleLength()
                && !Arrays.equals(record.getIdentity().getChecksumDigest(),
                    prefix.getVisibleDigest().toByteArray()))) {
          throw new IOException("Async seal changes committed visible/durable prefix");
        }
      }
      if (version.getNumBytes() > file.getPreferredBlockSize()
          || (block.isComplete() && block.getNumBytes() != version.getNumBytes())
          || (!block.isComplete() && block.getNumBytes() > version.getNumBytes())) {
        throw new IOException("Async seal changes or truncates a confirmed native block");
      }
      if (old != null && old.reservation() != null) {
        old.reservation().requireCoveredSeal(record);
        if (old.reservation().getPipelineIntent() != null && (record.getReservation() == null
            || !Arrays.equals(old.reservation().toBytes(), record.getReservation().toBytes()))) {
          throw new IOException("Native seal loses or changes its reserved pipeline intent");
        }
      } else if (old != null) {
        if ((!old.record().sameSeal(record) && !old.record().isDurabilitySuccessor(record))
            || record.getAuthorityEpoch() < old.record().getAuthorityEpoch()) {
          throw new IOException("Async record regresses committed seal/authority");
        }
      } else if (!image) {
        throw new IOException("Async seal has no committed reservation");
      }
      if (!block.isComplete()) {
        if (image) {
          // Native inode loading reconstructs the last block of an open file as
          // UC. The persisted seal restores its completed state BEFORE startup
          // quota/safe-mode recomputation, without subtracting quota a second time.
          if (block.getNumBytes() != version.getNumBytes()) {
            throw new IOException("Async image seal changes native block length");
          }
          ns.getBlockManager().restoreDatacenterAsyncImageSeal(block);
        } else {
          if (old != null && old.record() != null) {
            throw new IOException("An immutable async sealed block was reopened");
          }
          block.setNumBytes(version.getNumBytes());
          ns.getBlockManager().forceCompleteBlock(block);
        }
      }
    }
    graph.put(key, isRecoveredSealUpdate(event, old)
        ? DatacenterAsyncEditLogOp.successorSeal(record) : event.copy());
    completeDeliverySlots(key, old, record, image);
    if (record != null) {
      trackSealedDeliveryWork(key);
    }
  }
  private void completeDeliverySlots(String key, DatacenterAsyncEditLogOp old,
      DatacenterAsyncBlockRecord record, boolean image) throws IOException {
    if (record == null) {
      return;
    }
    var sites = new ArrayList<>(record.getContract().getRemoteDatacenters());
    sites.add(record.getContract().getPrimaryDatacenter());
    for (String site : sites) {
      String slot = key + ":" + site;
      if (old != null && old.prefix() != null && prefixDeliveries.containsKey(slot)) {
        openPrefixCredits--;
      }
      var pending = deliveries.get(slot);
      if (!image && pending != null && matchesDeliveredSeal(record, pending)) {
        deliveries.remove(slot); // The existing synced record edit is the terminal fact.
      }
    }
  }

  private boolean matchesDeliveredSeal(DatacenterAsyncBlockRecord record,
      DatacenterAsyncDeliveryAttempt attempt) throws IOException {
    if (record == null || !attempt.isSealedSource()) {
      return false;
    }
    var member = attempt.getTargetIntent().getMembers().get(0);
    var proto = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
    for (var copy : proto.getDeliveredList()) {
      if (copy.getDatanodeUuid().equals(member.getDatanodeUuid())
          && copy.getStorageId().equals(member.getStorageId())
          && copy.getDatacenter().equals(member.getDatacenter())
          && copy.getRack().equals(member.getRack())
          && copy.getGrantEpoch() == attempt.getAuthorityEpoch()) {
        return true;
      }
    }
    return false;
  }

  private boolean currentCompletedDelivery(DatacenterAsyncDeliveryAttempt attempt)
      throws IOException {
    if (!attempt.isSealedSource()) {
      return false;
    }
    var source = graph.get(key(attempt.getReservation().getFileId(), attempt.getBlock()));
    if (source == null || !matchesDeliveredSeal(source.record(), attempt)) {
      return false;
    }
    var member = attempt.getTargetIntent().getMembers().get(0);
    return installedDatanodeObservation(member.getDatanodeUuid(), attempt.getAuthorityEpoch())
        .equals(acceptedDeliveryObservations.get(deliveryObservationKey(attempt)));
  }

  private String deliveryKey(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt) throws IOException {
    return key(attempt.getReservation().getFileId(), attempt.getBlock()) + ":"
        + attempt.getTargetIntent().getMembers().get(0).getDatacenter();
  }

  private String deliveryObservationKey(DatacenterAsyncDeliveryAttempt attempt) throws IOException {
    var member = attempt.getTargetIntent().getMembers().get(0);
    return deliveryKey(attempt) + ":" + member.getDatanodeUuid() + ":" + member.getStorageId();
  }

  private void requireDeliverySource(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt) throws IOException {
    var source = graph.get(key(attempt.getReservation().getFileId(), attempt.getBlock()));
    if (source == null || (source.prefix() != null && source.prefix().isAdoptionPrefix())) {
      throw new IOException("Delivery has no published native writer source");
    }
    attempt.requireCoveredBy(source.prefix(), source.record());
    var block = ns.getBlockManager().getStoredBlock(attempt.getBlock().getLocalBlock());
    var owner = ns.getFSDirectory().getInode(attempt.getReservation().getFileId());
    if (owner == null || !owner.isFile() || block == null
        || block.getBlockCollectionId() != owner.getId()
        || block.getGenerationStamp() != attempt.getBlock().getGenerationStamp()) {
      throw new IOException("Delivery lost native file/block ownership");
    }
  }

  private void applyDelivery(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, boolean rebase) throws IOException {
    requireNoRetirement(attempt.getReservation().getFileId(), attempt.getBlock());
    requireDeliverySource(attempt);
    String slot = deliveryKey(attempt);
    var old = deliveries.get(slot);
    if (rebase) {
      attempt.requireReplacementOf(old);
    } else if (old != null && !Arrays.equals(old.toBytes(), attempt.toBytes())) {
      throw new IOException("Delivery slot needs explicit completion/recovery before replacement");
    }
    if (old == null && deliveries.size() >= MAX_PREPARED_DELIVERIES) {
      throw new IOException("Native prepared delivery limit reached");
    }
    deliveries.put(slot, attempt);
    if (attempt.isSealedSource()) {
      trackSealedDeliveryWork(key(attempt.getReservation().getFileId(), attempt.getBlock()));
    }
  }

  private void applyPrefixDelivery(DatacenterAsyncPrefixDelivery credit, boolean image)
      throws IOException {
    var attempt = credit.getAttempt();
    requireDeliverySource(attempt);
    String slot = deliveryKey(attempt);
    var current = deliveries.get(slot);
    if (!image && (current == null || !Arrays.equals(current.toBytes(), attempt.toBytes())
        || graph.get(key(attempt.getReservation().getFileId(), attempt.getBlock()))
            .prefix() == null)) {
      throw new IOException("Prefix credit does not match its current growing attempt");
    }
    var old = prefixDeliveries.get(slot);
    if (old != null && !Arrays.equals(old.toBytes(), credit.toBytes())) {
      credit.requireSuccessor(old);
    }
    boolean growing = graph.get(key(attempt.getReservation().getFileId(), attempt.getBlock()))
        .prefix() != null;
    if (old == null && growing) {
      if (openPrefixCredits >= MAX_PREPARED_DELIVERIES) {
        throw new IOException("Native prefix credit limit reached");
      }
      openPrefixCredits++;
    }
    prefixDeliveries.put(slot, credit);
  }

  DatacenterAsyncPrefixDelivery commitDeliveredPrefix(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt attempt,
      byte[] receipt) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long confirmedEpoch = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    DatacenterAsyncPrefixDelivery result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      requireCurrentDelivery(attempt, org.apache.hadoop.util.Time.now() + 30000, confirmedEpoch);
      if (attempt.isSealedSource()
          || graph.get(key(attempt.getReservation().getFileId(), attempt.getBlock()))
              .prefix() == null) {
        throw new IOException("Prefix receipt cannot credit a closed source");
      }
      var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          receipt, DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT);
      var intent = attempt.getTargetIntent();
      var member = intent.getMembers().get(0);
      proof.requirePipelineIntent(intent);
      proof.requireScope(intent.getFileId(), attempt.getBlock(), attempt.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      proof.requireObservationNonce(installedDatanodeObservation(member.getDatanodeUuid(),
          attempt.getAuthorityEpoch()));
      result = new DatacenterAsyncPrefixDelivery(
          attempt, proof.getEncodedProof());
      var previous = prefixDeliveries.get(deliveryKey(attempt));
      if (previous != null && Arrays.equals(previous.getAttempt().toBytes(), attempt.toBytes())
          && previous.getObservation().equals(result.getObservation())) {
        result = previous; // Fresh MAC was checked; receipt timestamps are not new physical facts.
      } else {
        appendUnderWriteLock(DatacenterAsyncEditLogOp.prefixDelivery(result), null, null);
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitDatacenterAsyncPrefixDelivery");
    }
    ns.getEditLog().logSync();
    return result;
  }

  long deliveredPrefixLength(long file, ExtendedBlock block, String site) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      var source = graph.get(key(file, block));
      var credit = prefixDeliveries.get(key(file, block) + ":" + site);
      if (source == null || source.prefix() == null || credit == null) {
        return 0;
      }
      var attempt = credit.getAttempt();
      if (attempt.getAuthorityEpoch() != ns.getEditLog().getActiveQJMWriterEpoch()) {
        return 0;
      }
      requireDeliverySource(attempt);
      try {
        var member = attempt.getTargetIntent().getMembers().get(0);
        return installedDatanodeObservation(member.getDatanodeUuid(), attempt.getAuthorityEpoch())
            .equals(credit.getObservation()) ? attempt.getBlock().getNumBytes() : 0;
      } catch (IOException unavailable) {
        return 0; // Persisted historical bytes are not a current installation observation.
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "deliveredDatacenterAsyncPrefix");
    }
  }

  /** Internal worker preparation only; no copy grant or DN authority is issued here. */
  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt prepareDelivery(
      long fileId, ExtendedBlock block, String targetUuid, String storageId) throws IOException {
    return prepareDelivery(fileId, block, targetUuid, storageId, false, false);
  }

  /** Explicit prefix refresh; the old slot is fenced by a committed native REBASE edit. */
  DatacenterAsyncDeliveryAttempt prepareGrowingDelivery(
      long fileId, ExtendedBlock block, String targetUuid, String storageId) throws IOException {
    return prepareDelivery(fileId, block, targetUuid, storageId, true, false);
  }

  private DatacenterAsyncDeliveryAttempt prepareDelivery(
      long fileId, ExtendedBlock block, String targetUuid, String storageId, boolean refreshPrefix,
      boolean placementRepair) throws IOException {
    org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt prepared;
    ns.checkOperation(OperationCategory.WRITE);
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (ns.isInSafeMode() || !sealed() || block == null
          || !ns.getBlockPoolId().equals(block.getBlockPoolId())) {
        throw new IOException("Delivery preparation requires writable sealed native namespace");
      }
      requireNoRetirement(fileId, block);
      if (isRetiredReplica(block, targetUuid)) {
        throw new IOException("Retired DataNode incarnation cannot receive this block");
      }
      var source = graph.get(key(fileId, block));
      if (source == null || (source.prefix() == null && source.record() == null)) {
        throw new IOException("Delivery requires a confirmed nonempty native cut");
      }
      var allocation = source.prefix() != null ? source.prefix().getReservation()
          : source.record().getReservation();
      if (allocation == null || allocation.getPipelineIntent() == null) {
        throw new IOException("Delivery requires its original native source intent");
      }
      long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(targetUuid);
      var placement = ns.getBlockManager().getBlockPlacementPolicy();
      if (!(placement instanceof org.apache.hadoop.hdfs.server.blockmanagement
          .BlockPlacementPolicyDatacenter) || dn == null) {
        throw new IOException("Delivery requires live native datacenter placement");
      }
      var member = ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
          placement).asyncCopyTarget(allocation.getContract(), dn.getStorageInfo(storageId),
              installedFreshWriterBoot(targetUuid, epoch));
      if (placementRepair && (source.record() == null
          || !usefulPlacementRepair(source.record(), member))) {
        throw new IOException("Placement repair is no longer needed for this target");
      }
      String slot = key(fileId, block) + ":" + member.getDatacenter();
      if (!mayAdmitDelivery(slot, source.prefix() != null)) {
        throw new IOException("Async delivery admission capacity exhausted");
      }
      prepared = deliveries.get(slot);
      var previous = prepared;
      boolean replace = false;
      if (prepared != null) {
        requireDeliverySource(prepared);
        var original = prepared.getTargetIntent().getMembers().get(0);
        replace = prepared.getAuthorityEpoch() != epoch
            || !original.getDatanodeUuid().equals(targetUuid)
            || !original.getStorageId().equals(storageId)
            || !original.getBootId().equals(member.getBootId())
            || (!prepared.isSealedSource() && source.record() != null)
            || (refreshPrefix && !prepared.isSealedSource() && source.prefix() != null
                && source.prefix().toProto().getVisibleLength()
                    > prepared.getBlock().getNumBytes());
        if (replace && source.record() == null && !refreshPrefix) {
          throw new IOException(
              "Growing attempt authority requires separate prefix reconciliation");
        }
      }
      if (prepared == null || replace) {
        var version = source.record() == null ? allocation.getAllocatedBlock()
            : source.record().getIdentity().getBlock();
        if (source.prefix() != null) {
          version.setNumBytes(source.prefix().toProto().getVisibleLength());
        }
        if (version.getNumBytes() != block.getNumBytes()) {
          throw new IOException("Delivery request changes the current confirmed length");
        }
        var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .create(fileId, version, epoch, java.util.UUID.randomUUID().toString(),
                java.util.UUID.randomUUID().toString(),
                allocation.getPipelineIntent().getContractDigest(), allocation.getReplication(),
                java.util.Collections.singletonList(member),
                allocation.getPipelineIntent().getChecksum());
        prepared = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt
            .create(source.prefix(), source.record(), intent);
        if (replace) {
          prepared.requireReplacementOf(previous);
          appendUnderWriteLock(DatacenterAsyncEditLogOp.rebaseDelivery(prepared), null, null);
        } else {
          appendUnderWriteLock(DatacenterAsyncEditLogOp.delivery(prepared), null, null);
        }
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncDelivery");
    }
    ns.getEditLog().logSync();
    return prepared;
  }

  List<org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt>
      preparedDeliveries() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(deliveries.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "preparedDatacenterAsyncDeliveries");
    }
  }

  /** Internal copy-role admission. Historical proposal alone is never receiver authority. */
  byte[] issueDeliveryStageGrant(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, long deadline) throws IOException {
    return issueDeliveryGrant(attempt, deadline, false);
  }

  byte[] issueDeliveryPublicationGrant(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, long deadline) throws IOException {
    return issueDeliveryGrant(attempt, deadline, true);
  }

  /** No finalized grant/receipt is reused for a growing source. */
  byte[] issueDeliveryPrefixPublicationGrant(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, long deadline) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long confirmedEpoch = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrentDelivery(attempt, deadline, confirmedEpoch);
      if (attempt.isSealedSource()) {
        throw new IOException("Read-only prefix grant requires an unsealed source cut");
      }
      return ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.deliveryPrefixGrant(attempt.getTargetIntent(), attempt.getDigest()),
          deadline);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncDeliveryPrefixGrant");
    }
  }

  private byte[] issueDeliveryGrant(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, long deadline, boolean publication)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long confirmedEpoch = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrentDelivery(attempt, deadline, confirmedEpoch);
      if (publication && !attempt.isSealedSource()) {
        throw new IOException(
            "Native finalized publication requires a sealed source, not a prefix");
      }
      var claims = publication ? DatacenterAsyncProof.deliveryFinalizedGrant(
          attempt.getTargetIntent(), attempt.getDigest()) : DatacenterAsyncProof.deliveryStageGrant(
              attempt.getTargetIntent(), attempt.getDigest());
      return ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(claims,
          deadline);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncDeliveryGrant");
    }
  }

  private void requireCurrentDelivery(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, long deadline, long confirmedEpoch)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    if (attempt == null || deadline <= org.apache.hadoop.util.Time.now()
        || ns.isInSafeMode() || !sealed()) {
      throw new IOException("Delivery grant requires writable namespace and live deadline");
    }
    requireNoRetirement(attempt.getReservation().getFileId(), attempt.getBlock());
    var saved = deliveries.get(deliveryKey(attempt));
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    if (attempt.getAuthorityEpoch() != epoch
        || (saved == null ? !currentCompletedDelivery(attempt)
            : !Arrays.equals(saved.toBytes(), attempt.toBytes()))) {
      throw new IOException("No current committed delivery attempt for copy grant");
    }
    requireDeliverySource(attempt);
    var member = attempt.getTargetIntent().getMembers().get(0);
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
    var policy = ns.getBlockManager().getBlockPlacementPolicy();
    if (dn == null || !(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Delivery lost native target placement");
    }
    var live = ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        policy).asyncCopyTarget(attempt.getReservation().getContract(),
            dn.getStorageInfo(member.getStorageId()),
            installedFreshWriterBoot(member.getDatanodeUuid(), epoch));
    if (!live.getBootId().equals(member.getBootId()) || !live.getRack().equals(member.getRack())
        || !live.getDatacenter().equals(member.getDatacenter())) {
      throw new IOException("Delivery target changed after preparation");
    }
    if (confirmedEpoch != epoch) {
      throw new IOException("Delivery writer lost current quorum authority");
    }
  }

  private final java.util.NavigableMap<String, String> acceptedDeliveryObservations =
      new TreeMap<>();

  /** A synced native sealed-copy receipt, never a transfer SUCCESS or block-report count. */
  DatacenterAsyncBlockRecord commitDeliveredSeal(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, byte[] receipt) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long confirmedEpoch = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    DatacenterAsyncBlockRecord result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      requireCurrentDelivery(attempt, org.apache.hadoop.util.Time.now() + 30000, confirmedEpoch);
      if (!attempt.isSealedSource()) {
        throw new IOException("Cannot credit a prefix as a full sealed remote replica");
      }
      var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          receipt, DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_RECEIPT);
      var intent = attempt.getTargetIntent();
      var member = intent.getMembers().get(0);
      proof.requirePipelineIntent(intent);
      proof.requireScope(intent.getFileId(), attempt.getBlock(), attempt.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      String observation = installedDatanodeObservation(member.getDatanodeUuid(),
          attempt.getAuthorityEpoch());
      proof.requireObservationNonce(observation);
      if (proof.getClaims().getBlock().getNumBytes() != attempt.getBlock().getNumBytes()
          || !java.security.MessageDigest.isEqual(attempt.getDigest(),
              proof.getClaims().getContentDigest())) {
        throw new IOException("Delivered native seal changes its prepared cut/hash");
      }
      var old = graph.get(key(intent.getFileId(), attempt.getBlock())).record();
      result = old.advanceAuthority(attempt.getAuthorityEpoch()).delivered(
          new DatacenterAsyncBlockRecord.Evidence(old.getIdentity(), member.getDatanodeUuid(),
              member.getStorageId(), member.getRack(), member.getDatacenter(),
              attempt.getAuthorityEpoch(), true));
      if (!Arrays.equals(old.toBytes(), result.toBytes())
          || deliveries.containsKey(deliveryKey(attempt))) {
        // A repeated record also durably completes a fresh reinspection attempt.
        appendUnderWriteLock(DatacenterAsyncEditLogOp.record(result), null, null);
      }
      // The captured observation was checked BEFORE staging the unsynced edit above.
      acceptedDeliveryObservations.put(deliveryObservationKey(attempt), observation);
      ns.getBlockManager().resetDatacenterAsyncReplicaAbsence(old.getIdentity(),
          member.getDatanodeUuid(), member.getStorageId());
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitDatacenterAsyncDeliveredSeal");
    }
    ns.getEditLog().logSync();
    return result;
  }

  /** Dispatch outside the namespace lock; a late receipt must pass current authority again. */
  DatacenterAsyncBlockRecord dispatchSealedDelivery(org.apache.hadoop.hdfs.server.blockmanagement
      .DatacenterAsyncDeliveryAttempt attempt, org.apache.hadoop.conf.Configuration conf)
      throws IOException {
    if (!attempt.isSealedSource()) {
      throw new IOException("Sealed dispatch requires a closed source");
    }
    return commitDeliveredSeal(attempt, dispatchCopyReceipt(attempt, conf));
  }

  DatacenterAsyncPrefixDelivery dispatchPrefixDelivery(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt attempt,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    if (attempt.isSealedSource()) {
      throw new IOException("Prefix dispatch requires a growing source");
    }
    return commitDeliveredPrefix(attempt, dispatchCopyReceipt(attempt, conf));
  }

  private static final class SourceDispatchFailure extends IOException {
    private static final long serialVersionUID = 1L;
    private final String uuid;
    private SourceDispatchFailure(String uuid, Throwable cause) {
      super("Native source dispatch failed", cause);
      this.uuid = uuid;
    }
  }

  private int remainingDeliveryTime(long deadline, long expires) throws IOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Native delivery interrupted");
    }
    long remaining = Math.min(deadline - org.apache.hadoop.util.Time.now(),
        expires - org.apache.hadoop.util.Time.monotonicNow());
    if (remaining <= 0) {
      throw new java.net.SocketTimeoutException("Native delivery budget exhausted");
    }
    return (int) Math.min(30000, remaining);
  }

  private byte[] dispatchCopyReceipt(DatacenterAsyncDeliveryAttempt attempt,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    int timeout = conf.getInt(DatacenterAsyncDeliveryMonitor.RPC_TIMEOUT_KEY, 30000);
    if (timeout <= 0 || timeout > 30000) {
      throw new IOException("Native delivery RPC timeout must be in1..30000ms");
    }
    long confirmedEpoch = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    long deadline = org.apache.hadoop.util.Time.now() + timeout;
    long expires = org.apache.hadoop.util.Time.monotonicNow() + timeout;
    var excluded = new java.util.HashSet<String>();
    SourceDispatchFailure last = null;
    while (excluded.size() < DatacenterAsyncProof.MAX_TARGETS) {
      remainingDeliveryTime(deadline, expires);
      try {
        return dispatchCopyReceiptOnce(attempt, conf, deadline, confirmedEpoch, excluded, expires);
      } catch (SourceDispatchFailure failure) {
        if (Thread.currentThread().isInterrupted() || !excluded.add(failure.uuid)) {
          throw failure;
        }
        last = failure;
      } catch (IOException failure) {
        if (last != null) {
          failure.addSuppressed(last);
        }
        throw failure;
      }
    }
    throw new IOException("Native source attempt limit exhausted", last);
  }

  private byte[] dispatchCopyReceiptOnce(DatacenterAsyncDeliveryAttempt attempt,
      org.apache.hadoop.conf.Configuration conf, long deadline, long confirmedEpoch,
      java.util.Set<String> excluded, long expires) throws IOException {
    org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand command;
    org.apache.hadoop.hdfs.protocol.DatanodeInfo source;
    org.apache.hadoop.hdfs.protocol.DatanodeInfo destination;
    byte[] inspection;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCurrentDelivery(attempt, deadline, confirmedEpoch);
      var original = attempt.getReservation().getPipelineIntent();
      var manager = ns.getBlockManager().getDatanodeManager();
      source = null;
      var imported = attempt.isSealedSource() ? FsImageProto.DatacenterAsyncBlockRecordProto
          .parseFrom(graph.get(key(original.getFileId(), attempt.getBlock())).record().toBytes())
          : null;
      String targetUuid = attempt.getTargetIntent().getMembers().get(0).getDatanodeUuid();
      for (var member : original.getMembers()) {
        boolean repaired = imported != null && imported.getDeliveredList().stream().anyMatch(r ->
            r.getDatanodeUuid().equals(member.getDatanodeUuid())
                && r.getStorageId().equals(member.getStorageId()));
        var candidate = manager.getDatanode(member.getDatanodeUuid());
        if (!repaired && !targetUuid.equals(member.getDatanodeUuid())
            && !excluded.contains(member.getDatanodeUuid())
            && candidate != null && candidate.isAlive()
            && candidate.getStorageInfo(member.getStorageId()) != null) {
          try {
            installedFreshWriterBoot(member.getDatanodeUuid(), attempt.getAuthorityEpoch());
          } catch (IOException unavailable) {
            continue;
          }
          source = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
              .setFrom(candidate).build();
          break;
        }
      }
      boolean importedSender = false;
      var target = manager.getDatanode(attempt.getTargetIntent().getMembers().get(0)
          .getDatanodeUuid());
      if (source == null && attempt.isSealedSource()) {
        var record = graph.get(key(original.getFileId(), attempt.getBlock())).record();
        var member = importedSourceMember(record, target.getDatanodeUuid(), excluded);
        if (member != null) {
          original = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
              .create(original.getFileId(), attempt.getBlock(), attempt.getAuthorityEpoch(),
                  java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString(),
                  original.getContractDigest(), original.getReplication(),
                  Collections.singletonList(member), original.getChecksum());
          source = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
              .setFrom(manager.getDatanode(member.getDatanodeUuid())).build();
          importedSender = true;
        }
      }
      destination = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(target).build();
      var keys = ns.getBlockManager().getBlockTokenSecretManager();
      byte[] copy = keys.generateDatacenterAsyncProof(attempt.isSealedSource()
          ? DatacenterAsyncProof.deliveryFinalizedGrant(
              attempt.getTargetIntent(), attempt.getDigest())
              : DatacenterAsyncProof.deliveryPrefixGrant(
                  attempt.getTargetIntent(), attempt.getDigest()),
                  deadline);
      var token = keys.generateDatacenterAsyncTransportToken("native-delivery",
          attempt.getTargetIntent(), deadline);
      var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest
          .create(attempt.getTargetIntent(), token, copy);
      var encoded = new java.io.ByteArrayOutputStream();
      request.writeDelimitedTo(encoded);
      inspection = encoded.toByteArray();
      command = null;
      if (source != null) {
        var readClaims = importedSender ? DatacenterAsyncProof.importedSealedSourceGrant(
            original, attempt.getDigest()) : DatacenterAsyncProof.sourceInspectionGrant(
                original, attempt.getAuthorityEpoch(), false);
        byte[] read = keys.generateDatacenterAsyncProof(readClaims, deadline);
        command = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand
            .create(original, read, target, request, deadline);
        String sourceUuid = source.getDatanodeUuid();
        var selectedSource = original.getMembers().stream().filter(m -> m.getDatanodeUuid()
            .equals(sourceUuid)).findFirst().get();
        var sender = new DatacenterAsyncProof.Target(selectedSource.getDatanodeUuid(),
            selectedSource.getStorageId());
        var claims = attempt.isSealedSource() ? DatacenterAsyncProof.sealedDeliveryDispatchGrant(
            original, attempt.getBlock(), attempt.getAuthorityEpoch(), sender,
            command.dispatchDigest())
                : DatacenterAsyncProof.prefixDeliveryDispatchGrant(original, attempt.getBlock(),
                    attempt.getAuthorityEpoch(), sender, command.dispatchDigest());
        command = command.withDispatchGrant(keys.generateDatacenterAsyncProof(claims, deadline));
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchDatacenterAsyncDelivery");
    }
    return sendDeliveryCopy(command, source, destination, inspection, conf, deadline, expires);
  }

  private byte[] sendDeliveryCopy(DatacenterAsyncDeliveryCommand command, DatanodeInfo source,
      DatanodeInfo destination, byte[] inspection, Configuration conf, long deadline,
      long expires) throws IOException {
    byte[] existing;
    int timeout = remainingDeliveryTime(deadline, expires);
    try (var targetRpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        destination, conf, timeout, false)) {
      try {
        existing = org.apache.hadoop.ipc.RpcCallDeadline.invoke(
            remainingDeliveryTime(deadline, expires),
            () -> targetRpc.inspectDatacenterAsyncDeliveredSeal(inspection));
      } catch (IOException | RuntimeException | Error failure) {
        throw failure;
      } catch (Throwable failure) {
        throw new IOException("Native target inspection failed", failure);
      }
    }
    if (existing != null) {
      return existing;
    }
    if (command == null) {
      throw new IOException("No current native source for absent delivered copy");
    }
    final byte[] dispatch = command.toBytes();
    byte[] receipt;
    try (var client = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        source, conf, remainingDeliveryTime(deadline, expires), false)) {
      try {
        receipt = org.apache.hadoop.ipc.RpcCallDeadline.invoke(
            remainingDeliveryTime(deadline, expires),
            () -> client.deliverDatacenterAsyncSealed(dispatch));
      } catch (IOException | RuntimeException | Error failure) {
        throw failure;
      } catch (Throwable failure) {
        throw new IOException("Native source dispatch failed", failure);
      }
    } catch (IOException failure) {
      throw new SourceDispatchFailure(source.getDatanodeUuid(), failure);
    }
    return receipt;
  }

  /** A fresh reported copy plus sealed historical evidence, never a prefix or packet writer. */
  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      importedSourceMember(DatacenterAsyncBlockRecord record, String excluded) throws IOException {
    return importedSourceMember(record, excluded, Collections.emptySet());
  }

  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      importedSourceMember(DatacenterAsyncBlockRecord record, String excluded,
      java.util.Set<String> failedSources) throws IOException {
    var bm = ns.getBlockManager();
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        bm.getBlockPlacementPolicy();
    var proto = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
    for (var fact : proto.getDeliveredList()) {
      if (fact.getDatanodeUuid().equals(excluded) || failedSources.contains(fact.getDatanodeUuid())
          || bm.getDatacenterAsyncReplicaLocation(record.getIdentity(), fact.getDatanodeUuid(),
              fact.getStorageId()) == null) {
        continue;
      }
      var node = bm.getDatanodeManager().getDatanode(fact.getDatanodeUuid());
      try {
        return policy.asyncCopyTarget(record.getContract(),
            node.getStorageInfo(fact.getStorageId()),
            installedFreshWriterBoot(node.getDatanodeUuid(),
                ns.getEditLog().getActiveQJMWriterEpoch()));
      } catch (IOException unavailable) {
        // A historical receipt cannot replace a fresh native installation.
      }
    }
    return null;
  }

  /** Diagnostic candidate only: no deletion grant, reservation, journal edit or DN command. */
  static final class ExcessCandidate {
    private final long fileId;
    private final ExtendedBlock block;
    private final long epoch;
    private final byte[] record;
    private final org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
        .Member target;
    private final List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
        .Member> survivors;

    ExcessCandidate(DatacenterAsyncBlockRecord source, long epoch,
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member target,
        List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member> rest)
        throws IOException {
      fileId = source.getIdentity().getFileId();
      block = new ExtendedBlock(source.getIdentity().getBlock());
      this.epoch = epoch;
      record = source.toBytes();
      this.target = target;
      survivors = Collections.unmodifiableList(new ArrayList<>(rest));
    }

    org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member getTarget() {
      return target;
    }

    List<org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member>
        getSurvivors() {
      return survivors;
    }
  }

  ExcessCandidate planExcessCandidate(long fileId, ExtendedBlock block, String requestedUuid)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      return planExcessCandidateUnderLock(fileId, block, requestedUuid);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "planDatacenterAsyncExcessCandidate");
    }
  }

  private ExcessCandidate planExcessCandidateUnderLock(long fileId, ExtendedBlock block,
      String requestedUuid) throws IOException {
    return planExcessCandidateUnderLock(fileId, block, requestedUuid, false);
  }

  private ExcessCandidate planExcessCandidateUnderLock(long fileId, ExtendedBlock block,
      String requestedUuid, boolean checkExistingReservation) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    if (!checkExistingReservation && retirements.containsKey(retirementKey(fileId, block))) {
      return null;
    }
    var state = graph.get(key(fileId, block));
    var record = state == null ? null : state.record();
    if (!sealed() || ns.isInSafeMode() || record == null || record.isCancelled()
        || block.getNumBytes() != record.getIdentity().getBlock().getNumBytes()) {
      return null;
    }
    var owner = ns.getFSDirectory().getInode(fileId);
    if (owner == null || !owner.isFile() || ns.isFileDeleted(owner.asFile())) {
      return null;
    }
    for (var delivery : deliveries.values()) {
      if (delivery.getReservation().getPipelineIntent().getFileId() == fileId
          && delivery.getBlock().equals(block)) {
        return null; // No concurrent delivery can share a future deletion decision.
      }
    }
    var bm = ns.getBlockManager();
    var placement = bm.getBlockPlacementPolicy();
    if (!(placement instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      return null;
    }
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        placement;
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
    var facts = new ArrayList<>(value.getLocalList());
    facts.addAll(value.getDeliveredList());
    var members = new TreeMap<String, org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncPipelineIntent.Member>();
    for (var fact : facts) {
      if (bm.getDatacenterAsyncReplicaLocation(record.getIdentity(), fact.getDatanodeUuid(),
          fact.getStorageId()) == null) {
        continue; // Historical or optimistic holder facts never count as a survivor.
      }
      var node = bm.getDatanodeManager().getDatanode(fact.getDatanodeUuid());
      var member = policy.asyncCopyTarget(record.getContract(),
          node.getStorageInfo(fact.getStorageId()), installedFreshWriterBoot(
              fact.getDatanodeUuid(), epoch));
      members.putIfAbsent(member.getDatanodeUuid(), member);
    }
    var eligible = members.keySet().stream().map(u -> bm.getDatanodeManager().getDatanode(u))
        .toArray(org.apache.hadoop.hdfs.protocol.DatanodeInfo[]::new);
    for (var member : members.values()) {
      if ((requestedUuid == null || requestedUuid.equals(member.getDatanodeUuid()))
          && policy.canRemoveAsyncReplica(record.getContract(), eligible,
              record.getReplication(), member.getDatanodeUuid())) {
        var survivors = new ArrayList<>(members.values());
        survivors.remove(member);
        return new ExcessCandidate(record, epoch, member, survivors);
      }
    }
    return null;
  }

  private List<String> excessMemberIdentity(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncPipelineIntent.Member member) {
    return Arrays.asList(member.getDatanodeUuid(), member.getStorageId(), member.getBootId(),
        member.getRack(), member.getDatacenter());
  }

  /** A future durable PREPARE must revalidate under this lock before appending its intent. */
  void revalidateExcessCandidate(ExcessCandidate previous) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      var current = planExcessCandidateUnderLock(previous.fileId, previous.block,
          previous.target.getDatanodeUuid());
      if (current == null || current.epoch != previous.epoch
          || !Arrays.equals(current.record, previous.record)
          || !excessMemberIdentity(current.target).equals(excessMemberIdentity(previous.target))
          || !current.survivors.stream().map(this::excessMemberIdentity).collect(
              java.util.stream.Collectors.toList()).equals(previous.survivors.stream()
                  .map(this::excessMemberIdentity).collect(java.util.stream.Collectors.toList()))) {
        throw new IOException("Async excess candidate changed; no deletion is authorized");
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "revalidateDatacenterAsyncExcessCandidate");
    }
  }

  private DatacenterAsyncRetirementReservation
      retirementFromCandidate(ExcessCandidate candidate, String operation) throws IOException {
    var members = new ArrayList<org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncPipelineIntent.Member>();
    members.add(candidate.target);
    members.addAll(candidate.survivors);
    return new DatacenterAsyncRetirementReservation(DatacenterAsyncBlockRecord.fromBytes(
        candidate.record), candidate.epoch, operation, members);
  }

  /**
   * Persist a barrier only.
   * DN state attestation and deletion authorization are not implemented.
   */
  DatacenterAsyncRetirementReservation
      prepareRetirement(ExcessCandidate candidate) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long confirmed = confirmAuthorityOutsideNamespaceLock(
        java.util.UUID.randomUUID().toString()).getWriterEpoch();
    DatacenterAsyncRetirementReservation result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (candidate == null || ns.isInSafeMode() || !sealed() || confirmed != candidate.epoch
          || confirmed != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Retirement preparation requires current writable authority");
      }
      result = retirements.get(retirementKey(candidate.fileId, candidate.block));
      if (result == null) {
        revalidateExcessCandidate(candidate);
        result = retirementFromCandidate(candidate, java.util.UUID.randomUUID().toString());
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirement(result), null, null);
      } else if (!Arrays.equals(result.toBytes(), retirementFromCandidate(
          candidate, result.getOperationId()).toBytes())) {
        throw new IOException("Unresolved retirement cannot be replaced by another candidate");
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncRetirement");
    }
    ns.getEditLog().logSync();
    return result;
  }

  private boolean obsoleteUnauthorizedRetirement(DatacenterAsyncRetirementReservation value)
      throws IOException {
    var id = value.getSource().getIdentity();
    String slot = retirementKey(id.getFileId(), id.getBlock());
    var current = retirements.get(slot);
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || retirementAuthorizations.containsKey(slot)) {
      return false;
    }
    var candidate = planExcessCandidateUnderLock(id.getFileId(), id.getBlock(),
        value.getMembers().get(0).getDatanodeUuid(), true);
    if (candidate == null) {
      return true;
    }
    var fresh = retirementFromCandidate(candidate, value.getOperationId());
    return !fresh.getMembers().stream().map(this::excessMemberIdentity)
        .collect(java.util.stream.Collectors.toList()).equals(
            value.getMembers().stream().map(this::excessMemberIdentity)
                .collect(java.util.stream.Collectors.toList()));
  }

  /** A reservation carries no mutation authority and can be discarded before authorization. */
  private boolean discardObsoleteRetirement(DatacenterAsyncRetirementReservation value)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      if (ns.isInSafeMode() || !obsoleteUnauthorizedRetirement(value)) {
        return false;
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkObsoleteRetirement");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      if (ns.isInSafeMode() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()
          || !obsoleteUnauthorizedRetirement(value)) {
        return false;
      }
      appendUnderWriteLock(DatacenterAsyncEditLogOp.discardUnauthorizedRetirement(value),
          null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "discardObsoleteRetirement");
    }
    ns.getEditLog().logSync();
    return true;
  }

  List<DatacenterAsyncRetirementReservation>
      preparedRetirements() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirements.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "preparedDatacenterAsyncRetirements");
    }
  }

  static final class RetirementAttestation {
    private final DatacenterAsyncRetirementInspection inspection;
    private final byte[] receipt;
    private final byte[] fingerprint;

    RetirementAttestation(DatacenterAsyncRetirementInspection inspection, byte[] receipt,
        byte[] fingerprint) {
      this.inspection = inspection;
      this.receipt = receipt.clone();
      this.fingerprint = fingerprint.clone();
    }

    DatacenterAsyncRetirementInspection getInspection() {
      return inspection;
    }

    byte[] getReceipt() {
      return receipt.clone();
    }

    byte[] getFingerprint() {
      return fingerprint.clone();
    }
  }

  private void requireRetirementPending(DatacenterAsyncRetirementReservation reservation)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    if (ns.isInSafeMode() || !sealed() || reservation == null) {
      throw new IOException("Retirement inspection requires writable sealed namespace");
    }
    var id = reservation.getSource().getIdentity();
    var stored = retirements.get(retirementKey(id.getFileId(), id.getBlock()));
    if (stored == null || !Arrays.equals(stored.toBytes(), reservation.toBytes())) {
      throw new IOException("No exact unresolved retirement reservation");
    }
    requireRetirementSource(reservation);
  }

  private List<DatacenterAsyncRetirementInspection.Request> issueRetirementInspections(
      DatacenterAsyncRetirementReservation reservation, long deadline, boolean survivorsOnly)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireRetirementPending(reservation);
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()
          || deadline <= org.apache.hadoop.util.Time.now()) {
        throw new IOException("Retirement inspection authority/deadline changed");
      }
      var source = reservation.getSource();
      var bm = ns.getBlockManager();
      if (!(bm.getBlockPlacementPolicy() instanceof org.apache.hadoop.hdfs.server.blockmanagement
          .BlockPlacementPolicyDatacenter)) {
        throw new IOException("Retirement inspection requires datacenter placement policy");
      }
      var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
          bm.getBlockPlacementPolicy();
      var requests = new ArrayList<DatacenterAsyncRetirementInspection.Request>();
      for (int index = survivorsOnly ? 1 : 0; index < reservation.getMembers().size(); index++) {
        var known = reservation.getMembers().get(index);
        if (bm.getDatacenterAsyncReplicaLocation(source.getIdentity(), known.getDatanodeUuid(),
            known.getStorageId()) == null) {
          throw new IOException("Retirement inspection lacks fresh native inventory");
        }
        var node = bm.getDatanodeManager().getDatanode(known.getDatanodeUuid());
        var member = policy.asyncCopyTarget(source.getContract(),
            node.getStorageInfo(known.getStorageId()), installedFreshWriterBoot(
                known.getDatanodeUuid(), epoch));
        var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .create(source.getIdentity().getFileId(), source.getIdentity().getBlock(), epoch,
                reservation.getOperationId(), java.util.UUID.randomUUID().toString(),
                source.getReservation().getPipelineIntent().getContractDigest(),
                source.getReplication(), Collections.singletonList(member),
                source.getReservation().getPipelineIntent().getChecksum());
        var inspection = new DatacenterAsyncRetirementInspection(intent,
            source.getIdentity().getChecksumDigest(), installedDatanodeObservation(
                known.getDatanodeUuid(), epoch));
        byte[] grant = bm.getBlockTokenSecretManager().generateDatacenterAsyncProof(
            DatacenterAsyncProof.retirementInspectionGrant(inspection), deadline);
        requests.add(new DatacenterAsyncRetirementInspection.Request(inspection, grant));
      }
      return requests;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncRetirementInspections");
    }
  }

  private org.apache.hadoop.hdfs.protocol.DatanodeInfo requireRetirementInspectionCurrent(
      DatacenterAsyncRetirementReservation reservation,
      DatacenterAsyncRetirementInspection inspection) throws IOException {
    requireRetirementPending(reservation);
    var intent = inspection.getIntent();
    var member = intent.getMembers().get(0);
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    var source = reservation.getSource();
    var expected = source.getIdentity().getBlock();
    var actual = intent.getCapacity();
    if (intent.getFileId() != source.getIdentity().getFileId()
        || !actual.getBlockPoolId().equals(expected.getBlockPoolId())
        || actual.getBlockId() != expected.getBlockId()
        || actual.getGenerationStamp() != expected.getGenerationStamp()
        || actual.getNumBytes() != expected.getNumBytes()
        || !Arrays.equals(inspection.getContentDigest(), source.getIdentity().getChecksumDigest())
        || !Arrays.equals(intent.getContractDigest(), source.getReservation().getPipelineIntent()
            .getContractDigest()) || reservation.getMembers().stream().noneMatch(m ->
                m.getDatanodeUuid().equals(member.getDatanodeUuid())
                    && m.getStorageId().equals(member.getStorageId()))) {
      throw new IOException("Retirement inspection changes its frozen source/member");
    }
    if (intent.getAuthorityEpoch() != epoch || !intent.getStreamId()
        .equals(reservation.getOperationId()) || !member.getBootId().equals(
            installedFreshWriterBoot(member.getDatanodeUuid(), epoch))
        || !inspection.getObservation().equals(installedDatanodeObservation(
            member.getDatanodeUuid(), epoch))) {
      throw new IOException("Retirement inspection role/epoch/boot/observation changed");
    }
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
    var location = ns.getBlockManager().getDatacenterAsyncReplicaLocation(source.getIdentity(),
        member.getDatanodeUuid(), member.getStorageId());
    if (node == null || !node.isAlive() || !node.isInService() || location == null
        || !member.getRack().equals(node.getNetworkLocation())) {
      throw new IOException("Retirement inspection member is no longer current");
    }
    var placement = ns.getBlockManager().getBlockPlacementPolicy();
    if (!(placement instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Retirement evidence no longer has datacenter placement policy");
    }
    var current = ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        placement).asyncCopyTarget(source.getContract(), node.getStorageInfo(member.getStorageId()),
            installedFreshWriterBoot(member.getDatanodeUuid(), epoch));
    if (!excessMemberIdentity(current).equals(excessMemberIdentity(member))) {
      throw new IOException("Retirement evidence topology/storage changed");
    }
    return new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
        .setFrom(node).build();
  }

  private RetirementAttestation verifyRetirementAttestation(
      DatacenterAsyncRetirementReservation reservation,
      DatacenterAsyncRetirementInspection inspection, byte[] receipt) throws IOException {
    requireRetirementInspectionCurrent(reservation, inspection);
    var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
        receipt, DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT);
    proof.requireRetirementInspection(inspection);
    return new RetirementAttestation(inspection, receipt, proof.getClaims().getContentDigest());
  }

  /** Actual NN->DN RPC, bounded batch; returned physical evidence is not deletion authority. */
  List<RetirementAttestation> attestRetirement(DatacenterAsyncRetirementReservation reservation,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    return attestRetirement(reservation, conf, false);
  }

  List<RetirementAttestation> attestRetirementSurvivors(
      DatacenterAsyncRetirementReservation reservation, org.apache.hadoop.conf.Configuration conf)
      throws IOException {
    return attestRetirement(reservation, conf, true);
  }

  private List<RetirementAttestation> attestRetirement(
      DatacenterAsyncRetirementReservation reservation, org.apache.hadoop.conf.Configuration conf,
      boolean survivorsOnly) throws IOException {
    long deadline = org.apache.hadoop.util.Time.now() + 30000;
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var requests = issueRetirementInspections(reservation, deadline, survivorsOnly);
    var result = new ArrayList<RetirementAttestation>();
    for (var request : requests) {
      var inspection = request.getInspection();
      org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
      ns.readLock(RwLockMode.GLOBAL);
      try {
        target = requireRetirementInspectionCurrent(reservation, inspection);
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "retirementInspectionTarget");
      }
      long remaining = Math.min(deadline - org.apache.hadoop.util.Time.now(),
          expires - org.apache.hadoop.util.Time.monotonicNow());
      if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
        throw new java.io.InterruptedIOException(
            "Retirement inspection budget exhausted/interrupted");
      }
      byte[] receipt;
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          target, conf, (int) Math.min(remaining, 30000), false)) {
        receipt = rpc.inspectDatacenterAsyncRetirement(request.toBytes());
      }
      ns.readLock(RwLockMode.GLOBAL);
      try {
        result.add(verifyRetirementAttestation(reservation, inspection, receipt));
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "verifyRetirementInspectionResponse");
      }
    }
    ns.readLock(RwLockMode.GLOBAL);
    try {
      for (var evidence : result) {
        verifyRetirementAttestation(reservation, evidence.inspection, evidence.receipt);
      }
      return Collections.unmodifiableList(result);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "finalRetirementInspectionBatch");
    }
  }

  private List<RetirementAttestation> verifyRetirementEvidence(
      DatacenterAsyncRetirementReservation reservation, List<RetirementAttestation> evidence)
      throws IOException {
    requireRetirementPending(reservation);
    if (evidence == null || evidence.size() != reservation.getMembers().size()) {
      throw new IOException("Retirement authorization requires all physical evidence");
    }
    var verified = new ArrayList<RetirementAttestation>();
    var nodes = new ArrayList<org.apache.hadoop.hdfs.protocol.DatanodeInfo>();
    for (var item : evidence) {
      if (item == null) {
        throw new IOException("Missing retirement evidence");
      }
      verified.add(verifyRetirementAttestation(reservation, item.inspection, item.receipt));
      nodes.add(requireRetirementInspectionCurrent(reservation, item.inspection));
    }
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        ns.getBlockManager().getBlockPlacementPolicy();
    var source = reservation.getSource();
    if (!policy.canRemoveAsyncReplica(source.getContract(), nodes.toArray(
        new org.apache.hadoop.hdfs.protocol.DatanodeInfo[0]), source.getReplication(),
        reservation.getMembers().get(0).getDatanodeUuid())) {
      throw new IOException("Retirement survivors no longer satisfy RF/datacenter/rack minima");
    }
    return verified;
  }

  private DatacenterAsyncRetirementAuthorization retirementAuthorization(
      DatacenterAsyncRetirementReservation reservation, long revision, byte[] predecessor,
      List<RetirementAttestation> evidence) throws IOException {
    var scopes = new ArrayList<DatacenterAsyncRetirementInspection>();
    var receipts = new ArrayList<byte[]>();
    for (var item : evidence) {
      scopes.add(item.inspection);
      receipts.add(item.receipt);
    }
    return new DatacenterAsyncRetirementAuthorization(reservation, revision, predecessor,
        scopes, receipts);
  }

  /** Persist verified evidence; this decision is still NOT a DN deletion grant. */
  DatacenterAsyncRetirementAuthorization authorizeRetirement(
      DatacenterAsyncRetirementReservation reservation, List<RetirementAttestation> evidence,
      byte[] expectedPredecessor) throws IOException {
    if (expectedPredecessor == null || expectedPredecessor.length != 32) {
      throw new IOException("Retirement authorization requires an explicit predecessor digest");
    }
    byte[] expected = expectedPredecessor.clone();
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementAuthorization result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Retirement authorization writer epoch changed");
      }
      var sourceId = reservation.getSource().getIdentity();
      if (retirementRecoveries.containsKey(retirementKey(sourceId.getFileId(), sourceId.getBlock()))
          || retirementAbortIntents.containsKey(retirementKey(
              sourceId.getFileId(), sourceId.getBlock()))) {
        throw new IOException("Recovery owns the retirement authorization head");
      }
      var verified = verifyRetirementEvidence(reservation, evidence);
      var id = reservation.getSource().getIdentity();
      var previous = retirementAuthorizations.get(retirementKey(id.getFileId(), id.getBlock()));
      result = retirementAuthorization(reservation, previous == null ? 1 : previous.getRevision(),
          previous == null ? new byte[32] : previous.getPredecessor(), verified);
      if (previous == null) {
        if (!Arrays.equals(expected, new byte[32])) {
          throw new IOException("Initial retirement authorization predecessor is not empty");
        }
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementAuthorization(result, false),
            null, null);
      } else if (!Arrays.equals(previous.toBytes(), result.toBytes())) {
        if (!Arrays.equals(expected, previous.digest())) {
          throw new IOException("Retirement authorization predecessor changed");
        }
        if (previous.getRevision() == Long.MAX_VALUE) {
          throw new IOException("Retirement authorization revision exhausted");
        }
        result = retirementAuthorization(reservation, previous.getRevision() + 1,
            previous.digest(), verified);
        result.requireSuccessor(previous);
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementAuthorization(result, true),
            null, null);
      } else if (!Arrays.equals(expected, previous.getPredecessor())
          && !Arrays.equals(expected, previous.digest())) {
        throw new IOException("Retirement authorization retry has another predecessor");
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "authorizeDatacenterAsyncRetirement");
    }
    ns.getEditLog().logSync();
    return result;
  }

  List<DatacenterAsyncRetirementAuthorization> retirementAuthorizations() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementAuthorizations.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncRetirementAuthorizations");
    }
  }

  /** Local evidence validation only. A future destructive grant also needs fresh QJM authority. */
  void validateLiveRetirementAuthorization(DatacenterAsyncRetirementAuthorization value)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireLiveRetirementAuthorization(value);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "validateLiveDatacenterAsyncRetirementAuthorization");
    }
  }

  /** Caller holds GLOBAL read/write lock; no QJM/network work is performed here. */
  private void requireLiveRetirementAuthorization(DatacenterAsyncRetirementAuthorization value)
      throws IOException {
    requireRetirementPending(value.getReservation());
    var sourceId = value.getReservation().getSource().getIdentity();
    if (retirementRecoveries.containsKey(retirementKey(sourceId.getFileId(), sourceId.getBlock()))
        || retirementAbortIntents.containsKey(retirementKey(
            sourceId.getFileId(), sourceId.getBlock()))) {
      throw new IOException("Retirement base authorization is superseded by a recovery head");
    }
    var id = value.getReservation().getSource().getIdentity();
    var current = retirementAuthorizations.get(retirementKey(id.getFileId(), id.getBlock()));
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || value.getEpoch() != ns.getEditLog().getActiveQJMWriterEpoch()) {
      throw new IOException("Retirement authorization is superseded or belongs to another epoch");
    }
    var evidence = new ArrayList<RetirementAttestation>();
    var receipts = value.getReceipts();
    for (int i = 0; i < value.getInspections().size(); i++) {
      var scope = value.getInspections().get(i);
      evidence.add(verifyRetirementAttestation(value.getReservation(), scope, receipts.get(i)));
    }
    verifyRetirementEvidence(value.getReservation(), evidence);
  }

  /** Historical decision may have expired evidence; only a fresh read-only query is granted. */
  private void requireRetirementStatusDecision(DatacenterAsyncRetirementAuthorization value)
      throws IOException {
    requireRetirementPending(value.getReservation());
    var id = value.getReservation().getSource().getIdentity();
    var current = retirementAuthorizations.get(retirementKey(id.getFileId(), id.getBlock()));
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || value.getEpoch() > ns.getEditLog().getActiveQJMWriterEpoch()) {
      throw new IOException("Retirement status decision is no longer current");
    }
  }

  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      retirementStatusMember(DatacenterAsyncRetirementAuthorization value, long epoch)
      throws IOException {
    var known = value.getReservation().getMembers().get(0);
    var bm = ns.getBlockManager();
    var node = bm.getDatanodeManager().getDatanode(known.getDatanodeUuid());
    var policy = bm.getBlockPlacementPolicy();
    if (node == null || !(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
        .BlockPlacementPolicyDatacenter)) {
      throw new IOException("Retirement status requires known native target and placement");
    }
    // No target block inventory requirement: the whole point is to query a withdrawn pair.
    return ((org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter) policy)
        .asyncCopyTarget(value.getReservation().getSource().getContract(),
            node.getStorageInfo(known.getStorageId()), installedFreshWriterBoot(
                known.getDatanodeUuid(), epoch));
  }

  DatacenterAsyncRetirementCommand.Request prepareRetirementStatusQuery(
      DatacenterAsyncRetirementAuthorization value) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireRetirementStatusDecision(value);
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Retirement status writer epoch changed");
      }
      var member = retirementStatusMember(value, epoch);
      var source = value.getReservation().getSource();
      var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
          source.getIdentity().getFileId(), source.getIdentity().getBlock(), epoch,
          value.getReservation().getOperationId(), java.util.UUID.randomUUID().toString(),
          source.getReservation().getPipelineIntent().getContractDigest(), source.getReplication(),
          Collections.singletonList(member),
          source.getReservation().getPipelineIntent().getChecksum());
      var scope = new DatacenterAsyncRetirementInspection(intent,
          source.getIdentity().getChecksumDigest(), installedDatanodeObservation(
              member.getDatanodeUuid(), epoch));
      var command = new DatacenterAsyncRetirementCommand(scope, value.digest(), value.getRevision(),
          value.getTargetFingerprint());
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.retirementStatusGrant(command), org.apache.hadoop.util.Time.now()
              + 30000);
      return new DatacenterAsyncRetirementCommand.Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncRetirementStatusQuery");
    }
  }

  org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Response
      retirementStatus(DatacenterAsyncRetirementAuthorization value,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var request = prepareRetirementStatusQuery(value);
    var command = request.getCommand();
    var member = command.getTarget().getIntent().getMembers().get(0);
    org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireRetirementStatusQueryCurrent(value, command);
      target = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid()))
          .build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "retirementStatusTarget");
    }
    long remaining = Math.min(expires - org.apache.hadoop.util.Time.monotonicNow(),
        DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt()
            - org.apache.hadoop.util.Time.now());
    if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Retirement status query expired/interrupted");
    }
    org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Response response;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, conf, (int) Math.min(remaining, 30000), false)) {
      response = org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncRetirementStatus.Response.fromBytes(
              rpc.getDatacenterAsyncRetirementStatus(request.toBytes()));
    }
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireRetirementStatusQueryCurrent(value, command);
      if (org.apache.hadoop.util.Time.monotonicNow() >= expires
          || Thread.currentThread().isInterrupted()
          || !Arrays.equals(command.toBytes(), response.getStatus().getCommand().toBytes())) {
        throw new IOException("Retirement status response scope/deadline changed");
      }
      var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          response.getReceipt(), DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT);
      proof.requireRetirementStatusResult(response.getStatus());
      if (proof.getExpiresAt()
          > DatacenterAsyncProof.fromBytes(request.getGrant()).getExpiresAt()) {
        throw new IOException("Retirement status receipt exceeds its query grant lifetime");
      }
      return response;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncRetirementStatus");
    }
  }

  private void requireRetirementStatusQueryCurrent(DatacenterAsyncRetirementAuthorization value,
      DatacenterAsyncRetirementCommand command) throws IOException {
    requireRetirementStatusDecision(value);
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    var scope = command.getTarget();
    var intent = scope.getIntent();
    var current = retirementStatusMember(value, epoch);
    if (intent.getAuthorityEpoch() != epoch
        || !excessMemberIdentity(current).equals(excessMemberIdentity(intent.getMembers().get(0)))
        || !scope.getObservation().equals(installedDatanodeObservation(current.getDatanodeUuid(),
            epoch)) || !Arrays.equals(command.getAuthorizationDigest(), value.digest())
        || command.getRevision() != value.getRevision()
        || !Arrays.equals(command.getTargetFingerprint(), value.getTargetFingerprint())
        || !intent.getStreamId().equals(value.getReservation().getOperationId())) {
      throw new IOException("Retirement status query role/epoch/member/decision changed");
    }
  }

  /** All calls below own GLOBAL; QJM/network has already completed outside the lock. */
  private List<RetirementAttestation> verifyRetirementRecoveryEvidence(
      DatacenterAsyncRetirementAuthorization origin,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Response target,
      List<RetirementAttestation> survivors) throws IOException {
    requireRetirementStatusQueryCurrent(origin, target.getStatus().getCommand());
    var bm = ns.getBlockManager();
    bm.getBlockTokenSecretManager().verifyDatacenterAsyncProof(target.getReceipt(),
        DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT)
        .requireRetirementStatusResult(target.getStatus());
    if (survivors == null || survivors.size() != origin.getReservation().getMembers().size() - 1) {
      throw new IOException("Recovery requires every reserved survivor");
    }
    var supplied = new ArrayList<>(survivors);
    var verified = new ArrayList<RetirementAttestation>();
    if (supplied.size() != origin.getReservation().getMembers().size() - 1) {
      throw new IOException("Recovery survivor count changed");
    }
    var nodes = new ArrayList<org.apache.hadoop.hdfs.protocol.DatanodeInfo>();
    var known = origin.getReservation().getMembers().get(0);
    nodes.add(bm.getDatanodeManager().getDatanode(known.getDatanodeUuid()));
    for (int i = 0; i < supplied.size(); i++) {
      var item = supplied.get(i);
      if (item == null) {
        throw new IOException("Missing recovery survivor");
      }
      verified.add(verifyRetirementAttestation(origin.getReservation(), item.inspection,
          item.receipt));
      var expected = origin.getReservation().getMembers().get(i + 1);
      var member = item.inspection.getIntent().getMembers().get(0);
      if (!expected.getDatanodeUuid().equals(member.getDatanodeUuid())
          || !expected.getStorageId().equals(member.getStorageId())) {
        throw new IOException("Recovery survivor ordering/identity changed");
      }
      nodes.add(requireRetirementInspectionCurrent(origin.getReservation(), item.inspection));
    }
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        bm.getBlockPlacementPolicy();
    var source = origin.getReservation().getSource();
    if (!policy.canRemoveAsyncReplica(source.getContract(), nodes.toArray(
        new org.apache.hadoop.hdfs.protocol.DatanodeInfo[0]), source.getReplication(),
        known.getDatanodeUuid())) {
      throw new IOException("Recovery survivors no longer satisfy RF/DC/rack minima");
    }
    return verified;
  }

  private DatacenterAsyncRetirementRecovery retirementRecovery(
      DatacenterAsyncRetirementAuthorization origin, long revision, byte[] predecessor,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Response target,
      List<RetirementAttestation> survivors) throws IOException {
    var scopes = new ArrayList<DatacenterAsyncRetirementInspection>();
    var receipts = new ArrayList<byte[]>();
    for (var item : survivors) {
      scopes.add(item.inspection);
      receipts.add(item.receipt);
    }
    return new DatacenterAsyncRetirementRecovery(origin, revision, predecessor, target,
        scopes, receipts);
  }

  DatacenterAsyncRetirementRecovery authorizeRetirementRecovery(
      DatacenterAsyncRetirementAuthorization origin,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Response target,
      List<RetirementAttestation> survivors, byte[] expectedHead) throws IOException {
    if (expectedHead == null || expectedHead.length != 32) {
      throw new IOException("Recovery requires an explicit authorization head");
    }
    byte[] expected = expectedHead.clone();
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementRecovery result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Recovery writer epoch changed");
      }
      var verified = verifyRetirementRecoveryEvidence(origin, target, survivors);
      var id = origin.getReservation().getSource().getIdentity();
      var previous = retirementRecoveries.get(retirementKey(id.getFileId(), id.getBlock()));
      result = retirementRecovery(origin, previous == null ? 1 : previous.getRevision(),
          previous == null ? origin.digest() : previous.getPredecessor(), target, verified);
      if (previous == null) {
        if (!Arrays.equals(expected, origin.digest())) {
          throw new IOException("Initial recovery head is not the base authorization");
        }
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementRecovery(result, false),
            null, null);
      } else if (!Arrays.equals(previous.toBytes(), result.toBytes())) {
        if (!Arrays.equals(expected, previous.digest())
            || previous.getRevision() == Long.MAX_VALUE) {
          throw new IOException("Recovery head changed or revision exhausted");
        }
        result = retirementRecovery(origin, previous.getRevision() + 1, previous.digest(),
            target, verified);
        result.requireSuccessor(previous);
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementRecovery(result, true), null, null);
      } else if (!Arrays.equals(expected, previous.getPredecessor())
          && !Arrays.equals(expected, previous.digest())) {
        throw new IOException("Recovery retry has another head");
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "authorizeDatacenterAsyncRetirementRecovery");
    }
    ns.getEditLog().logSync();
    return result;
  }

  List<DatacenterAsyncRetirementRecovery> retirementRecoveries() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementRecoveries.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncRetirementRecoveries");
    }
  }

  DatacenterAsyncRetirementCommand.Request prepareRetirementRecoveryCommand(
      DatacenterAsyncRetirementRecovery value) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph(); // Fail before even probing QJM while the edit is still queued.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkDatacenterAsyncRecoveryCommit");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireLiveRetirementRecovery(value, epoch);
      var command = new DatacenterAsyncRetirementCommand(value.getTarget().getStatus().getCommand()
          .getTarget(), value.digest(), value.getRevision(),
          value.getOrigin().getTargetFingerprint());
      long expiry = Math.min(org.apache.hadoop.util.Time.now() + 30000,
          verifiedRetirementExpiry(value.getTarget().getReceipt(),
              DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT));
      for (byte[] receipt : value.getReceipts()) {
        expiry = Math.min(expiry, verifiedRetirementExpiry(receipt,
            DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT));
      }
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.retirementQuarantineGrant(command), expiry);
      return new DatacenterAsyncRetirementCommand.Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncRetirementRecoveryCommand");
    }
  }

  private void requireLiveRetirementRecovery(DatacenterAsyncRetirementRecovery value, long epoch)
      throws IOException {
    requireRetirementRecoverySource(value);
    requireRetirementPending(value.getOrigin().getReservation());
    var id = value.getOrigin().getReservation().getSource().getIdentity();
    var current = retirementRecoveries.get(retirementKey(id.getFileId(), id.getBlock()));
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || epoch != ns.getEditLog().getActiveQJMWriterEpoch() || value.getEpoch() != epoch) {
      throw new IOException("Recovery head is superseded or belongs to another epoch");
    }
    var survivors = new ArrayList<RetirementAttestation>();
    var receipts = value.getReceipts();
    for (int i = 0; i < receipts.size(); i++) {
      var scope = value.getSurvivors().get(i);
      survivors.add(verifyRetirementAttestation(value.getOrigin().getReservation(), scope,
          receipts.get(i)));
    }
    verifyRetirementRecoveryEvidence(value.getOrigin(), value.getTarget(), survivors);
  }

  private DatacenterAsyncRetirementFinish committedRetirementFinish(
      DatacenterAsyncRetirementRecovery recovery) throws IOException {
    requireCommittedGraph();
    var origin = recovery.getOrigin();
    var done = retirementFinishes.get(origin.getReservation().getOperationId());
    if (done != null
        && !Arrays.equals(done.getRecovery().getOrigin().toBytes(), origin.toBytes())) {
      throw new IOException("Completed retirement has a different frozen base operation");
    }
    return done;
  }

  List<DatacenterAsyncRetirementFinish> retirementFinishes() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementFinishes.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getDatacenterAsyncRetirementFinishes");
    }
  }

  /** Finished history is immutable; current physical survivors are verified separately. */
  private DatacenterAsyncBlockRecord requireReclamationSource(
      DatacenterAsyncRetirementFinish finish) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    requireCommittedGraph();
    if (finish == null || ns.isInSafeMode() || !sealed()
        || !(ns.getBlockManager().getBlockPlacementPolicy() instanceof org.apache.hadoop.hdfs
            .server.blockmanagement.BlockPlacementPolicyDatacenter)) {
      throw new IOException("Reclamation requires writable sealed namespace and FINISH");
    }
    var reservation = finish.getRecovery().getOrigin().getReservation();
    var stored = retirementFinishes.get(reservation.getOperationId());
    var frozen = reservation.getSource();
    var id = frozen.getIdentity();
    var state = graph.get(key(id.getFileId(), id.getBlock()));
    var current = state == null ? null : state.record();
    var owner = ns.getFSDirectory().getInode(id.getFileId());
    var block = ns.getBlockManager().getStoredBlock(id.getBlock().getLocalBlock());
    if (stored == null || !Arrays.equals(stored.toBytes(), finish.toBytes())
        || !isRetiredReplica(id.getBlock(), reservation.getMembers().get(0).getDatanodeUuid())
        || current == null || current.isCancelled()
        || !Arrays.equals(current.getReservation().toBytes(), frozen.getReservation().toBytes())
        || !Arrays.equals(current.getIdentity().getChecksumDigest(), id.getChecksumDigest())
        || !current.getIdentity().getOperationId().equals(id.getOperationId())
        || !current.getIdentity().getBlock().equals(id.getBlock())
        || current.getIdentity().getBlock().getNumBytes() != id.getBlock().getNumBytes()
        || owner == null || !owner.isFile() || block == null || !block.isComplete()
        || block.getBlockCollectionId() != id.getFileId()
        || block.getGenerationStamp() != id.getBlock().getGenerationStamp()
        || block.getNumBytes() != id.getBlock().getNumBytes()
        || owner.asFile().getFileReplication() != current.getReplication()
        || !current.getContract().equals(asyncProfile(XAttrStorage.readINodeXAttrs(owner)))) {
      throw new IOException("Reclamation lost committed FINISH or current native file contract");
    }
    requireNoRetirement(id.getFileId(), id.getBlock());
    for (var attempt : deliveries.values()) {
      if (key(attempt.getReservation().getFileId(), attempt.getBlock())
          .equals(key(id.getFileId(), id.getBlock()))) {
        throw new IOException("Reclamation conflicts with unresolved delivery");
      }
    }
    return current;
  }

  private org.apache.hadoop.hdfs.protocol.DatanodeInfo requireReclamationInspection(
      DatacenterAsyncRetirementFinish finish, DatacenterAsyncRetirementInspection scope)
      throws IOException {
    var source = requireReclamationSource(finish);
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var id = source.getIdentity();
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    String operation = finish.getRecovery().getOrigin().getReservation().getOperationId();
    var proto = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(source.toBytes());
    var facts = new ArrayList<>(proto.getLocalList());
    facts.addAll(proto.getDeliveredList());
    boolean holder = facts.stream().anyMatch(f -> f.getDatanodeUuid()
        .equals(member.getDatanodeUuid()) && f.getStorageId().equals(member.getStorageId()));
    var node = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
    if (!holder || intent.getFileId() != id.getFileId()
        || !intent.getCapacity().equals(id.getBlock())
        || intent.getCapacity().getNumBytes() != id.getBlock().getNumBytes()
        || !Arrays.equals(scope.getContentDigest(), id.getChecksumDigest())
        || !Arrays.equals(intent.getContractDigest(), source.getReservation().getPipelineIntent()
            .getContractDigest()) || intent.getReplication() != source.getReplication()
        || !intent.getChecksum().equals(source.getReservation().getPipelineIntent().getChecksum())
        || !operation.equals(intent.getStreamId()) || intent.getAuthorityEpoch() != epoch
        || node == null || !node.isAlive() || !node.isInService()
        || isRetiredReplica(id.getBlock(), member.getDatanodeUuid())
        || ns.getBlockManager().getDatacenterAsyncReplicaLocation(id, member.getDatanodeUuid(),
            member.getStorageId()) == null
        || !scope.getObservation().equals(installedDatanodeObservation(
            member.getDatanodeUuid(), epoch))) {
      throw new IOException("Reclamation survivor scope/inventory/epoch changed");
    }
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        ns.getBlockManager().getBlockPlacementPolicy();
    var actual = policy.asyncCopyTarget(source.getContract(), node.getStorageInfo(
        member.getStorageId()), installedFreshWriterBoot(member.getDatanodeUuid(), epoch));
    if (!excessMemberIdentity(actual).equals(excessMemberIdentity(member))) {
      throw new IOException("Reclamation survivor boot/topology changed");
    }
    return new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
        .setFrom(node).build();
  }

  /** Fresh actual RPCs to current holders, including copies repaired after FINISH. */
  List<RetirementAttestation> attestReclamationSurvivors(DatacenterAsyncRetirementFinish finish,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireReclamationSource(finish); // Reject queued/uncommitted history before QJM.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkDatacenterAsyncReclamationCommit");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    long deadline = org.apache.hadoop.util.Time.now() + 30000;
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var requests = new ArrayList<DatacenterAsyncRetirementInspection.Request>();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var source = requireReclamationSource(finish);
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Reclamation inspection writer epoch changed");
      }
      var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(source.toBytes());
      var facts = new ArrayList<>(value.getLocalList());
      facts.addAll(value.getDeliveredList());
      var seen = new java.util.HashSet<String>();
      for (var fact : facts) {
        if (seen.contains(fact.getDatanodeUuid())
            || isRetiredReplica(source.getIdentity().getBlock(), fact.getDatanodeUuid())
            || ns.getBlockManager().getDatacenterAsyncReplicaLocation(
                source.getIdentity(), fact.getDatanodeUuid(), fact.getStorageId()) == null) {
          continue;
        }
        var node = ns.getBlockManager().getDatanodeManager().getDatanode(fact.getDatanodeUuid());
        var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
            ns.getBlockManager().getBlockPlacementPolicy();
        var member = policy.asyncCopyTarget(source.getContract(), node.getStorageInfo(
            fact.getStorageId()), installedFreshWriterBoot(fact.getDatanodeUuid(), epoch));
        var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .create(source.getIdentity().getFileId(), source.getIdentity().getBlock(), epoch,
                finish.getRecovery().getOrigin().getReservation().getOperationId(),
                java.util.UUID.randomUUID().toString(), source.getReservation().getPipelineIntent()
                    .getContractDigest(), source.getReplication(),
                Collections.singletonList(member), source.getReservation().getPipelineIntent()
                    .getChecksum());
        var scope = new DatacenterAsyncRetirementInspection(intent,
            source.getIdentity().getChecksumDigest(), installedDatanodeObservation(
                fact.getDatanodeUuid(), epoch));
        requireReclamationInspection(finish, scope);
        requests.add(new DatacenterAsyncRetirementInspection.Request(scope,
            ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
                DatacenterAsyncProof.retirementInspectionGrant(scope), deadline)));
        seen.add(fact.getDatanodeUuid());
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncReclamationInspections");
    }
    var result = new ArrayList<RetirementAttestation>();
    for (var request : requests) {
      org.apache.hadoop.hdfs.protocol.DatanodeInfo node;
      ns.readLock(RwLockMode.GLOBAL);
      try {
        node = requireReclamationInspection(finish, request.getInspection());
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "reclamationInspectionTarget");
      }
      byte[] receipt;
      try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
          node, conf, remainingDeliveryTime(deadline, expires), false)) {
        receipt = rpc.inspectDatacenterAsyncRetirement(request.toBytes());
      }
      ns.readLock(RwLockMode.GLOBAL);
      try {
        requireReclamationInspection(finish, request.getInspection());
        var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            receipt, DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT);
        proof.requireRetirementInspection(request.getInspection());
        result.add(new RetirementAttestation(request.getInspection(), receipt,
            proof.getClaims().getContentDigest()));
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "verifyDatacenterAsyncReclamationInspection");
      }
    }
    return Collections.unmodifiableList(result);
  }

  /** No target-pair inspection: retries must work after a partial or complete unlink. */
  DatacenterAsyncRetirementCommand.Request prepareReclamationCommand(
      DatacenterAsyncRetirementFinish finish, List<RetirementAttestation> evidence)
      throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireReclamationSource(finish);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "checkDatacenterAsyncReclamationGrantCommit");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var source = requireReclamationSource(finish);
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch() || evidence == null) {
        throw new IOException("Reclamation grant authority/evidence changed");
      }
      var nodes = new ArrayList<org.apache.hadoop.hdfs.protocol.DatanodeInfo>();
      var seen = new java.util.HashSet<String>();
      long expiry = org.apache.hadoop.util.Time.now() + 30000;
      for (var item : evidence) {
        if (item == null) {
          throw new IOException("Missing reclamation survivor evidence");
        }
        var node = requireReclamationInspection(finish, item.inspection);
        if (!seen.add(node.getDatanodeUuid())) {
          throw new IOException("Duplicate reclamation survivor DataNode");
        }
        var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            item.receipt, DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT);
        proof.requireRetirementInspection(item.inspection);
        expiry = Math.min(expiry, proof.getExpiresAt());
        nodes.add(node);
      }
      var origin = finish.getRecovery().getOrigin();
      var member = retirementStatusMember(origin, epoch);
      var target = ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid());
      nodes.add(new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(target).build()); // Policy removes this identity; it never counts as a survivor.
      var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
          ns.getBlockManager().getBlockPlacementPolicy();
      if (!policy.canRemoveAsyncReplica(source.getContract(), nodes.toArray(
          new org.apache.hadoop.hdfs.protocol.DatanodeInfo[0]), source.getReplication(),
          member.getDatanodeUuid())) {
        throw new IOException("Reclamation survivors do not satisfy current RF/DC/rack minima");
      }
      var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
          source.getIdentity().getFileId(), source.getIdentity().getBlock(), epoch,
          origin.getReservation().getOperationId(), java.util.UUID.randomUUID().toString(),
          source.getReservation().getPipelineIntent().getContractDigest(), source.getReplication(),
          Collections.singletonList(member), source.getReservation().getPipelineIntent()
              .getChecksum());
      var scope = new DatacenterAsyncRetirementInspection(intent,
          source.getIdentity().getChecksumDigest(), installedDatanodeObservation(
              member.getDatanodeUuid(), epoch));
      byte[] digest;
      try {
        digest = java.security.MessageDigest.getInstance("SHA-256").digest(finish.toBytes());
      } catch (java.security.NoSuchAlgorithmException impossible) {
        throw new IOException("SHA-256 unavailable", impossible);
      }
      var command = new DatacenterAsyncRetirementCommand(scope, digest, 1,
          origin.getTargetFingerprint());
      return new DatacenterAsyncRetirementCommand.Request(command, ns.getBlockManager()
          .getBlockTokenSecretManager().generateDatacenterAsyncProof(
              DatacenterAsyncProof.retirementReclaimGrant(command), expiry));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncReclamationCommand");
    }
  }

  static final class ReclamationCursor {
    private String after;
  }

  LocatedBlocks withConfirmedReadLocations(long file, LocatedBlocks blocks)
      throws IOException {
    var last = blocks.getLastLocatedBlock();
    if (!isGraphCommitted() || !blocks.isUnderConstruction() || blocks.isLastBlockComplete()
        || last == null || last.isStriped() || last.isCorrupt() || last.getLocations().length == 0
        || last.getStorageIDs() == null || last.getStorageTypes() == null) {
      return blocks;
    }
    String slot = key(file, last.getBlock());
    var event = graph.get(slot);
    if (event == null || event.prefix() == null || event.prefix().isAdoptionPrefix()) {
      return blocks;
    }
    long cut = event.prefix().toProto().getVisibleLength();
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    if (epoch <= 0) {
      return blocks;
    }
    var locations = new ArrayList<DatanodeInfo>(Arrays.asList(last.getLocations()));
    var ids = new ArrayList<>(Arrays.asList(last.getStorageIDs()));
    var types = new ArrayList<>(Arrays.asList(last.getStorageTypes()));
    for (String site : event.reservation().getContract().getRemoteDatacenters()) {
      var credit = prefixDeliveries.get(slot + ":" + site);
      var storage = eligiblePrefixReadStorage(credit, cut, epoch);
      if (storage == null) {
        continue;
      }
      var dn = storage.getDatanodeDescriptor();
      if (locations.stream().noneMatch(existing -> existing.getDatanodeUuid()
          .equals(dn.getDatanodeUuid()))) {
        locations.add(new DatanodeInfo.DatanodeInfoBuilder().setFrom(dn).build());
        ids.add(storage.getStorageID());
        types.add(storage.getStorageType());
      }
    }
    if (locations.size() == last.getLocations().length) {
      return blocks;
    }
    var version = new ExtendedBlock(last.getBlock());
    version.setNumBytes(cut);
    var route = new LocatedBlock(version,
        locations.toArray(new DatanodeInfo[0]), ids.toArray(new String[0]),
        types.toArray(new StorageType[0]), last.getStartOffset(),
        false, last.getCachedLocations());
    route.setConfirmedAsyncReadLength(cut);
    route.setProfileMovementRequired(last.isProfileMovementRequired());
    ns.getBlockManager().setBlockToken(route, BlockTokenIdentifier.AccessMode.READ);
    return new LocatedBlocks(blocks.getFileLength(), true,
        blocks.getLocatedBlocks(), route, false, blocks.getFileEncryptionInfo(),
        blocks.getErasureCodingPolicy());
  }

  private DatanodeStorageInfo eligiblePrefixReadStorage(
      DatacenterAsyncPrefixDelivery credit, long cut, long epoch) {
    if (credit == null || credit.getAttempt().getAuthorityEpoch() != epoch
        || credit.getAttempt().getBlock().getNumBytes() < cut) {
      return null;
    }
    var attempt = credit.getAttempt();
    var member = attempt.getTargetIntent().getMembers().get(0);
    String uuid = member.getDatanodeUuid();
    try {
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      var storage = dn == null ? null : dn.getStorageInfo(member.getStorageId());
      if (storage == null || !dn.isAlive() || !dn.isInService()) {
        return null;
      }
      var policy = ns.getBlockManager().getBlockPlacementPolicy();
      if (!(policy instanceof BlockPlacementPolicyDatacenter)) {
        return null;
      }
      var current = ((BlockPlacementPolicyDatacenter) policy).asyncCopyTarget(
          attempt.getReservation().getContract(), storage, installedFreshWriterBoot(uuid, epoch));
      if (member.getBootId().equals(current.getBootId())
          && member.getDatacenter().equals(current.getDatacenter())
          && member.getRack().equals(current.getRack())
          && credit.getObservation().equals(installedDatanodeObservation(uuid, epoch))) {
        return storage;
      }
    } catch (IOException stale) {
      return null;
    }
    return null;
  }

  java.util.Map<String, Object> deliveryStatus() {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var result = new java.util.LinkedHashMap<String, Object>();
      boolean committed = isGraphCommitted();
      result.put("committed", committed);
      result.put("preparedAttempts", committed ? deliveries.size() : -1);
      result.put("maxPreparedAttempts", preparedAdmission);
      result.put("openPrefixCredits", committed ? openPrefixCredits : -1);
      synchronized (repairHints) {
        result.put("repairHints", repairHints.size());
        result.put("sealedDeliveryWork", sealedDeliveryWork.size());
      }
      result.put("writeBacklogCapacityRejections", writeBacklogCapacityRejections);
      result.put("writeBacklogBeforeLastAllocation", lastWriteBacklogSample);
      return result;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "datacenterAsyncDeliveryStatus");
    }
  }

  java.util.Map<String, Object> reclamationStatus() {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var result = new java.util.LinkedHashMap<String, Object>();
      boolean committed = isGraphCommitted();
      result.put("committed", committed);
      result.put("pendingJobs", committed ? reclamationQueue.size() : -1);
      result.put("pendingBlockReleaseJobs", committed ? blockReleaseJobs.size() : -1);
      result.put("confirmedCompletions", committed ? retirementReclaimed.size() : -1);
      return result;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "datacenterAsyncReclamationStatus");
    }
  }

  int pendingReclamations() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return reclamationQueue.size();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "pendingDatacenterAsyncReclamations");
    }
  }

  /** Bounded fair scan over unresolved FINISH only; advance before any network/disk IO. */
  DatacenterAsyncRetirementFinish nextReclamation(ReclamationCursor cursor, int limit,
      long maxBlockBytes, java.util.function.Predicate<String> ready) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (cursor == null || ready == null || limit < 1 || limit > 1024 || maxBlockBytes < 0
          || ns.isInSafeMode() || !sealed()) {
        throw new IOException("Invalid reclamation selection or inactive namespace");
      }
      int count = Math.min(limit, reclamationQueue.size());
      for (int scanned = 0; scanned < count; scanned++) {
        var entry = cursor.after == null ? reclamationQueue.firstEntry()
            : reclamationQueue.higherEntry(cursor.after);
        if (entry == null) {
          entry = reclamationQueue.firstEntry();
        }
        cursor.after = entry.getKey();
        var job = entry.getValue();
        long bytes = job.getRecovery().getOrigin().getReservation().getSource().getIdentity()
            .getBlock().getNumBytes();
        if ((maxBlockBytes == 0 || bytes <= maxBlockBytes) && ready.test(job.getOperationId())) {
          return job;
        }
      }
      return null;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "nextDatacenterAsyncReclamation");
    }
  }

  List<DatacenterAsyncRetirementReclaimed> reclaimedRetirements() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementReclaimed.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "reclaimedDatacenterAsyncRetirements");
    }
  }

  private DatacenterAsyncRetirementReclaimed committedReclamation(
      DatacenterAsyncRetirementFinish finish) throws IOException {
    requireCommittedGraph();
    if (finish == null) {
      throw new IOException("Missing reclamation FINISH");
    }
    var done = retirementReclaimed.get(finish.getOperationId());
    if (done != null && !Arrays.equals(done.getFinish().toBytes(), finish.toBytes())) {
      throw new IOException("Completed reclamation has another FINISH");
    }
    return done;
  }

  private org.apache.hadoop.hdfs.protocol.DatanodeInfo requireReclamationCommandCurrent(
      DatacenterAsyncRetirementFinish finish, DatacenterAsyncRetirementCommand command, long epoch)
      throws IOException {
    requireReclamationSource(finish);
    var scope = command.getTarget();
    var member = scope.getIntent().getMembers().get(0);
    var current = retirementStatusMember(finish.getRecovery().getOrigin(), epoch);
    if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()
        || scope.getIntent().getAuthorityEpoch() != epoch
        || !excessMemberIdentity(member).equals(excessMemberIdentity(current))
        || !scope.getObservation().equals(installedDatanodeObservation(
            member.getDatanodeUuid(), epoch))) {
      throw new IOException("Reclamation command epoch/boot/observation/topology changed");
    }
    return new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
        .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid()))
        .build();
  }

  /** Commit receipt27 as historical absence; never count it as a healthy DATA replica. */
  DatacenterAsyncRetirementReclaimed completeReclamation(DatacenterAsyncRetirementFinish finish,
      DatacenterAsyncRetirementCommand.Request request, byte[] receipt) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedReclamation(finish);
      if (done != null) {
        return done;
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "reclamationCompletionRetry");
    }
    var proposed = new DatacenterAsyncRetirementReclaimed(finish, request, receipt);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementReclaimed result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      var done = committedReclamation(finish);
      if (done != null) {
        result = done;
      } else {
        requireReclamationCommandCurrent(finish, request.getCommand(), epoch);
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        keys.verifyDatacenterAsyncProof(request.getGrant(),
            DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT)
            .requireRetirementReclamation(request.getCommand());
        keys.verifyDatacenterAsyncProof(receipt,
            DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIMED_RECEIPT)
            .requireRetirementReclamation(request.getCommand());
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementReclaimed(proposed), null, null);
        result = proposed;
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "completeDatacenterAsyncReclamation");
    }
    ns.getEditLog().logSync(); // Virtual barrier includes FSEditLogAsync queue completion.
    return result;
  }

  /** Explicit opt-in one-operation dispatcher. Automatic scheduling is separate. */
  DatacenterAsyncRetirementReclaimed dispatchReclamation(DatacenterAsyncRetirementFinish finish,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedReclamation(finish);
      if (done != null) {
        return done; // No RPC or proof renewal after committed completion.
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchDatacenterAsyncReclamationRetry");
    }
    if (!conf.getBoolean(DatacenterAsyncReclamationMonitor.DISPATCH_KEY, false)) {
      throw new IOException("NameNode retirement reclamation is disabled");
    }
    long deadline = org.apache.hadoop.util.Time.now() + 30000;
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var request = prepareReclamationCommand(finish, attestReclamationSurvivors(finish, conf));
    org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      target = requireReclamationCommandCurrent(finish, request.getCommand(),
          request.getCommand().getTarget().getIntent().getAuthorityEpoch());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchDatacenterAsyncReclamationTarget");
    }
    deadline = Math.min(deadline, verifiedRetirementExpiry(request.getGrant(),
        DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT));
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, conf, remainingDeliveryTime(deadline, expires), false)) {
      receipt = rpc.reclaimDatacenterAsyncRetirement(request.toBytes());
    }
    remainingDeliveryTime(deadline, expires); // Reject late responses before admitting27.
    return completeReclamation(finish, request, receipt);
  }

  DatacenterAsyncRetirementFinish finishRetirement(DatacenterAsyncRetirementRecovery recovery,
      DatacenterAsyncRetirementCommand.Request request, byte[] receipt) throws IOException {
    var proposed = new DatacenterAsyncRetirementFinish(recovery, request, receipt);
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedRetirementFinish(recovery);
      if (done != null) {
        return done; // Historical completion dominates late revisions; grants are not renewed.
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "retirementFinishRetry");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementFinish result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      var done = committedRetirementFinish(recovery);
      if (done != null) {
        result = done;
      } else {
        requireLiveRetirementRecovery(recovery, epoch);
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        var grant = keys.verifyDatacenterAsyncProof(request.getGrant(),
            DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
        grant.requireRetirementCommand(request.getCommand());
        var proof = keys.verifyDatacenterAsyncProof(proposed.getReceipt(),
            DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT);
        proof.requireRetirementCommand(request.getCommand());
        if (proof.getExpiresAt() > grant.getExpiresAt()) {
          throw new IOException("Finish receipt exceeds its verified parent window");
        }
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementFinish(proposed), null, null);
        result = proposed;
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "finishDatacenterAsyncRetirement");
    }
    ns.getEditLog().logSync();
    return result;
  }

  /** Explicit one-operation orchestration, not an automatic retirement producer. */
  DatacenterAsyncRetirementFinish dispatchAndFinishRetirement(
      DatacenterAsyncRetirementRecovery recovery, org.apache.hadoop.conf.Configuration conf)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedRetirementFinish(recovery);
      if (done != null) {
        return done;
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchRetirementFinishRetry");
    }
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var request = prepareRetirementRecoveryCommand(recovery);
    var scope = request.getCommand().getTarget();
    var member = scope.getIntent().getMembers().get(0);
    org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireLiveRetirementRecovery(recovery, scope.getIntent().getAuthorityEpoch());
      target = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid()))
          .build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchRetirementFinishTarget");
    }
    long remaining = Math.min(expires - org.apache.hadoop.util.Time.monotonicNow(),
        ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
            request.getGrant(), DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT)
            .getExpiresAt() - org.apache.hadoop.util.Time.now());
    if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Retirement completion budget exhausted");
    }
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, conf, (int) Math.min(remaining, 30000), false)) {
      receipt = rpc.quarantineDatacenterAsyncRetirement(request.toBytes());
    }
    if (org.apache.hadoop.util.Time.monotonicNow() >= expires
        || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Retirement completion response arrived too late");
    }
    return finishRetirement(recovery, request, receipt);
  }

  /** Volatile fair scan positions only; all job facts remain in the committed native graph. */
  static final class RetirementCursor {
    private String pendingAfter;
    private String recordAfter;
    private boolean pendingFirst = true;
  }

  private static final class RetirementWork {
    private final ExcessCandidate candidate;
    private final DatacenterAsyncRetirementReservation reservation;
    private final DatacenterAsyncRetirementAuthorization authorization;
    private final DatacenterAsyncRetirementAbortIntent abort;
    private RetirementWork(ExcessCandidate candidate,
        DatacenterAsyncRetirementReservation reservation,
        DatacenterAsyncRetirementAuthorization authorization,
        DatacenterAsyncRetirementAbortIntent abort) {
      this.candidate = candidate;
      this.reservation = reservation;
      this.authorization = authorization;
      this.abort = abort;
    }
  }

  private RetirementWork nextPendingRetirement(RetirementCursor cursor) {
    var entry = cursor.pendingAfter == null ? retirements.firstEntry()
        : retirements.higherEntry(cursor.pendingAfter);
    if (entry == null) {
      entry = retirements.firstEntry();
    }
    if (entry == null) {
      return null;
    }
    cursor.pendingAfter = entry.getKey(); // Advance BEFORE IO, including failures.
    return new RetirementWork(null, entry.getValue(),
        retirementAuthorizations.get(entry.getKey()), retirementAbortIntents.get(entry.getKey()));
  }

  private RetirementWork nextRetirementCandidate(RetirementCursor cursor, int scanLimit)
      throws IOException {
    int count = Math.min(scanLimit, graph.size());
    for (int i = 0; i < count; i++) {
      var entry = cursor.recordAfter == null ? graph.firstEntry()
          : graph.higherEntry(cursor.recordAfter);
      if (entry == null) {
        entry = graph.firstEntry();
      }
      cursor.recordAfter = entry.getKey();
      var record = entry.getValue().record();
      if (record == null || record.isCancelled()) {
        continue;
      }
      var id = record.getIdentity();
      var candidate = planExcessCandidateUnderLock(id.getFileId(), id.getBlock(), null);
      if (candidate != null) {
        return new RetirementWork(candidate, null, null, null);
      }
    }
    return null;
  }

  /** One bounded job selection; no network wait under GLOBAL and no in-memory authority queue. */
  boolean runRetirementPass(RetirementCursor cursor, int scanLimit,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    if (cursor == null || scanLimit <= 0 || scanLimit > 1024) {
      throw new IOException("Invalid retirement cursor/scan limit");
    }
    ns.checkOperation(OperationCategory.WRITE);
    RetirementWork work;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      if (!sealed() || ns.isInSafeMode()) {
        return false;
      }
      boolean pendingFirst = cursor.pendingFirst;
      cursor.pendingFirst = !pendingFirst;
      work = pendingFirst ? nextPendingRetirement(cursor)
          : nextRetirementCandidate(cursor, scanLimit);
      if (work == null) {
        work = pendingFirst ? nextRetirementCandidate(cursor, scanLimit)
            : nextPendingRetirement(cursor);
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "selectAutomaticRetirement");
    }
    if (work == null || Thread.currentThread().isInterrupted()) {
      return false;
    }
    if (work.candidate != null) {
      prepareRetirement(work.candidate);
      return true;
    }
    if (work.authorization == null) {
      if (discardObsoleteRetirement(work.reservation)) {
        return true;
      }
      authorizeRetirement(work.reservation, attestRetirement(work.reservation, conf), new byte[32]);
      return true;
    }
    var origin = work.authorization;
    if (work.abort != null) {
      try {
        var intent = prepareRetirementAbort(origin, work.abort.digest());
        dispatchAndAbortRetirement(intent, conf);
        return true; // Denial does not depend on DATA health or survivor availability.
      } catch (IOException unavailable) {
        if (Thread.currentThread().isInterrupted()) {
          throw unavailable;
        }
        var observed = retirementStatus(origin, conf);
        if (observed.getStatus().getPhase() == org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncRetirementStatus.Phase.PUBLISHED) {
          throw unavailable;
        }
        // Marker-first may proceed only through fresh status23/survivor19 below.
      }
    }
    var status = retirementStatus(origin, conf);
    if (status.getStatus().getPhase() != org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncRetirementStatus.Phase.PUBLISHED) {
      var id = work.reservation.getSource().getIdentity();
      DatacenterAsyncRetirementRecovery previous;
      ns.readLock(RwLockMode.GLOBAL);
      try {
        requireCommittedGraph();
        previous = retirementRecoveries.get(retirementKey(id.getFileId(), id.getBlock()));
      } finally {
        ns.readUnlock(RwLockMode.GLOBAL, "automaticRetirementRecoveryHead");
      }
      var recovery = authorizeRetirementRecovery(origin, status,
          attestRetirementSurvivors(work.reservation, conf),
          previous == null ? origin.digest() : previous.digest());
      dispatchAndFinishRetirement(recovery, conf);
    } else {
      var refreshed = authorizeRetirement(work.reservation,
          attestRetirement(work.reservation, conf), origin.digest());
      dispatchAuthorizedRetirement(refreshed, conf);
    }
    return true;
  }

  /** Physical quarantine only; terminal FINISH still requires recovery admission and sync. */
  private void dispatchAuthorizedRetirement(DatacenterAsyncRetirementAuthorization origin,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var request = prepareRetirementCommand(origin);
    String uuid = request.getCommand().getTarget().getIntent().getMembers().get(0)
        .getDatanodeUuid();
    org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireLiveRetirementAuthorization(origin);
      target = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(uuid)).build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "automaticQuarantineTarget");
    }
    long remaining = Math.min(expires - org.apache.hadoop.util.Time.monotonicNow(),
        verifiedRetirementExpiry(request.getGrant(), DatacenterAsyncProof.Purpose
            .RETIREMENT_QUARANTINE_GRANT) - org.apache.hadoop.util.Time.now());
    if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Automatic quarantine budget exhausted");
    }
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, conf, (int) Math.min(remaining, 30000), false)) {
      receipt = rpc.quarantineDatacenterAsyncRetirement(request.toBytes());
    }
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireLiveRetirementAuthorization(origin);
      if (org.apache.hadoop.util.Time.monotonicNow() >= expires
          || Thread.currentThread().isInterrupted()) {
        throw new java.io.InterruptedIOException("Automatic quarantine response arrived late");
      }
      var proof = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          receipt, DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT);
      proof.requireRetirementCommand(request.getCommand());
      var parent = ns.getBlockManager().getBlockTokenSecretManager().verifyDatacenterAsyncProof(
          request.getGrant(), DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
      if (proof.getExpiresAt() > parent.getExpiresAt()
          || DatacenterAsyncProof.fromBytes(receipt).getKeyId()
              != DatacenterAsyncProof.fromBytes(request.getGrant()).getKeyId()) {
        throw new IOException("Automatic quarantine receipt exceeds verified issuer/window");
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "verifyAutomaticQuarantine");
    }
  }

  List<DatacenterAsyncRetirementAbortIntent> retirementAbortIntents() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementAbortIntents.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getRetirementAbortIntents");
    }
  }

  List<DatacenterAsyncRetirementAbort> retirementAborts() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(retirementAborts.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "getRetirementAborts");
    }
  }

  private void requireLiveAbortIntent(DatacenterAsyncRetirementAbortIntent value, long epoch)
      throws IOException {
    requireCommittedGraph();
    requireAbortSource(value);
    var id = value.getOrigin().getReservation().getSource().getIdentity();
    var current = retirementAbortIntents.get(retirementKey(id.getFileId(), id.getBlock()));
    var target = value.getTarget();
    var member = retirementStatusMember(value.getOrigin(), epoch);
    if (current == null || !Arrays.equals(current.toBytes(), value.toBytes())
        || epoch != ns.getEditLog().getActiveQJMWriterEpoch() || value.getEpoch() != epoch
        || !excessMemberIdentity(member).equals(excessMemberIdentity(
            target.getIntent().getMembers().get(0)))
        || !target.getObservation().equals(installedDatanodeObservation(
            member.getDatanodeUuid(), epoch))) {
      throw new IOException("Abort intent head/epoch/native lifecycle changed");
    }
  }

  /** Cancellation is availability-neutral; historical survivor proofs need not be renewed. */
  DatacenterAsyncRetirementAbortIntent prepareRetirementAbort(
      DatacenterAsyncRetirementAuthorization origin, byte[] expectedPredecessor)
      throws IOException {
    if (expectedPredecessor == null || expectedPredecessor.length != 32) {
      throw new IOException("Abort intent requires an explicit predecessor digest");
    }
    byte[] expected = expectedPredecessor.clone();
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementAbortIntent result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      requireRetirementStatusDecision(origin);
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch()) {
        throw new IOException("Abort intent writer epoch changed");
      }
      var id = origin.getReservation().getSource().getIdentity();
      String slot = retirementKey(id.getFileId(), id.getBlock());
      if (retirementRecoveries.containsKey(slot)) {
        throw new IOException("Marked quarantine recovery cannot be cancelled");
      }
      var previous = retirementAbortIntents.get(slot);
      var member = retirementStatusMember(origin, epoch);
      String observation = installedDatanodeObservation(member.getDatanodeUuid(), epoch);
      if (previous != null && previous.getEpoch() == epoch
          && excessMemberIdentity(member).equals(excessMemberIdentity(
              previous.getTarget().getIntent().getMembers().get(0)))
          && observation.equals(previous.getTarget().getObservation())) {
        if (!Arrays.equals(expected, previous.digest())
            && !Arrays.equals(expected, previous.getPredecessor())) {
          throw new IOException("Abort intent retry predecessor changed");
        }
        result = previous;
      } else {
        byte[] predecessor = previous == null ? origin.digest() : previous.digest();
        if (!Arrays.equals(expected, predecessor)
            || (previous != null && previous.getRevision() == Long.MAX_VALUE)) {
          throw new IOException("Abort intent CAS changed or revision exhausted");
        }
        var source = origin.getReservation().getSource();
        var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
            .create(id.getFileId(), id.getBlock(), epoch, origin.getReservation().getOperationId(),
                java.util.UUID.randomUUID().toString(), source.getReservation().getPipelineIntent()
                    .getContractDigest(), source.getReplication(), java.util.List.of(member),
                source.getReservation().getPipelineIntent().getChecksum());
        var target = new org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncRetirementInspection(intent, id.getChecksumDigest(), observation);
        result = new DatacenterAsyncRetirementAbortIntent(origin,
            previous == null ? 1 : previous.getRevision() + 1, predecessor, target);
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementAbortIntent(result,
            previous != null), null, null);
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "prepareRetirementAbort");
    }
    ns.getEditLog().logSync();
    return result;
  }

  DatacenterAsyncRetirementCommand.Request prepareRetirementCancellationCommand(
      DatacenterAsyncRetirementAbortIntent value) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph(); // Never wait on a quorum probe for a still-queued intent.
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "abortGrantPreflight");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireLiveAbortIntent(value, epoch);
      var command = value.command();
      return new DatacenterAsyncRetirementCommand.Request(command,
          ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
              DatacenterAsyncProof.retirementCancelGrant(command),
              org.apache.hadoop.util.Time.now() + 30000));
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareRetirementCancellationCommand");
    }
  }

  private DatacenterAsyncRetirementAbort committedRetirementAbort(
      DatacenterAsyncRetirementAbortIntent intent) throws IOException {
    requireCommittedGraph();
    var origin = intent.getOrigin();
    var done = retirementAborts.get(origin.getReservation().getOperationId());
    if (done != null && !Arrays.equals(done.getIntent().getOrigin().toBytes(), origin.toBytes())) {
      throw new IOException("Aborted operation has another frozen base");
    }
    return done;
  }

  DatacenterAsyncRetirementAbort abortRetirement(DatacenterAsyncRetirementAbortIntent intent,
      DatacenterAsyncRetirementCommand.Request request, byte[] receipt) throws IOException {
    var proposed = new DatacenterAsyncRetirementAbort(intent, request, receipt);
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedRetirementAbort(intent);
      if (done != null) {
        return done;
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "abortRetryPreflight");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    DatacenterAsyncRetirementAbort result;
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      var done = committedRetirementAbort(intent);
      if (done == null) {
        requireLiveAbortIntent(intent, epoch);
        var keys = ns.getBlockManager().getBlockTokenSecretManager();
        var grant = keys.verifyDatacenterAsyncProof(request.getGrant(),
            DatacenterAsyncProof.Purpose.RETIREMENT_CANCEL_GRANT);
        grant.requireRetirementCancellation(request.getCommand());
        var proof = keys.verifyDatacenterAsyncProof(proposed.getReceipt(),
            DatacenterAsyncProof.Purpose.RETIREMENT_CANCELLED_RECEIPT);
        proof.requireRetirementCancellation(request.getCommand());
        if (proof.getExpiresAt() > grant.getExpiresAt()) {
          throw new IOException("Abort receipt exceeds its verified grant window");
        }
        appendUnderWriteLock(DatacenterAsyncEditLogOp.retirementAbort(proposed), null, null);
        result = proposed;
      } else {
        result = done;
      }
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "abortRetirement");
    }
    ns.getEditLog().logSync();
    return result;
  }

  /** One explicit operation; no automatic abort producer or TTL release. */
  DatacenterAsyncRetirementAbort dispatchAndAbortRetirement(
      DatacenterAsyncRetirementAbortIntent intent, org.apache.hadoop.conf.Configuration conf)
      throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      var done = committedRetirementAbort(intent);
      if (done != null) {
        return done;
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchAbortRetry");
    }
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    var request = prepareRetirementCancellationCommand(intent);
    var member = intent.getTarget().getIntent().getMembers().get(0);
    org.apache.hadoop.hdfs.protocol.DatanodeInfo target;
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireLiveAbortIntent(intent, intent.getEpoch());
      target = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder()
          .setFrom(ns.getBlockManager().getDatanodeManager().getDatanode(member.getDatanodeUuid()))
          .build();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "dispatchAbortTarget");
    }
    long remaining = Math.min(expires - org.apache.hadoop.util.Time.monotonicNow(),
        verifiedRetirementExpiry(request.getGrant(), DatacenterAsyncProof.Purpose
            .RETIREMENT_CANCEL_GRANT) - org.apache.hadoop.util.Time.now());
    if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Retirement cancellation budget exhausted");
    }
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        target, conf, (int) Math.min(remaining, 30000), false)) {
      receipt = rpc.cancelDatacenterAsyncRetirement(request.toBytes());
    }
    if (org.apache.hadoop.util.Time.monotonicNow() >= expires
        || Thread.currentThread().isInterrupted()) {
      throw new java.io.InterruptedIOException("Cancellation response arrived too late");
    }
    return abortRetirement(intent, request, receipt);
  }

  /** Raw timestamps do not include the receiver's key/skew conservative cutoff. */
  private long verifiedRetirementExpiry(byte[] receipt, DatacenterAsyncProof.Purpose purpose)
      throws IOException {
    return ns.getBlockManager().getBlockTokenSecretManager()
        .verifyDatacenterAsyncProof(receipt, purpose).getExpiresAt();
  }

  /** Prepared capability only: no transport dispatch or native mover is enabled here. */
  DatacenterAsyncRetirementCommand.Request prepareRetirementCommand(
      DatacenterAsyncRetirementAuthorization value) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      if (epoch != ns.getEditLog().getActiveQJMWriterEpoch() || epoch != value.getEpoch()) {
        throw new IOException("Retirement command writer epoch changed");
      }
      requireLiveRetirementAuthorization(value);
      var command = new DatacenterAsyncRetirementCommand(value.getInspections().get(0),
          value.digest(), value.getRevision(), value.getTargetFingerprint());
      long expiry = org.apache.hadoop.util.Time.now() + 30000;
      for (byte[] receipt : value.getReceipts()) {
        expiry = Math.min(expiry, verifiedRetirementExpiry(receipt,
            DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT));
      }
      byte[] grant = ns.getBlockManager().getBlockTokenSecretManager()
          .generateDatacenterAsyncProof(DatacenterAsyncProof.retirementQuarantineGrant(command),
              expiry);
      return new DatacenterAsyncRetirementCommand.Request(command, grant);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "prepareDatacenterAsyncRetirementCommand");
    }
  }

  /** Optimistic holder facts suppress duplicate work; never used for reads/backlog credit. */
  private List<org.apache.hadoop.hdfs.protocol.DatanodeInfo> repairProjection(
      DatacenterAsyncBlockRecord record) throws IOException {
    var bm = ns.getBlockManager();
    var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
    var facts = new ArrayList<>(value.getLocalList());
    facts.addAll(value.getDeliveredList());
    var holders = new TreeMap<String, org.apache.hadoop.hdfs.protocol.DatanodeInfo>();
    for (var fact : facts) {
      var node = bm.getDatacenterAsyncPlanningNode(record.getIdentity(), fact.getDatanodeUuid(),
          fact.getStorageId(), ns.getEditLog().getActiveQJMWriterEpoch());
      if (node != null) {
        holders.put(node.getDatanodeUuid(), node);
      }
    }
    var stored = bm.getStoredBlock(record.getIdentity().getBlock().getLocalBlock());
    if (stored != null) {
      for (var volume : bm.getStorages(stored)) {
        var node = volume.getDatanodeDescriptor();
        if (bm.getDatacenterAsyncReplicaLocation(record.getIdentity(), node.getDatanodeUuid(),
            volume.getStorageID()) != null) {
          holders.put(node.getDatanodeUuid(), node);
        }
      }
    }
    return new ArrayList<>(holders.values());
  }

  private boolean usefulPrimaryRepair(DatacenterAsyncBlockRecord record,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member target)
      throws IOException {
    if (isRetiredReplica(record.getIdentity().getBlock(), target.getDatanodeUuid())) {
      return false;
    }
    if (!record.getContract().getPrimaryDatacenter().equals(target.getDatacenter())) {
      return false;
    }
    var original = record.getReservation().getPipelineIntent().getMembers();
    if (original.stream().anyMatch(m -> m.getDatanodeUuid().equals(target.getDatanodeUuid())
        && m.getBootId().equals(target.getBootId()))) {
      return false;
    }
    var pending = deliveries.get(key(record.getIdentity().getFileId(),
        record.getIdentity().getBlock()) + ":" + target.getDatacenter());
    if (pending != null) {
      var member = pending.getTargetIntent().getMembers().get(0);
      if (member.getDatanodeUuid().equals(target.getDatanodeUuid())
          && member.getStorageId().equals(target.getStorageId())) {
        return true;
      }
      if (ns.getBlockManager().getDatacenterAsyncPlanningNode(record.getIdentity(),
          member.getDatanodeUuid(), member.getStorageId(),
          ns.getEditLog().getActiveQJMWriterEpoch()) != null) {
        return false; // Retain a viable prepared target rather than create duplicate work.
      }
    }
    var bm = ns.getBlockManager();
    boolean sourceAvailable = false;
    for (var member : original) {
      sourceAvailable |= bm.getDatacenterAsyncPlanningNode(record.getIdentity(),
          member.getDatanodeUuid(), member.getStorageId(),
          ns.getEditLog().getActiveQJMWriterEpoch()) != null;
    }
    if (!sourceAvailable && importedSourceMember(record, null) == null) {
      return false;
    }
    return improvesReplicaDeficit(record, repairProjection(record), target);
  }

  private boolean usefulPlacementRepair(DatacenterAsyncBlockRecord record, Member target)
      throws IOException {
    if (record.getContract().getPrimaryDatacenter().equals(target.getDatacenter())) {
      return usefulPrimaryRepair(record, target);
    }
    return improvesReplicaDeficit(record, repairProjection(record), target);
  }

  private boolean improvesReplicaDeficit(DatacenterAsyncBlockRecord record,
      List<DatanodeInfo> current, Member target) throws IOException {
    if (current.isEmpty() || current.stream().anyMatch(node ->
        node.getDatanodeUuid().equals(target.getDatanodeUuid()))) {
      return false;
    }
    var bm = ns.getBlockManager();
    var node = bm.getDatanodeManager().getDatanode(target.getDatanodeUuid());
    if (node == null) {
      return false;
    }
    var policy = (BlockPlacementPolicyDatacenter) bm.getBlockPlacementPolicy();
    var contract = record.getContract();
    int rf = record.getReplication();
    int before = policy.verifyAsyncBlockPlacement(contract, current.toArray(new DatanodeInfo[0]),
        rf).getAdditionalReplicasRequired();
    if (before == 0) {
      return false;
    }
    var projected = new ArrayList<>(current);
    projected.add(node);
    return policy.verifyAsyncBlockPlacement(contract, projected.toArray(new DatanodeInfo[0]), rf)
        .getAdditionalReplicasRequired() < before;
  }

  private org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      primaryRepairTarget(DatacenterAsyncBlockRecord record,
      List<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor> nodes)
      throws IOException {
    var policy = (org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter)
        ns.getBlockManager().getBlockPlacementPolicy();
    var ordered = new ArrayList<>(nodes);
    var pending = deliveries.get(key(record.getIdentity().getFileId(),
        record.getIdentity().getBlock()) + ":" + record.getContract().getPrimaryDatacenter());
    if (pending != null) {
      String preferred = pending.getTargetIntent().getMembers().get(0).getDatanodeUuid();
      ordered.sort(java.util.Comparator.comparingInt(n -> preferred.equals(n.getDatanodeUuid())
          ? 0 : 1));
    }
    for (var node : ordered) {
      for (var volume : node.getStorageInfos()) {
        if (volume.areBlockContentsStale() || volume.getBlockReportCount() == 0) {
          continue;
        }
        try {
          var member = policy.asyncCopyTarget(record.getContract(), volume,
              installedFreshWriterBoot(node.getDatanodeUuid(),
                  ns.getEditLog().getActiveQJMWriterEpoch()));
          if (usefulPrimaryRepair(record, member)) {
            return member;
          }
        } catch (IOException unavailable) {
          // No authority/copy inferred from an unavailable target or observation.
        }
      }
    }
    return null;
  }

  private String deliveryCursor;
  private static final int MAX_REPAIR_HINTS = 1024;
  // Derived scheduling state, synchronized on repairHints under the namespace lock.
  private final java.util.LinkedHashSet<String> repairHints = new java.util.LinkedHashSet<>();
  private final java.util.NavigableSet<String> sealedDeliveryWork = new java.util.TreeSet<>();
  private final java.util.concurrent.atomic.AtomicLong deliveryInventoryRevision =
      new java.util.concurrent.atomic.AtomicLong();
  private long scannedDeliveryEpoch;
  private long scannedDeliveryInventory = -1;
  private boolean scanningDeliveryInventory;
  private String deliveryInventoryCursor;
  private boolean preferInventoryScan = true;
  private boolean preferRepairHint = true;

  // A block report may enqueue a repair under the BM lock. Resolve the graph under GLOBAL
  // when the scheduler consumes the hint.
  void prioritizeRepair(long fileId, ExtendedBlock block) throws IOException {
    assert ns.hasWriteLock(RwLockMode.BM);
    String slot = key(fileId, block);
    synchronized (repairHints) {
      if (repairHints.size() < MAX_REPAIR_HINTS) {
        repairHints.add(slot);
      }
    }
  }

  private String pollRepairHint() {
    synchronized (repairHints) {
      if (repairHints.isEmpty()) {
        return null;
      }
      boolean useHint = preferRepairHint;
      preferRepairHint = !preferRepairHint;
      if (!useHint) {
        return null;
      }
      var first = repairHints.iterator();
      String slot = first.next();
      first.remove();
      if (repairHints.isEmpty()) {
        preferRepairHint = true;
      }
      return slot;
    }
  }

  private String nextScheduledSeal(long epoch) {
    synchronized (repairHints) {
      long revision = deliveryInventoryRevision.get();
      if (epoch != scannedDeliveryEpoch
          || (!scanningDeliveryInventory && revision != scannedDeliveryInventory)) {
        scannedDeliveryEpoch = epoch;
        scannedDeliveryInventory = revision;
        scanningDeliveryInventory = true;
        deliveryInventoryCursor = null;
      }
      if (scanningDeliveryInventory && (preferInventoryScan || sealedDeliveryWork.isEmpty())) {
        preferInventoryScan = false;
        var entry = deliveryInventoryCursor == null ? graph.firstEntry()
            : graph.higherEntry(deliveryInventoryCursor);
        if (entry != null) {
          deliveryInventoryCursor = entry.getKey();
          if (entry.getValue().record() != null) {
            sealedDeliveryWork.add(deliveryInventoryCursor);
          }
          return deliveryInventoryCursor;
        }
        scanningDeliveryInventory = false;
      }
      preferInventoryScan = true;
      if (sealedDeliveryWork.isEmpty()) {
        return null;
      }
      String next = deliveryCursor == null ? null : sealedDeliveryWork.higher(deliveryCursor);
      deliveryCursor = next == null ? sealedDeliveryWork.first() : next;
      return deliveryCursor;
    }
  }

  private void forgetSealedDeliveryWork(String slot) {
    synchronized (repairHints) {
      sealedDeliveryWork.remove(slot);
      repairHints.remove(slot);
      if (repairHints.isEmpty()) {
        preferRepairHint = true;
      }
    }
  }

  private void trackSealedDeliveryWork(String slot) {
    synchronized (repairHints) {
      sealedDeliveryWork.add(slot);
    }
  }

  private boolean canHandOffSealedRepair(String slot, DatacenterAsyncBlockRecord record,
      FsImageProto.DatacenterAsyncBlockRecordProto value, long epoch) throws IOException {
    var bm = ns.getBlockManager();
    if (!deliveries.subMap(slot + ":", slot + ";").isEmpty()
        || record.copiesRequired(bm::getDatacenterAsyncReplicaLocation) != 0) {
      return false;
    }
    var confirmed = new java.util.HashSet<String>();
    for (var copy : value.getDeliveredList()) {
      String uuid = copy.getDatanodeUuid();
      String storage = copy.getStorageId();
      var location = bm.getDatacenterAsyncReplicaLocation(record.getIdentity(), uuid, storage);
      if (copy.getGrantEpoch() != epoch || location == null
          || !copy.getDatacenter().equals(location.getDatacenter())) {
        continue;
      }
      try {
        if (installedDatanodeObservation(uuid, epoch).equals(acceptedDeliveryObservations.get(
            slot + ":" + copy.getDatacenter() + ":" + uuid + ":" + storage))) {
          confirmed.add(copy.getDatacenter());
        }
      } catch (IOException unavailable) {
        // The next installation or reconstruction event can make the copy eligible again.
      }
    }
    return confirmed.containsAll(record.getContract().getRemoteDatacenters());
  }

  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt nextSealedDelivery()
      throws IOException {
    return nextSealedDelivery(Integer.MAX_VALUE, (slot, bytes) -> true);
  }

  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt nextSealedDelivery(
      int scanLimit, java.util.function.BiPredicate<String, Long> ready) throws IOException {
    if (scanLimit <= 0 || ready == null) {
      throw new IOException("Invalid sealed delivery scan policy");
    }
    long file = 0;
    ExtendedBlock block = null;
    String target = null;
    String storage = null;
    boolean placementRepair = false;
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      if (!sealed() || ns.isInSafeMode()) {
        return null;
      }
      var policy = ns.getBlockManager().getBlockPlacementPolicy();
      if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
          .BlockPlacementPolicyDatacenter)) {
        return null;
      }
      List<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor> nodes = null;
      String hint = pollRepairHint();
      long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
      var visited = new java.util.HashSet<String>();
      for (int count = 0; count < Math.min(scanLimit, graph.size()); count++) {
        String key = count == 0 && hint != null ? hint : nextScheduledSeal(epoch);
        if (key == null) {
          break;
        }
        var candidate = graph.get(key);
        if (candidate == null || !visited.add(key)) {
          continue;
        }
        var record = candidate.record();
        if (record == null || record.isCancelled() || record.getReservation() == null
            || record.getReservation().getPipelineIntent() == null) {
          forgetSealedDeliveryWork(key);
          continue;
        }
        if (retirements.containsKey(retirementKey(record.getIdentity().getFileId(),
            record.getIdentity().getBlock()))) {
          continue;
        }
        var value = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
        if (canHandOffSealedRepair(key, record, value, epoch)) {
          forgetSealedDeliveryWork(key);
          continue;
        }
        trackSealedDeliveryWork(key);
        if (nodes == null) {
          nodes = ns.getBlockManager().getDatanodeManager().getDatanodeListForReport(
              org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType.LIVE);
        }
        String primarySlot = key + ":" + record.getContract().getPrimaryDatacenter();
        var repair = mayAdmitDelivery(primarySlot, false)
            && ready.test(primarySlot, record.getIdentity().getBlock().getNumBytes())
            ? primaryRepairTarget(record, nodes) : null;
        if (repair != null) {
          file = record.getIdentity().getFileId();
          block = record.getIdentity().getBlock();
          target = repair.getDatanodeUuid();
          storage = repair.getStorageId();
          placementRepair = true;
          break;
        }
        for (String site : record.getContract().getRemoteDatacenters()) {
          String slot = key + ":" + site;
          if (!mayAdmitDelivery(slot, false)
              || !ready.test(slot, record.getIdentity().getBlock().getNumBytes())) {
            continue;
          }
          var member = remoteDeliveryTarget(record, value, site, slot, nodes);
          if (member != null) {
            file = record.getIdentity().getFileId();
            block = record.getIdentity().getBlock();
            target = member.getDatanodeUuid();
            storage = member.getStorageId();
            break;
          }
        }
        if (target == null) {
          var additional = additionalRemoteRepairTarget(record, key, nodes, epoch, ready);
          if (additional != null) {
            file = record.getIdentity().getFileId();
            block = record.getIdentity().getBlock();
            target = additional.getDatanodeUuid();
            storage = additional.getStorageId();
            placementRepair = true;
          }
        }
        if (target != null) {
          break;
        }
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "selectDatacenterAsyncDelivery");
    }
    return target == null ? null : prepareDelivery(file, block, target, storage, false,
        placementRepair);
  }

  private Member additionalRemoteRepairTarget(DatacenterAsyncBlockRecord record, String key,
      List<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor> nodes, long epoch,
      java.util.function.BiPredicate<String, Long> ready) throws IOException {
    var contract = record.getContract();
    if (record.getReplication()
        <= contract.getLocalMinimum() + contract.getRemoteDatacenters().size()) {
      return null;
    }
    var projected = repairProjection(record);
    if (projected.size() >= record.getReplication()) {
      return null;
    }
    for (String site : contract.getRemoteDatacenters()) {
      String slot = key + ":" + site;
      if (!mayAdmitDelivery(slot, false)
          || !ready.test(slot, record.getIdentity().getBlock().getNumBytes())) {
        continue;
      }
      var pending = deliveries.get(slot);
      if (pending != null) {
        var proposed = pending.getTargetIntent().getMembers().get(0);
        var node = ns.getBlockManager().getDatanodeManager()
            .getDatanode(proposed.getDatanodeUuid());
        var member = node == null ? null : eligibleRemoteTarget(record, site,
            node.getStorageInfo(proposed.getStorageId()), epoch);
        if (member != null) {
          if (improvesReplicaDeficit(record, projected, member)) {
            return member;
          }
          continue;
        }
      }
      for (var node : nodes) {
        for (var storage : node.getStorageInfos()) {
          var member = eligibleRemoteTarget(record, site, storage, epoch);
          if (member != null && improvesReplicaDeficit(record, projected, member)) {
            return member;
          }
        }
      }
    }
    return null;
  }

  private Member remoteDeliveryTarget(DatacenterAsyncBlockRecord record,
      FsImageProto.DatacenterAsyncBlockRecordProto value, String site, String slot,
      List<org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor> nodes)
      throws IOException {
    long epoch = ns.getEditLog().getActiveQJMWriterEpoch();
    var bm = ns.getBlockManager();
    Member credited = null;
    for (var copy : value.getDeliveredList()) {
      if (!site.equals(copy.getDatacenter())) {
        continue;
      }
      String uuid = copy.getDatanodeUuid();
      String storage = copy.getStorageId();
      if (bm.getDatacenterAsyncPlanningNode(record.getIdentity(), uuid, storage, epoch) == null) {
        continue;
      }
      var node = bm.getDatanodeManager().getDatanode(uuid);
      var member = node == null ? null
          : eligibleRemoteTarget(record, site, node.getStorageInfo(storage), epoch);
      if (member == null) {
        continue;
      }
      if (copy.getGrantEpoch() == epoch) {
        try {
          if (installedDatanodeObservation(uuid, epoch)
              .equals(acceptedDeliveryObservations.get(slot + ":" + uuid + ":" + storage))) {
            return null;
          }
        } catch (IOException notInstalled) {
          continue;
        }
      }
      if (credited == null) {
        credited = member;
      }
    }

    var pending = deliveries.get(slot);
    if (pending != null) {
      var proposed = pending.getTargetIntent().getMembers().get(0);
      var node = bm.getDatanodeManager().getDatanode(proposed.getDatanodeUuid());
      var member = node == null ? null : eligibleRemoteTarget(record, site,
          node.getStorageInfo(proposed.getStorageId()), epoch);
      if (member != null) {
        return member;
      }
    }
    if (credited != null) {
      return credited;
    }
    for (var node : nodes) {
      for (var volume : node.getStorageInfos()) {
        var member = eligibleRemoteTarget(record, site, volume, epoch);
        if (member != null) {
          return member;
        }
      }
    }
    return null;
  }

  private Member eligibleRemoteTarget(DatacenterAsyncBlockRecord record, String site,
      DatanodeStorageInfo storage, long epoch) {
    if (storage == null) {
      return null;
    }
    var uuid = storage.getDatanodeDescriptor().getDatanodeUuid();
    if (isRetiredReplica(record.getIdentity().getBlock(), uuid)) {
      return null;
    }
    try {
      var policy = (BlockPlacementPolicyDatacenter) ns.getBlockManager().getBlockPlacementPolicy();
      var member = policy.asyncDeliveryTarget(record.getContract(), storage,
          installedFreshWriterBoot(uuid, epoch));
      return site.equals(member.getDatacenter()) ? member : null;
    } catch (IOException unavailable) {
      return null;
    }
  }

  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt nextPrefixDelivery()
      throws IOException {
    return nextPrefixDelivery(Integer.MAX_VALUE, (slot, bytes) -> true);
  }

  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt nextPrefixDelivery(
      int scanLimit, java.util.function.BiPredicate<String, Long> ready) throws IOException {
    if (scanLimit <= 0 || ready == null) {
      throw new IOException("Invalid prefix delivery scan policy");
    }
    long file = 0;
    ExtendedBlock block = null;
    String target = null;
    String storage = null;
    ns.checkOperation(OperationCategory.WRITE);
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      if (!sealed() || ns.isInSafeMode()) {
        return null;
      }
      var policy = ns.getBlockManager().getBlockPlacementPolicy();
      if (!(policy instanceof org.apache.hadoop.hdfs.server.blockmanagement
          .BlockPlacementPolicyDatacenter)) {
        return null;
      }
      var manager = ns.getBlockManager().getDatanodeManager();
      var nodes = manager.getDatanodeListForReport(
          org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType.LIVE);
      for (int count = 0; count < Math.min(scanLimit, graph.size()); count++) {
        var entry = prefixDeliveryCursor == null ? graph.firstEntry()
            : graph.higherEntry(prefixDeliveryCursor);
        if (entry == null) {
          entry = graph.firstEntry();
        }
        prefixDeliveryCursor = entry.getKey();
        var prefix = entry.getValue().prefix();
        if (prefix == null || prefix.isAdoptionPrefix()) {
          continue;
        }
        var allocation = prefix.getReservation();
        var version = allocation.getAllocatedBlock();
        version.setNumBytes(prefix.toProto().getVisibleLength());
        for (String site : allocation.getContract().getRemoteDatacenters()) {
          if (deliveredPrefixLength(allocation.getFileId(), version, site)
              >= version.getNumBytes()) {
            continue;
          }
          String slot = key(allocation.getFileId(), version) + ":" + site;
          if (!mayAdmitDelivery(slot, true) || !ready.test(slot, version.getNumBytes())) {
            continue;
          }
          var pending = deliveries.get(slot);
          var ordered = new ArrayList<>(nodes);
          if (pending != null) {
            String preferred = pending.getTargetIntent().getMembers().get(0).getDatanodeUuid();
            ordered.sort(java.util.Comparator.comparingInt(d ->
                preferred.equals(d.getDatanodeUuid()) ? 0 : 1));
          }
          for (var dn : ordered) {
            if (isRetiredReplica(version, dn.getDatanodeUuid())) {
              continue;
            }
            for (var volume : dn.getStorageInfos()) {
              try {
                var member = ((org.apache.hadoop.hdfs.server.blockmanagement
                    .BlockPlacementPolicyDatacenter) policy).asyncDeliveryTarget(
                        allocation.getContract(), volume, installedFreshWriterBoot(
                            dn.getDatanodeUuid(), ns.getEditLog().getActiveQJMWriterEpoch()));
                if (!site.equals(member.getDatacenter())) {
                  continue;
                }
                file = allocation.getFileId();
                block = version;
                target = member.getDatanodeUuid();
                storage = member.getStorageId();
                break;
              } catch (IOException unavailable) {
                // No authority is inferred from a planned or historical target.
              }
            }
            if (target != null) {
              break;
            }
          }
          if (target != null) {
            break;
          }
        }
        if (target != null) {
          break;
        }
      }
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "selectDatacenterAsyncPrefixDelivery");
    }
    return target == null ? null : prepareGrowingDelivery(file, block, target, storage);
  }

  private String prefixDeliveryCursor;

  List<DatacenterAsyncPrefixDelivery>
      prefixDeliveryStates() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return new ArrayList<>(prefixDeliveries.values());
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "historicalDatacenterAsyncPrefixDeliveries");
    }
  }

  void clearForImageLoad() {
    graph.clear();
    blockReleases.clear();
    blockReleaseJobs.clear();
    deliveryCursor = null;
    synchronized (repairHints) {
      repairHints.clear();
      sealedDeliveryWork.clear();
      scannedDeliveryInventory = -1;
      scanningDeliveryInventory = false;
      preferRepairHint = true;
    }
    prefixDeliveryCursor = null;
    deliveries.clear();
    prefixDeliveries.clear();
    openPrefixCredits = 0;
    acceptedDeliveryObservations.clear();
    retirements.clear();
    retirementAuthorizations.clear();
    retirementRecoveries.clear();
    retirementFinishes.clear();
    retirementReclaimed.clear();
    reclamationQueue.clear();
    pendingReclamationsByBlock.clear();
    retirementAbortIntents.clear();
    retirementAborts.clear();
    retiredReplicaIndex.clear();
    writerRecoveries.clear();
    writerBarriers.clear();
    writerSuccessors.clear();
    writerTargets.clear();
    writerOutcomes.clear();
    writerReady.clear();
    writerActivations.clear();
    writerActivationTargets.clear();
    lastMutationTx = 0;
  }

  void validateLoadedImage(boolean sectionSeen, boolean asyncMetadataSeen) throws IOException {
    if (sealed() && !sectionSeen) {
      throw new IOException("Missing async image section in sealed namespace");
    }
    validateAll(asyncMetadataSeen);
  }

  boolean prepareDirectDelete(INodesInPath path) throws IOException {
    INode inode = path.getLastINode();
    if (inode == null || !inode.isFile() || inode.asFile().getDatacenterAsyncContract() == null) {
      return false;
    }
    var file = inode.asFile();
    if (!sealed() || file.isUnderConstruction()) {
      throw new IOException("Async delete requires a closed file");
    }
    requireCommittedGraph();
    for (BlockInfo block : file.getBlocks()) {
      var version = new ExtendedBlock(ns.getBlockPoolId(), block);
      var slot = key(file.getId(), version);
      var event = graph.get(slot);
      if (!block.isComplete() || event == null
          || event.record() == null || event.record().isCancelled()
          || writerRecoveries.containsKey(slot) || (writerActivationTargets.containsKey(slot)
              && event.kind() != DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR)) {
        throw new IOException("Async delete requires a terminal sealed block");
      }
      requireNoRetirement(file.getId(), version);
      if (pendingReclamationsByBlock.containsKey(retirementKey(file.getId(), version))) {
        throw new IOException("Async delete requires committed retirement reclamation");
      }
    }
    return true;
  }

  void applyDirectDelete(long fileId, INode.BlocksMapUpdateInfo released, long txid)
      throws IOException {
    for (BlockInfo block : released.getToDeleteList()) {
      if (removeReleasedBlock(fileId, block)) {
        lastMutationTx = Math.max(lastMutationTx, txid);
      }
    }
  }

  INode.BlocksMapUpdateInfo collectSnapshotDeletes() throws IOException {
    return new INode.BlocksMapUpdateInfo(sealed());
  }

  void applySnapshotDelete(INode.BlocksMapUpdateInfo released, long txid) throws IOException {
    for (var entry : released.releasedBlockOwners().entrySet()) {
      if (removeReleasedBlock(entry.getValue(), entry.getKey())) {
        lastMutationTx = Math.max(lastMutationTx, txid);
      }
    }
  }

  /** A native DELETE or DELETE_SNAPSHOT edit releases only blocks with no remaining reference. */
  private boolean removeReleasedBlock(long fileId, BlockInfo block) throws IOException {
    if (!block.isDeleted()) {
      throw new IOException("Cannot cancel async metadata with a native block reference");
    }
    var version = new ExtendedBlock(ns.getBlockPoolId(), block);
    String slot = key(fileId, version);
    var event = graph.get(slot);
    if (event == null) {
      return false;
    }
    if (event.record() == null || event.record().isCancelled() || !block.isComplete()
        || event.record().getIdentity().getBlock().getNumBytes() != version.getNumBytes()) {
      throw new IOException("Async block release requires its exact terminal seal");
    }
    if (blockReleases.putIfAbsent(version.getBlockId(), new BlockRelease(fileId,
        version.getGenerationStamp(), version.getNumBytes())) != null) {
      throw new IOException("Async block release conflicts with a previous removal");
    }
    queueReleasedReplicas(fileId, version, slot, event.record());
    graph.remove(slot);
    forgetSealedDeliveryWork(slot);
    deliveries.subMap(slot + ":", slot + ";").clear();
    prefixDeliveries.subMap(slot + ":", slot + ";").clear();
    acceptedDeliveryObservations.subMap(slot + ":", slot + ";").clear();
    removeReleasedWriterLineage(slot);
    return true;
  }

  private static final class BlockRelease {
    private final long fileId;
    private final long generationStamp;
    private final long length;

    private BlockRelease(long fileId, long generationStamp, long length) {
      this.fileId = fileId;
      this.generationStamp = generationStamp;
      this.length = length;
    }
  }

  static final class BlockReleaseJob {
    private final long fileId;
    private final ExtendedBlock block;
    private final DatacenterAsyncProof.Target target;

    BlockReleaseJob(long fileId, ExtendedBlock block, DatacenterAsyncProof.Target target) {
      this.fileId = fileId;
      this.block = new ExtendedBlock(block);
      this.target = target;
    }

    String key() {
      return blockReleaseJobKey(block.getBlockId(), target);
    }
  }

  private static String blockReleaseJobKey(long blockId, DatacenterAsyncProof.Target target) {
    return blockId + ":" + target.getDatanodeUuid().length() + ":" + target.getDatanodeUuid()
        + target.getStorageId();
  }

  private void queueReleasedReplicas(long fileId, ExtendedBlock block, String slot,
      DatacenterAsyncBlockRecord record) throws IOException {
    var seal = FsImageProto.DatacenterAsyncBlockRecordProto.parseFrom(record.toBytes());
    var copies = new ArrayList<>(seal.getLocalList());
    copies.addAll(seal.getDeliveredList());
    for (var copy : copies) {
      queueReleasedReplica(fileId, block, copy.getDatanodeUuid(), copy.getStorageId());
    }
    for (var attempt : deliveries.subMap(slot + ":", slot + ";").values()) {
      if (attempt.getBlock().getNumBytes() == block.getNumBytes()) {
        var target = attempt.getTargetIntent().getMembers().get(0);
        queueReleasedReplica(fileId, block, target.getDatanodeUuid(), target.getStorageId());
      }
    }
  }

  private void queueReleasedReplica(long fileId, ExtendedBlock block, String uuid, String storage)
      throws IOException {
    if (!isRetiredReplica(block, uuid)) {
      var job = new BlockReleaseJob(fileId, block, new DatacenterAsyncProof.Target(uuid, storage));
      blockReleaseJobs.putIfAbsent(job.key(), job);
    }
  }

  private void completeBlockRelease(DatacenterAsyncProof receipt) throws IOException {
    var c = receipt.getClaims();
    var block = c.getBlock();
    if (!c.getSync() || !hasCommittedBlockRelease(c.getFileId(), block)) {
      throw new IOException("Block release completion requires a confirmed native release");
    }
    blockReleaseJobs.remove(blockReleaseJobKey(block.getBlockId(), c.getTargets().get(0)));
  }

  /** Read committed namespace evidence. A DataNode deletion still requires its own authority. */
  boolean hasCommittedBlockRelease(long fileId, ExtendedBlock block) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      var release = blockReleases.get(block.getBlockId());
      return release != null && ns.getBlockPoolId().equals(block.getBlockPoolId())
          && release.fileId == fileId && release.generationStamp == block.getGenerationStamp()
          && release.length == block.getNumBytes() && !hasLiveBlock(block);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "readCommittedDatacenterAsyncBlockRelease");
    }
  }

  private boolean hasLiveBlock(ExtendedBlock block) {
    var stored = ns.getBlockManager().getStoredBlock(block.getLocalBlock());
    return stored != null && !stored.isDeleted();
  }

  /** Internal issuer for one protected block version on one installed DataNode. */
  byte[] issueBlockReleaseGrant(long fileId, ExtendedBlock block,
      DatacenterAsyncProof.Target target, long deadline) throws IOException {
    ns.checkOperation(OperationCategory.WRITE);
    deadline = Math.min(deadline, org.apache.hadoop.util.Time.now() + 30000);
    if (target == null || block == null || deadline <= org.apache.hadoop.util.Time.now()
        || !hasCommittedBlockRelease(fileId, block)) {
      throw new IOException("No committed async block release and live deadline");
    }
    long epoch = confirmAuthorityOutsideNamespaceLock(java.util.UUID.randomUUID().toString())
        .getWriterEpoch();
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      String uuid = target.getDatanodeUuid();
      var dn = ns.getBlockManager().getDatanodeManager().getDatanode(uuid);
      if (ns.isInSafeMode() || epoch != ns.getEditLog().getActiveQJMWriterEpoch()
          || !hasCommittedBlockRelease(fileId, block)
          || dn == null || !dn.isAlive() || dn.getStorageInfo(target.getStorageId()) == null) {
        throw new IOException("Async block release lost namespace, writer or receiver scope");
      }
      var installed = installations.get(uuid);
      String boot = installedFreshWriterBoot(uuid, epoch);
      String observation = installedDatanodeObservation(uuid, epoch);
      if (installations.get(uuid) != installed) {
        throw new IOException("Async block release receiver installation changed");
      }
      return ns.getBlockManager().getBlockTokenSecretManager().generateDatacenterAsyncProof(
          DatacenterAsyncProof.blockReleaseGrant(fileId, block, epoch, target, boot, observation),
          deadline);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "issueDatacenterAsyncBlockRelease");
    }
  }

  void dispatchBlockRelease(long fileId, ExtendedBlock block, DatacenterAsyncProof.Target target,
      org.apache.hadoop.conf.Configuration conf) throws IOException {
    if (!conf.getBoolean(DatacenterAsyncReclamationMonitor.BLOCK_RELEASE_KEY, false)) {
      throw new IOException("Protected block release dispatch is disabled");
    }
    long deadline = org.apache.hadoop.util.Time.now() + 30000;
    long expires = org.apache.hadoop.util.Time.monotonicNow() + 30000;
    byte[] grant = issueBlockReleaseGrant(fileId, block, target, deadline);
    var keys = ns.getBlockManager().getBlockTokenSecretManager();
    var issued = keys.verifyDatacenterAsyncProof(grant, DatacenterAsyncProof.Purpose
        .BLOCK_RELEASE_GRANT);
    var dn = ns.getBlockManager().getDatanodeManager().getDatanode(target.getDatanodeUuid());
    if (dn == null) {
      throw new IOException("Protected block release target disappeared");
    }
    byte[] receipt;
    try (var rpc = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        new DatanodeInfo.DatanodeInfoBuilder().setFrom(dn).build(), conf,
        remainingDeliveryTime(deadline, expires), false)) {
      receipt = rpc.purgeDatacenterAsyncBlockRelease(grant);
    }
    remainingDeliveryTime(deadline, expires);
    var confirmation = keys.verifyDatacenterAsyncProof(receipt, DatacenterAsyncProof.Purpose
        .BLOCK_RELEASED_RECEIPT);
    confirmation.requireBlockReleasedReceipt(issued);
    String uuid = target.getDatanodeUuid();
    long epoch = issued.getClaims().getEpoch();
    ns.writeLock(RwLockMode.GLOBAL);
    try {
      issued.requireBlockRelease(fileId, block, epoch, target,
          installedFreshWriterBoot(uuid, epoch), installedDatanodeObservation(uuid, epoch));
      if (!blockReleaseJobs.containsKey(blockReleaseJobKey(block.getBlockId(), target))) {
        return;
      }
      appendUnderWriteLock(DatacenterAsyncEditLogOp.blockReleaseComplete(receipt), null, null);
    } finally {
      ns.writeUnlock(RwLockMode.GLOBAL, "commitDatacenterAsyncBlockRelease");
    }
    ns.getEditLog().logSync();
  }

  int pendingBlockReleases() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      return blockReleaseJobs.size();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "countDatacenterAsyncBlockReleaseJobs");
    }
  }

  void dispatchBlockRelease(BlockReleaseJob job, org.apache.hadoop.conf.Configuration conf)
      throws IOException {
    dispatchBlockRelease(job.fileId, job.block, job.target, conf);
  }

  BlockReleaseJob nextBlockReleaseJob(ReclamationCursor cursor, int limit, long maxBlockBytes,
      java.util.function.Predicate<String> ready) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      ns.checkOperation(OperationCategory.WRITE);
      requireCommittedGraph();
      if (ns.isInSafeMode() || !sealed()) {
        return null;
      }
      int count = Math.min(limit, blockReleaseJobs.size());
      for (int i = 0; i < count; i++) {
        var entry = cursor.after == null ? blockReleaseJobs.firstEntry()
            : blockReleaseJobs.higherEntry(cursor.after);
        if (entry == null) {
          entry = blockReleaseJobs.firstEntry();
        }
        cursor.after = entry.getKey();
        var job = entry.getValue();
        if ((maxBlockBytes == 0 || job.block.getNumBytes() <= maxBlockBytes)
            && ready.test(job.key())) {
          return job;
        }
      }
      return null;
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "nextDatacenterAsyncBlockRelease");
    }
  }

  /** A closed generation can release its predecessors once native references are gone. */
  private void removeReleasedWriterLineage(String slot) {
    String origin = writerActivationTargets.remove(slot);
    while (origin != null) {
      writerActivations.remove(origin);
      writerReady.remove(origin);
      writerOutcomes.remove(origin);
      writerTargets.remove(origin);
      writerSuccessors.remove(origin);
      writerBarriers.subMap(origin + ":", origin + ";").clear();
      writerRecoveries.remove(origin);
      origin = writerActivationTargets.remove(origin);
    }
  }

  /** Prevent native detach until cancellation can preserve backlog and snapshot references. */
  void requireRemovalSupported(INode target) throws IOException {
    if (target == null || !sealed()) {
      return;
    }
    var pending = new java.util.ArrayDeque<INode>();
    pending.add(target);
    while (!pending.isEmpty()) {
      var inode = pending.removeLast();
      if (inode.isFile() && inode.asFile().getDatacenterAsyncContract() != null) {
        throw new IOException("Async inode removal requires aware backlog/snapshot cancellation");
      }
      if (inode.isDirectory()) {
        for (var child : inode.asDirectory().getChildrenList(
            org.apache.hadoop.hdfs.server.namenode.snapshot.Snapshot.CURRENT_STATE_ID)) {
          pending.add(child);
        }
      }
    }
  }

  /** Aware close must not discard an open block or its remote delivery obligation. */
  void validateFileForClose(INodeFile file) throws IOException {
    validateAllocationPredecessors(file, false);
  }

  /** Allocation may retain one current UC retry, but every predecessor must have a seal. */
  void validateAllocationPredecessors(INodeFile file, boolean currentRetry) throws IOException {
    requireCommittedGraph();
    DatacenterAsyncContract contract = file.getDatacenterAsyncContract();
    if (!sealed() || contract == null || file.isStriped()) {
      throw new IOException("Async close requires a sealed native replicated file");
    }
    for (BlockInfo block : file.getBlocks()) {
      var version = new ExtendedBlock(ns.getBlockPoolId(), block);
      DatacenterAsyncEditLogOp event = graph.get(key(file.getId(), version));
      if (event == null || event.kind() != DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR) {
        requireNoWriterRecovery(file.getId(), version);
      }
      if (currentRetry && block == file.getLastBlock()) {
        continue;
      }
      DatacenterAsyncBlockRecord record = event == null ? null : event.record();
      if (!block.isComplete() || record == null || record.isCancelled()
          || !record.getContract().equals(contract)
          || record.getReplication() != file.getFileReplication()
          || record.getIdentity().getFileId() != file.getId()
          || !record.getIdentity().getBlock().equals(version)
          || record.getIdentity().getBlock().getNumBytes() != block.getNumBytes()
          || record.getReservation() == null) {
        throw new IOException("Async close requires every exact block's committed native seal");
      }
    }
  }

  void validateAll(boolean asyncMetadataSeen) throws IOException {
    if (!sealed()) {
      if (asyncMetadataSeen || !graph.isEmpty() || !blockReleases.isEmpty() || !deliveries.isEmpty()
          || !prefixDeliveries.isEmpty() || !retirements.isEmpty()
          || !retirementAuthorizations.isEmpty() || !retirementRecoveries.isEmpty()
          || !retirementFinishes.isEmpty() || !retirementReclaimed.isEmpty()
          || !retirementAbortIntents.isEmpty() || !retirementAborts.isEmpty()
          || !writerRecoveries.isEmpty()) {
        throw new IOException("Unsupported datacenter file profile: missing async namespace seal");
      }
      return;
    }
    requireCommittedGraph();
    DatacenterAsyncEditLogOp.requireLayout(ns.getFSImage().getStorage().getLayoutVersion());
    Iterator<INodeWithAdditionalFields> nodes = ns.getFSDirectory().getINodeMap().getMapIterator();
    while (nodes.hasNext()) {
      INodeWithAdditionalFields inode = nodes.next();
      XAttrFeature feature = inode.getXAttrFeature();
      if (feature != null && feature.getXAttr(SEAL_XATTR) != null
          && inode.getId() != INodeId.ROOT_INODE_ID) {
        throw new IOException("Async namespace seal must be on root");
      }
      DatacenterAsyncContract profile = asyncProfile(XAttrStorage.readINodeXAttrs(inode));
      if (profile != null && !inode.isFile()) {
        throw new IOException("Async contract belongs to a regular file");
      }
      if (profile != null) {
        INodeFile file = inode.asFile();
        for (BlockInfo block : file.getBlocks()) {
          String key = key(file.getId(), new ExtendedBlock(ns.getBlockPoolId(), block));
          DatacenterAsyncEditLogOp event = graph.get(key);
          if (block.isComplete() && (event == null || event.record() == null)) {
            throw new IOException("Completed async block lacks its committed seal");
          }
          if (event == null && block.getNumBytes() > 0) {
            throw new IOException("Nonempty async block lost its committed obligation");
          }
        }
      }
    }
    for (DatacenterAsyncEditLogOp event : new ArrayList<>(graph.values())) {
      apply(event, true);
    }
    for (var retirement : retirements.values()) {
      requireRetirementSource(retirement);
    }
    for (var authorization : retirementAuthorizations.values()) {
      requireRetirementAuthorizationSource(authorization);
    }
    for (var recovery : retirementRecoveries.values()) {
      requireRetirementRecoverySource(recovery);
    }
    for (var intent : retirementAbortIntents.values()) {
      requireAbortSource(intent);
    }
    for (var abort : retirementAborts.values()) {
      var id = abort.getIntent().getOrigin().getReservation().getSource().getIdentity();
      key(id.getFileId(), id.getBlock());
    }
    for (var finish : retirementFinishes.values()) {
      var id = finish.getRecovery().getOrigin().getReservation().getSource().getIdentity();
      key(id.getFileId(), id.getBlock());
    }
    for (var attempt : deliveries.values()) {
      requireDeliverySource(attempt);
    }
    for (var credit : prefixDeliveries.values()) {
      requireDeliverySource(credit.getAttempt());
    }
    for (var recovery : writerRecoveries.values()) {
      validateWriterRecoverySource(recovery);
    }
    for (var barrier : writerBarriers.values()) {
      requireWriterBarrierSource(barrier);
    }
    for (var successor : writerSuccessors.values()) {
      requireWriterSuccessorSource(successor);
    }
    for (var target : writerTargets.values()) {
      requireWriterTargetSource(target);
    }
    for (var outcome : writerOutcomes.values()) {
      requireWriterOutcomeSource(outcome);
    }
    for (var migration : writerActivations.values()) {
      validateWriterActivationGraph(migration);
      requireWriterOutcomeSource(migration);
    }
  }

  boolean hasImageSection() throws IOException {
    if (!sealed() && (!graph.isEmpty() || !blockReleases.isEmpty()
        || !deliveries.isEmpty() || !prefixDeliveries.isEmpty()
        || !retirements.isEmpty() || !retirementAuthorizations.isEmpty()
        || !retirementRecoveries.isEmpty() || !retirementFinishes.isEmpty()
        || !retirementReclaimed.isEmpty()
        || !retirementAbortIntents.isEmpty() || !retirementAborts.isEmpty()
        || !writerRecoveries.isEmpty() || !writerBarriers.isEmpty()
        || !writerSuccessors.isEmpty() || !writerTargets.isEmpty() || !writerOutcomes.isEmpty()
        || !writerActivations.isEmpty() || !writerReady.isEmpty())) {
      throw new IOException("Cannot checkpoint unsealed async state");
    }
    return sealed();
  }

  void saveImage(OutputStream stream, int layout) throws IOException {
    DatacenterAsyncEditLogOp.requireLayout(layout);
    // Saver validates once before any image bytes, while its coordinator holds
    // the native checkpoint read lock. Do not rescan the namespace a second time.
    DataOutputStream out = new DataOutputStream(stream);
    out.writeInt(IMAGE_MAGIC);
    long repeatedActivations = writerActivations.keySet().stream()
        .filter(writerActivationTargets::containsKey).count();
    boolean writerChain = repeatedActivations != 0;
    var successorSeals = graph.values().stream()
        .filter(e -> e.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR).toArray(
            DatacenterAsyncEditLogOp[]::new);
    var successorPrefixes = graph.entrySet().stream()
        .filter(entry -> writerActivationTargets.containsKey(entry.getKey())
            && (!writerChain || !writerRecoveries.containsKey(entry.getKey()))
            && entry.getValue().prefix() != null && !entry.getValue().prefix().isAdoptionPrefix())
        .map(Map.Entry::getValue).toArray(DatacenterAsyncEditLogOp[]::new);
    boolean repeatedRecovery = writerRecoveries.keySet().stream()
        .anyMatch(writerActivationTargets::containsKey);
    boolean repeatedSuccessor = writerSuccessors.keySet().stream()
        .anyMatch(writerActivationTargets::containsKey);
    if (!blockReleaseJobs.isEmpty()) {
      out.writeInt(BLOCK_RELEASE_JOBS_IMAGE_VERSION);
    } else if (!blockReleases.isEmpty()) {
      out.writeInt(BLOCK_RELEASE_IMAGE_VERSION);
    }
    out.writeInt(writerChain ? 21 : repeatedSuccessor ? 20 : repeatedRecovery ? 19
        : successorPrefixes.length != 0 ? 18
        : successorSeals.length != 0 ? 17 : !writerReady.isEmpty() ? 16
        : !writerActivations.isEmpty() ? 15
        : !writerOutcomes.isEmpty() ? 14
        : !writerTargets.isEmpty() ? 13
        : !writerSuccessors.isEmpty() ? 12
        : !writerBarriers.isEmpty() ? 11
        : !writerRecoveries.isEmpty() ? 10
        : !retirementReclaimed.isEmpty() ? 9
        : !retirementAbortIntents.isEmpty() || !retirementAborts.isEmpty() ? 8
        : !retirementFinishes.isEmpty() ? 7 : !retirementRecoveries.isEmpty() ? 6
        : !retirementAuthorizations.isEmpty() ? 5 : !retirements.isEmpty() ? 4
        : !prefixDeliveries.isEmpty() ? 3 : deliveries.isEmpty() ? 1 : 2);
    // Pending migrations already encode their exact derived prefix. Do not serialize it twice.
    int migratedTips = Math.toIntExact(writerActivations.size() - repeatedActivations);
    int count = Math.addExact(Math.subtractExact(graph.size(), migratedTips), deliveries.size());
    for (int size : new int[]{prefixDeliveries.size(), retirements.size(),
        retirementAuthorizations.size(), retirementRecoveries.size(), retirementFinishes.size(),
        retirementAbortIntents.size(), retirementAborts.size(), retirementReclaimed.size(),
        writerRecoveries.size(), writerBarriers.size(), writerSuccessors.size(),
        writerTargets.size(), writerOutcomes.size(), writerActivations.size(),
        writerReady.size(), successorSeals.length, successorPrefixes.length}) {
      count = Math.addExact(count, size);
    }
    out.writeInt(count);
    // Native inode image already has NEW GS. Install validated migration lineage first.
    writeWriterActivationImage(out, layout, false);
    for (var entry : graph.entrySet()) {
      if (!writerActivationTargets.containsKey(entry.getKey())) {
        entry.getValue().writeFields(out, layout);
      }
    }
    writeWriterRecoveryImage(out, layout, false);
    writeWriterBarrierImage(out, layout, false);
    writeWriterSuccessorImage(out, layout, false);
    writeWriterTargetImage(out, layout, false);
    writeWriterOutcomeImage(out, layout, false);
    writeWriterReadyImage(out, layout, false);
    if (!writerChain) {
      writeWriterTerminalImage(out, layout, successorSeals, successorPrefixes);
    }
    if (repeatedRecovery) {
      writeWriterRecoveryImage(out, layout, true);
      writeWriterBarrierImage(out, layout, true);
      writeWriterSuccessorImage(out, layout, true);
      writeWriterTargetImage(out, layout, true);
      writeWriterOutcomeImage(out, layout, true);
    }
    if (writerChain) {
      writeWriterActivationImage(out, layout, true);
      writeWriterReadyImage(out, layout, true);
      writeWriterTerminalImage(out, layout, successorSeals, successorPrefixes);
    }
    for (var delivery : deliveries.values()) {
      DatacenterAsyncEditLogOp.delivery(delivery).writeFields(out, layout);
    }
    for (var credit : prefixDeliveries.values()) {
      DatacenterAsyncEditLogOp.prefixDelivery(credit).writeFields(out, layout);
    }
    for (var retirement : retirements.values()) {
      DatacenterAsyncEditLogOp.retirement(retirement).writeFields(out, layout);
    }
    for (var authorization : retirementAuthorizations.values()) {
      DatacenterAsyncEditLogOp.retirementAuthorization(authorization, false)
          .writeFields(out, layout);
    }
    for (var recovery : retirementRecoveries.values()) {
      DatacenterAsyncEditLogOp.retirementRecovery(recovery, false).writeFields(out, layout);
    }
    for (var finish : retirementFinishes.values()) {
      DatacenterAsyncEditLogOp.retirementFinish(finish).writeFields(out, layout);
    }
    for (var reclaimed : retirementReclaimed.values()) {
      DatacenterAsyncEditLogOp.retirementReclaimed(reclaimed).writeFields(out, layout);
    }
    for (var intent : retirementAbortIntents.values()) {
      DatacenterAsyncEditLogOp.retirementAbortIntent(intent, false).writeFields(out, layout);
    }
    for (var abort : retirementAborts.values()) {
      DatacenterAsyncEditLogOp.retirementAbort(abort).writeFields(out, layout);
    }
    if (!blockReleases.isEmpty()) {
      out.writeInt(blockReleases.size());
      for (var entry : blockReleases.entrySet()) {
        var release = entry.getValue();
        out.writeLong(entry.getKey());
        out.writeLong(release.fileId);
        out.writeLong(release.generationStamp);
        out.writeLong(release.length);
      }
    }
    if (!blockReleaseJobs.isEmpty()) {
      out.writeInt(blockReleaseJobs.size());
      for (var job : blockReleaseJobs.values()) {
        out.writeLong(job.block.getBlockId());
        out.writeUTF(job.target.getDatanodeUuid());
        out.writeUTF(job.target.getStorageId());
      }
    }
  }

  private static void writeWriterTerminalImage(DataOutputStream out, int layout,
      DatacenterAsyncEditLogOp[] seals, DatacenterAsyncEditLogOp[] prefixes) throws IOException {
    for (var event : seals) {
      event.writeFields(out, layout);
    }
    for (var event : prefixes) {
      event.writeFields(out, layout);
    }
  }

  private void writeWriterReadyImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerReady.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerReady(entry.getValue()).writeFields(out, layout);
      }
    }
  }

  private void writeWriterActivationImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerActivations.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerActivation(entry.getValue()).writeFields(out, layout);
      }
    }
  }

  private void writeWriterOutcomeImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerOutcomes.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerOutcome(entry.getValue()).writeFields(out, layout);
      }
    }
  }

  private void writeWriterTargetImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerTargets.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerTarget(entry.getValue(), false).writeFields(out, layout);
      }
    }
  }

  private void writeWriterSuccessorImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerSuccessors.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerSuccessor(entry.getValue()).writeFields(out, layout);
      }
    }
  }

  private void writeWriterBarrierImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var barrier : writerBarriers.values()) {
      var intent = barrier.getRequest().getCommand().getIntent();
      boolean recovered = writerActivationTargets.containsKey(
          key(intent.getFileId(), intent.getCapacity()));
      if (recovered == repeated) {
        DatacenterAsyncEditLogOp.writerBarrier(barrier).writeFields(out, layout);
      }
    }
  }

  private void writeWriterRecoveryImage(DataOutputStream out, int layout, boolean repeated)
      throws IOException {
    for (var entry : writerRecoveries.entrySet()) {
      if (writerActivationTargets.containsKey(entry.getKey()) == repeated) {
        DatacenterAsyncEditLogOp.writerRecovery(entry.getValue()).writeFields(out, layout);
      }
    }
  }

  private boolean loadWriterTerminalImage(DatacenterAsyncEditLogOp event, int version)
      throws IOException {
    boolean seal = event.kind() == DatacenterAsyncEditLogOp.Kind.SEAL_WRITER_SUCCESSOR;
    var prefix = event.prefix();
    if (prefix != null) {
      var reservation = prefix.getReservation();
      String slot = key(reservation.getFileId(), reservation.getAllocatedBlock());
      if (writerActivationTargets.containsKey(slot)) {
        var old = graph.get(slot);
        if (version < 18 || old == null || old.prefix() == null
            || !old.prefix().isAdoptionPrefix() || prefix.isAdoptionPrefix()) {
          throw new IOException("Duplicate or unsupported recovered writer prefix in image");
        }
        apply(event, true);
        return true;
      }
    }
    if (!seal && event.writerReady() == null) {
      return false;
    }
    if (version < (seal ? 17 : 16)) {
      throw new IOException("Writer READY or successor seal requires a newer async image");
    }
    apply(event, true);
    return true;
  }

  private boolean loadWriterActivationImage(DatacenterAsyncEditLogOp event, int version,
      java.util.Set<String> seen) throws IOException {
    if (event.writerActivation() == null) {
      return false;
    }
    var source = event.writerActivation().getTarget().getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (version < (writerActivationTargets.containsKey(slot) ? 21 : 15) || !seen.add(slot)) {
      throw new IOException("Duplicate or unsupported writer migration image event");
    }
    loadingSuccessorSealImage = version >= 17;
    apply(event, true);
    return true;
  }

  private boolean loadWriterOutcomeImage(DatacenterAsyncEditLogOp event, int version,
      java.util.Set<String> seen) throws IOException {
    var value = event.writerOutcome();
    if (value == null) {
      return false;
    }
    var source = value.getTarget().getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (version < (writerActivationTargets.containsKey(slot) ? 20 : 14) || !seen.add(slot)) {
      throw new IOException("Duplicate or unsupported adoption outcome image event");
    }
    apply(event, true);
    return true;
  }

  private void restoreWriterCheckpointImage(DatacenterAsyncWriterRecovery head)
      throws IOException {
    var source = head.getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    String predecessor = writerActivationTargets.get(slot);
    if (predecessor == null) {
      return;
    }
    requireRepeatedWriterCheckpoint(head, predecessor);
    var current = graph.get(slot);
    if (current == null || current.prefix() == null || !current.prefix().isAdoptionPrefix()) {
      throw new IOException("Frozen writer checkpoint lacks its adopted prefix");
    }
    if (head.getPrefix().isAdoptionPrefix()) {
      if (!Arrays.equals(current.prefix().toBytes(), head.getPrefix().toBytes())) {
        throw new IOException("Frozen writer requires the exact adopted prefix");
      }
      return; // Activation already restored the same prefix.
    }
    var event = DatacenterAsyncEditLogOp.prefix(head.getPrefix());
    var block = ns.getBlockManager().getStoredBlock(source.getAllocatedBlock().getLocalBlock());
    if (block != null
        && block.getGenerationStamp() > source.getAllocatedBlock().getGenerationStamp()) {
      graph.put(slot, event); // Historical prefix. The inode already contains the later GS.
    } else {
      apply(event, true);
    }
  }

  private void validateWriterRecoveryImage(DatacenterAsyncWriterRecovery value, int version,
      java.util.Set<String> seen) throws IOException {
    var source = value.getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (version < (writerActivationTargets.containsKey(slot) ? 19 : 10) || !seen.add(slot)) {
      throw new IOException("Duplicate or unsupported writer recovery image head");
    }
  }

  private void validateWriterTargetImage(DatacenterAsyncWriterTarget value, int version,
      java.util.Set<String> seen) throws IOException {
    var source = value.getDecision().getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (version < (writerActivationTargets.containsKey(slot) ? 20 : 13) || !seen.add(slot)) {
      throw new IOException("Duplicate or unsupported writer target image revision");
    }
  }

  private void validateWriterSuccessorImage(DatacenterAsyncWriterSuccessor value, int version,
      java.util.Set<String> seen) throws IOException {
    var source = value.getHead().getSource();
    String slot = key(source.getFileId(), source.getAllocatedBlock());
    if (version < (writerActivationTargets.containsKey(slot) ? 20 : 12) || !seen.add(slot)) {
      throw new IOException("Duplicate or unsupported writer successor image decision");
    }
  }

  private int readAsyncImageVersion(DataInputStream in) throws IOException {
    if (in.readInt() != IMAGE_MAGIC) {
      throw new IOException("Unsupported async image section");
    }
    int version = in.readInt();
    if (version < 1 || version > BLOCK_RELEASE_JOBS_IMAGE_VERSION) {
      throw new IOException("Unsupported async image section version");
    }
    return version;
  }

  void loadImage(InputStream stream, int layout) throws IOException {
    try {
      loadImageSection(stream, layout);
    } finally {
      loadingSuccessorSealImage = false;
      loadingWriterChainImage = false;
    }
    for (var migration : writerActivations.values()) {
      validateWriterActivationGraph(migration);
    }
  }

  private void loadImageSection(InputStream stream, int layout) throws IOException {
    DatacenterAsyncEditLogOp.requireLayout(layout);
    if (!sealed()) {
      throw new IOException("Async image section requires a namespace seal");
    }
    DataInputStream in = new DataInputStream(stream);
    int sectionVersion = readAsyncImageVersion(in);
    boolean hasBlockReleases = sectionVersion >= BLOCK_RELEASE_IMAGE_VERSION;
    int version = hasBlockReleases ? in.readInt() : sectionVersion;
    if (version < 1 || version >= BLOCK_RELEASE_IMAGE_VERSION) {
      throw new IOException("Unsupported async image graph version");
    }
    loadImageGraph(in, layout, version);
    if (hasBlockReleases) {
      loadBlockReleases(in);
    }
    if (sectionVersion == BLOCK_RELEASE_JOBS_IMAGE_VERSION) {
      loadBlockReleaseJobs(in);
    }
    if (in.read() != -1) {
      throw new IOException("Trailing async image state");
    }
  }

  private void loadImageGraph(DataInputStream in, int layout, int version) throws IOException {
    loadingWriterChainImage = version >= 21;
    int count = in.readInt();
    if (count < 0) {
      throw new IOException("Invalid async image count");
    }
    java.util.Set<String> imageDeliveries = new java.util.HashSet<>();
    java.util.Set<String> imageRetirements = new java.util.HashSet<>();
    java.util.Set<String> imageAuthorizations = new java.util.HashSet<>();
    java.util.Set<String> imageRecoveries = new java.util.HashSet<>();
    java.util.Set<String> imageFinishes = new java.util.HashSet<>();
    java.util.Set<String> imageAbortIntents = new java.util.HashSet<>();
    java.util.Set<String> imageAborts = new java.util.HashSet<>();
    java.util.Set<String> imageReclaimed = new java.util.HashSet<>();
    java.util.Set<String> imageWriterRecoveries = new java.util.HashSet<>();
    java.util.Set<String> imageWriterBarriers = new java.util.HashSet<>();
    java.util.Set<String> imageWriterSuccessors = new java.util.HashSet<>();
    java.util.Set<String> imageWriterTargets = new java.util.HashSet<>();
    java.util.Set<String> imageWriterOutcomes = new java.util.HashSet<>();
    java.util.Set<String> imageWriterActivations = new java.util.HashSet<>();
    for (int index = 0; index < count; index++) {
      DatacenterAsyncEditLogOp event = new DatacenterAsyncEditLogOp();
      event.readFields(in, layout);
      if (loadWriterActivationImage(event, version, imageWriterActivations)
          || loadWriterOutcomeImage(event, version, imageWriterOutcomes)
          || loadWriterTerminalImage(event, version)) {
        continue;
      }
      if (event.writerTarget() != null) {
        validateWriterTargetImage(event.writerTarget(), version, imageWriterTargets);
        apply(event, true);
        continue;
      }
      if (event.writerSuccessor() != null) {
        validateWriterSuccessorImage(event.writerSuccessor(), version, imageWriterSuccessors);
        apply(event, true);
        continue;
      }
      if (event.writerBarrier() != null) {
        if (version < 11 || !imageWriterBarriers.add(writerBarrierKey(event.writerBarrier()))) {
          throw new IOException("Duplicate or unsupported writer barrier image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.writerRecovery() != null) {
        validateWriterRecoveryImage(event.writerRecovery(), version, imageWriterRecoveries);
        if (loadingWriterChainImage) {
          restoreWriterCheckpointImage(event.writerRecovery());
        }
        apply(event, true);
        continue;
      }
      if (event.retirementReclaimed() != null) {
        if (version < 9 || !imageReclaimed.add(event.retirementReclaimed().getOperationId())) {
          throw new IOException("Duplicate or unsupported reclaimed image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.retirementAbort() != null) {
        if (version < 8 || !imageAborts.add(event.retirementAbort().getOperationId())) {
          throw new IOException("Duplicate/unsupported abort image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.retirementAbortIntent() != null) {
        var id = event.retirementAbortIntent().getOrigin().getReservation().getSource()
            .getIdentity();
        if (version < 8 || event.kind() != DatacenterAsyncEditLogOp.Kind.PREPARE_RETIREMENT_ABORT
            || !imageAbortIntents.add(retirementKey(id.getFileId(), id.getBlock()))) {
          throw new IOException("Duplicate/journal-only/unsupported abort intent image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.retirementFinish() != null) {
        if (version < 7 || !imageFinishes.add(event.retirementFinish().getOperationId())) {
          throw new IOException("Duplicate/unsupported retirement finish image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.retirementRecovery() != null) {
        var id = event.retirementRecovery().getOrigin().getReservation().getSource().getIdentity();
        if (version < 6
            || event.kind() != DatacenterAsyncEditLogOp.Kind.AUTHORIZE_RETIREMENT_RECOVERY
            || !imageRecoveries.add(retirementKey(id.getFileId(), id.getBlock()))) {
          throw new IOException("Duplicate/journal-only/unsupported recovery image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.retirementAuthorization() != null) {
        var id = event.retirementAuthorization().getReservation().getSource().getIdentity();
        if (version < 5 || event.kind() != DatacenterAsyncEditLogOp.Kind.AUTHORIZE_RETIREMENT
            || !imageAuthorizations.add(retirementKey(id.getFileId(), id.getBlock()))) {
          throw new IOException(
              "Duplicate/journal-only/unsupported retirement authorization image");
        }
        apply(event, true);
        continue;
      }
      if (event.retirement() != null) {
        var id = event.retirement().getSource().getIdentity();
        if (version < 4 || !imageRetirements.add(retirementKey(id.getFileId(), id.getBlock()))) {
          throw new IOException("Duplicate or unsupported retirement image reservation");
        }
        apply(event, true);
        continue;
      }
      if (event.prefixDelivery() != null) {
        if (version < 3 || prefixDeliveries.containsKey(
            deliveryKey(event.prefixDelivery().getAttempt()))) {
          throw new IOException("Duplicate or unsupported prefix delivery image fact");
        }
        apply(event, true);
        continue;
      }
      if (event.delivery() != null) {
        if (version < 2 || !imageDeliveries.add(deliveryKey(event.delivery()))) {
          throw new IOException("Duplicate or unsupported async image delivery attempt");
        }
        apply(event, true);
        continue;
      }
      if (event.kind() == DatacenterAsyncEditLogOp.Kind.DISCARD) {
        throw new IOException("Async image contains a journal-only discard event");
      }
      Reservation allocation = event.reservation();
      long file = allocation == null ? event.record().getIdentity().getFileId()
          : allocation.getFileId();
      ExtendedBlock block = allocation == null ? event.record().getIdentity().getBlock()
          : allocation.getAllocatedBlock();
      if (graph.containsKey(key(file, block))) {
        throw new IOException("Duplicate async image block record");
      }
      apply(event, true);
    }
  }

  private void loadBlockReleases(DataInputStream in) throws IOException {
    int count = in.readInt();
    if (count <= 0) {
      throw new IOException("Missing async block releases");
    }
    for (int i = 0; i < count; i++) {
      long blockId = in.readLong();
      var release = new BlockRelease(in.readLong(), in.readLong(), in.readLong());
      var block = new ExtendedBlock(ns.getBlockPoolId(), blockId, release.length,
          release.generationStamp);
      if (release.fileId <= INodeId.ROOT_INODE_ID || release.generationStamp <= 0
          || release.length <= 0 || hasLiveBlock(block)
          || blockReleases.putIfAbsent(blockId, release) != null) {
        throw new IOException("Invalid or conflicting async block release");
      }
    }
  }

  private void loadBlockReleaseJobs(DataInputStream in) throws IOException {
    int count = in.readInt();
    if (count <= 0) {
      throw new IOException("Missing async block release jobs");
    }
    for (int i = 0; i < count; i++) {
      long id = in.readLong();
      var release = blockReleases.get(id);
      var target = new DatacenterAsyncProof.Target(in.readUTF(), in.readUTF());
      if (release == null) {
        throw new IOException("Async block release job lacks its exact namespace record");
      }
      var block = new ExtendedBlock(ns.getBlockPoolId(), id, release.length,
          release.generationStamp);
      var job = new BlockReleaseJob(release.fileId, block, target);
      if (blockReleaseJobs.putIfAbsent(job.key(), job) != null) {
        throw new IOException("Duplicate async block release job");
      }
    }
  }

  org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixRecord prefixState(
      long fileId, ExtendedBlock block) throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      var event = graph.get(key(fileId, block));
      return event == null ? null : event.prefix();
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "asyncPrefixState");
    }
  }

  boolean isGraphCommitted() {
    FSEditLog editLog = ns.getEditLog();
    return editLog != null
        && (!editLog.isOpenForWrite() || lastMutationTx <= editLog.getSyncTxId());
  }

  private void requireCommittedGraph() throws IOException {
    if (!isGraphCommitted()) {
      throw new org.apache.hadoop.ipc.RetriableException(
          "Async graph contains edits not yet synced");
    }
  }

  /** Both graph partitions from ONE lock/commit boundary; no live queue state. */
  static final class CommittedSnapshot {
    private final List<Reservation> allocations;
    private final List<DatacenterAsyncBlockRecord> records;
    private final long mutationTxId;

    private CommittedSnapshot(List<Reservation> allocations,
        List<DatacenterAsyncBlockRecord> records, long mutationTxId) {
      this.allocations = Collections.unmodifiableList(allocations);
      this.records = Collections.unmodifiableList(records);
      this.mutationTxId = mutationTxId;
    }

    List<Reservation> allocations() {
      return allocations;
    }

    List<DatacenterAsyncBlockRecord> records() {
      return records;
    }

    long mutationTxId() {
      return mutationTxId;
    }
  }

  CommittedSnapshot committedSnapshot() throws IOException {
    ns.readLock(RwLockMode.GLOBAL);
    try {
      requireCommittedGraph();
      List<Reservation> allocations = new ArrayList<>();
      List<DatacenterAsyncBlockRecord> records = new ArrayList<>();
      for (DatacenterAsyncEditLogOp event : graph.values()) {
        if (event.reservation() != null) {
          allocations.add(event.reservation());
        } else if (event.record() != null) {
          records.add(event.record());
        }
      }
      return new CommittedSnapshot(allocations, records, lastMutationTx);
    } finally {
      ns.readUnlock(RwLockMode.GLOBAL, "asyncCommittedSnapshot");
    }
  }

  DatacenterAsyncBacklog recoverBacklog(DatacenterAsyncBacklog.Limits limits,
      DatacenterAsyncBlockRecord.Inventory inventory) throws IOException {
    CommittedSnapshot snapshot = committedSnapshot();
    return DatacenterAsyncBacklog.restore(limits, journal(), snapshot.allocations(),
        snapshot.records(), inventory);
  }

  // Diagnostic partition views only; runtime recovery must use the atomic factory above.
  List<Reservation> allocations() throws IOException {
    return committedSnapshot().allocations();
  }

  List<DatacenterAsyncBlockRecord> records() throws IOException {
    return committedSnapshot().records();
  }
}
