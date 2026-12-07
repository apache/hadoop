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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.IOException;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Transaction;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockPoolTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Claims;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaEvidence;
import org.apache.hadoop.util.Time;

/**
 * Native receipt operation; exposed only through an activated BPOS authority lifecycle.
 * Guard bootstrap authenticity and fencing ALL native mutation paths are required
 * before enabling any async namespace/client admission.
 */
final class DatacenterAsyncReplicaReceiptService {
  interface Hook {
    void afterInspection() throws IOException;
  }
  private static volatile Hook hook = () -> { };
  private final DataNode datanode;
  private final DatacenterAsyncEpochGuard guard;
  private final String pool;

  DatacenterAsyncReplicaReceiptService(DataNode datanode, DatacenterAsyncEpochGuard guard,
      String pool) throws IOException {
    if (datanode == null || guard == null || pool == null) {
      throw new IOException("Missing native async receipt context");
    }
    guard.requireOwner(pool, datanode.getDatanodeUuid());
    this.datanode = datanode;
    this.guard = guard;
    this.pool = pool;
  }

  @org.apache.hadoop.classification.VisibleForTesting
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }

  private void requireLocalLabelBinding(VerifiedAsyncProof grant, ExtendedBlock block)
      throws IOException {
    FsVolumeSpi volume =
        datanode.getFSDataset().getVolume(block);
    if (volume != null) {
      DatacenterAsyncReplicaStateStore store =
          datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store != null && store.hasState(block.getBlockId())) {
        var local = store.read(block.getBlockId());
        if (grant.getClaims().getPurpose().isSourceInspectionGrant()) {
          local.requireSourceInspection(grant);
        } else {
          local.requireGrant(grant);
        }
      }
    }
  }

  private void requireFinalizedLabelBinding(VerifiedAsyncProof grant, ExtendedBlock block,
      String boot, boolean resumed) throws IOException {
    if (!resumed) {
      requireLocalLabelBinding(grant, block);
      return;
    }
    var volume = datanode.getFSDataset().getVolume(block);
    var store = volume == null ? null : datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
    if (store == null) {
      throw new IOException("Successor receipt requires a placed protected replica");
    }
    store.requirePlacedWriterGrant(block, grant, boot);
  }

  private Target observationTarget(Claims grant, String storage) throws IOException {
    if (!grant.getPurpose().isIntentBound()) {
      return new Target(datanode.getDatanodeUuid(), storage);
    }
    BPOfferService service = datanode.getBPOfferService(pool);
    var controller = service == null ? null : service.getAsyncAuthorityController();
    String nonce = controller == null ? null : controller.getObservationNonce();
    if (nonce == null) {
      throw new IOException("Bound receipt requires an acknowledged native DN installation");
    }
    return new Target(datanode.getDatanodeUuid(), storage, nonce);
  }

  byte[] repairPrefix(byte[] encodedGrant, ExtendedBlock prefix, boolean requestSync,
      long notAfterMs, String repairId) throws IOException {
    BlockPoolTokenSecretManager keys = datanode.getBlockPoolTokenSecretManager();
    Purpose purpose = DatacenterAsyncProof.fromBytes(encodedGrant).getClaims().getPurpose();
    if (!purpose.isRepairGrant()) {
      throw new IOException("Source repair requires a distinct repair capability");
    }
    VerifiedAsyncProof grant = keys.verifyDatacenterAsyncProof(pool, encodedGrant, purpose);
    Claims claim = grant.getClaims();
    String ownUuid = datanode.getDatanodeUuid();
    Target target = claim.getTargets().stream().filter(t -> ownUuid.equals(t.getDatanodeUuid()))
        .findFirst().orElseThrow(() -> new IOException("Repair grant does not name this DataNode"));
    grant.requireScope(claim.getFileId(), prefix, claim.getEpoch(), claim.getOperation(),
        claim.getContractDigest(), target, false);
    long deadline = Math.min(notAfterMs, grant.getExpiresAt());
    AtomicBoolean cancelled = new AtomicBoolean();
    try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(claim.getEpoch(),
        () -> cancelled.set(true));
        FsVolumeReferences volumes =
            datanode.getFSDataset().getFsVolumeReferences()) {
      FsVolumeSpi volume = null;
      for (FsVolumeSpi candidate : volumes) {
        if (target.getStorageId().equals(candidate.getStorageID())) {
          if (volume != null) {
            throw new IOException("Duplicate local storage identity");
          }
          volume = candidate;
        }
      }
      if (volume == null) {
        throw new IOException("Missing target storage for prefix repair");
      }
      DatacenterAsyncReplicaStateStore store = datanode.openDatacenterAsyncReplicaStateStore(pool,
          volume);
      if (store == null) {
        throw new IOException("Repair requires activated persistent local metadata");
      }
      DatacenterAsyncReplicaState before = store.read(prefix.getBlockId());
      before.requireRepairGrant(grant);
      boolean actualSync = requestSync || claim.getSync() || before.isSyncRequired();
      DatacenterAsyncReplicaState after = before.repaired(grant, actualSync, repairId);
      Transaction tx =
          new Transaction() {
            @Override
            public void check() throws IOException {
              if (cancelled.get() || Time.now() >= deadline) {
                throw new IOException("Protected prefix repair cancelled or expired");
              }
              lease.check();
              grant.requireScope(claim.getFileId(), prefix, claim.getEpoch(), claim.getOperation(),
                  claim.getContractDigest(), target, false);
            }

            @Override
            public void commit(ProtectedPrefixEvidence evidence) throws IOException {
              check();
              if (!java.util.Arrays.equals(before.toBytes(),
                  store.read(prefix.getBlockId()).toBytes())) {
                throw new IOException("Protected local metadata changed during prefix repair");
              }
              store.write(after);
              check();
            }
          };
      tx.check();
      ProtectedPrefixEvidence facts =
          datanode.getFSDataset().repairProtectedPrefix(prefix, target.getStorageId(), before,
              actualSync, deadline, tx);
      tx.check();
      Claims receipt = DatacenterAsyncProof.prefixReceiptForGrant(claim, facts.getPrefix(),
          facts.getDigest(), observationTarget(claim, target.getStorageId()), facts.isSynced());
      byte[] result = keys.generateDatacenterAsyncPrefixReceipt(receipt, grant, deadline);
      tx.check();
      return result;
    }
  }

  byte[] prefixReceipt(byte[] encodedGrant, ExtendedBlock prefix, boolean requestSync,
      long notAfterMs, String boundary) throws IOException {
    var keys = datanode.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, encodedGrant,
        Purpose.BOUND_SOURCE_INSPECTION_GRANT);
    var claim = grant.getClaims();
    var target = claim.getTargets().stream()
        .filter(t -> datanode.getDatanodeUuid().equals(t.getDatanodeUuid())).findFirst()
        .orElseThrow(() -> new IOException("Prefix grant does not name this DataNode"));
    grant.requireScope(claim.getFileId(), prefix, claim.getEpoch(), claim.getOperation(),
        claim.getContractDigest(), target, requestSync);
    long deadline = Math.min(notAfterMs, grant.getExpiresAt());
    var service = datanode.getBPOfferService(pool);
    var controller = service == null ? null : service.getAsyncAuthorityController();
    if (controller == null || deadline <= Time.now()) {
      throw new IOException("Prefix checkpoint requires current native lifecycle/deadline");
    }
    // The same read-only opcode can inspect a completed exact version. This
    // branch never reopens a writer or substitutes an RBW receipt for a seal.
    if (datanode.getFSDataset().isValidBlock(prefix)) {
      return finalizedReceipt(encodedGrant, prefix, requestSync, deadline);
    }
    try (var lease = guard.acquireMutation(claim.getEpoch())) {
      lease.check();
      boolean force = requestSync || claim.getSync();
      byte[] digest = controller.checkpointPrefix(prefix, grant, force, deadline, boundary);
      lease.check();
      Claims receipt = DatacenterAsyncProof.prefixReceiptForGrant(claim, prefix, digest,
          observationTarget(claim, target.getStorageId()), force);
      byte[] result = keys.generateDatacenterAsyncPrefixReceipt(receipt, grant, deadline);
      lease.check();
      return result;
    }
  }

  byte[] finalizedReceipt(byte[] encodedGrant, ExtendedBlock exact, boolean requestSync,
      long notAfterMs) throws IOException {
    return finalizedReceipt(encodedGrant, exact, requestSync, notAfterMs, null, false);
  }

  byte[] finalizedReceipt(byte[] encodedGrant, ExtendedBlock exact, boolean requestSync,
      long notAfterMs, String boot, boolean inspectSuccessor) throws IOException {
    BlockPoolTokenSecretManager keys = datanode.getBlockPoolTokenSecretManager();
    Purpose purpose = DatacenterAsyncProof.fromBytes(encodedGrant).getClaims().getPurpose();
    if (inspectSuccessor && (boot == null || purpose != Purpose.BOUND_SOURCE_INSPECTION_GRANT)) {
      throw new IOException("Successor inspection requires read-only bound authority");
    }
    boolean resumed = inspectSuccessor || (purpose == Purpose.WRITER_RESUME_GRANT && boot != null);
    if (!purpose.isWriteGrant() && !purpose.isSourceInspectionGrant() && !resumed) {
      throw new IOException("Finalized receipt requires write or source-inspection authority");
    }
    VerifiedAsyncProof grant = keys.verifyDatacenterAsyncProof(pool, encodedGrant, purpose);
    Claims claim = grant.getClaims();
    String ownUuid = datanode.getDatanodeUuid();
    Target target = claim.getTargets().stream().filter(t -> ownUuid.equals(t.getDatanodeUuid()))
        .findFirst().orElseThrow(() -> new IOException("Grant does not name this native DataNode"));
    grant.requireScope(claim.getFileId(), exact, claim.getEpoch(), claim.getOperation(),
        claim.getContractDigest(), target, false);
    long deadline = Math.min(notAfterMs, grant.getExpiresAt());
    if (deadline <= Time.now()) {
      throw new IOException("Native async receipt request expired");
    }
    try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(claim.getEpoch())) {
      lease.check();
      requireFinalizedLabelBinding(grant, exact, boot, resumed);
      FinalizedReplicaEvidence facts = datanode.getFSDataset().inspectFinalizedReplica(exact,
          target.getStorageId(), resumed || requestSync || claim.getSync(), deadline);
      hook.afterInspection();
      lease.check();
      requireFinalizedLabelBinding(grant, exact, boot, resumed);
      grant.requireScope(claim.getFileId(), facts.getBlock(), claim.getEpoch(),
          claim.getOperation(), claim.getContractDigest(), target, false);
      var observed = observationTarget(claim, facts.getStorageId());
      byte[] encoded;
      if (resumed) {
        if (!facts.isSynced()) {
          throw new IOException("Successor receipt requires synchronized native data");
        }
        var receipt = DatacenterAsyncProof.writerFinalized(claim, facts.getBlock(),
            facts.getContentDigest(), observed);
        encoded = keys.get(pool).generateDatacenterAsyncWriterFinalizedReceipt(
            receipt, grant, deadline);
      } else {
        var receipt = DatacenterAsyncProof.finalizedReceiptForGrant(claim, facts.getBlock(),
            facts.getContentDigest(), observed, facts.isSynced());
        encoded = keys.generateDatacenterAsyncReceipt(receipt, grant, deadline);
      }
      lease.check();
      grant.requireScope(claim.getFileId(), facts.getBlock(), claim.getEpoch(),
          claim.getOperation(), claim.getContractDigest(), target, false);
      return encoded;
    }
  }
}
