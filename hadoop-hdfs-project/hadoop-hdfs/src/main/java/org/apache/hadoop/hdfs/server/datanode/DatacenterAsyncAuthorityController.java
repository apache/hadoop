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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.protocolPB.DatanodeProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncAuthority;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.util.Daemon;
import org.apache.hadoop.util.Time;

/**
 * BPOS-owned bootstrap/epoch refresh for an ALREADY activated persistent guard.
 * Does not activate storage or advertise data-write readiness. A witness is not
 * a continuing writer lease; grants and native mutation fencing remain separate.
 */
final class DatacenterAsyncAuthorityController implements AutoCloseable, Runnable {
  private final BPOfferService service;
  private final DatacenterAsyncEpochGuard guard;
  private final Daemon worker;
  private final Object wakeup = new Object();
  // Stable for this BPOS controller incarnation,not the one-use bootstrap challenge
  // and not the persistent volume activation generation.
  private final String boot = java.util.UUID.randomUUID().toString();

  String getBootId() {
    return boot;
  }
  private volatile boolean stopping;
  private volatile long installedEpoch;
  private volatile String observationNonce;

  String getObservationNonce() {
    return observationNonce;
  }
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLong requests = new AtomicLong();

  private final java.util.concurrent.ConcurrentMap<Long, DatacenterAsyncPacketWriteContext>
      writers =
      new java.util.concurrent.ConcurrentHashMap<>();
  private final java.util.concurrent.Semaphore writerFreezePermits;
  private final int maximumFrozenWriters;
  private final Object writerAdmission = new Object();
  private final java.util.Map<Long, FrozenWriter> frozenWriters = new java.util.HashMap<>();
  private static final class FrozenWriter {
    private final byte[] intent;
    private final DatacenterAsyncPacketWriteContext context;
    private FrozenWriter(byte[] intent, DatacenterAsyncPacketWriteContext context) {
      this.intent = intent;
      this.context = context;
    }
  }

  private final java.util.concurrent.ConcurrentMap<Long, DatacenterAsyncDeliveryStage> stages =
      new java.util.concurrent.ConcurrentHashMap<>();
  private final java.util.concurrent.Semaphore stagePermits =
      new java.util.concurrent.Semaphore(64);

  DatacenterAsyncDeliveryStage openDeliveryStage(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      byte[] grant) throws IOException {
    return openDeliveryStage(intent, grant, null);
  }

  DatacenterAsyncDeliveryStage openDeliveryStage(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      byte[] grant, java.io.Closeable transport) throws IOException {
    if (stopping || !worker.isAlive() || installedEpoch == 0 || !stagePermits.tryAcquire()) {
      throw new IOException("Delivery receiver not ready or staging concurrency exhausted");
    }
    var released = new java.util.concurrent.atomic.AtomicBoolean();
    Runnable release = () -> {
      if (released.compareAndSet(false, true)) {
        stagePermits.release();
      }
    };
    var holder = new java.util.concurrent.atomic.AtomicReference<DatacenterAsyncDeliveryStage>();
    boolean returned = false;
    try (var volumes = service.getDataNode().getFSDataset().getFsVolumeReferences()) {
      if (intent == null || intent.getMembers().size() != 1) {
        throw new IOException("Delivery receiver needs one exact native target");
      }
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(intent.getMembers().get(0).getStorageId())) {
          continue;
        }
        var held = volume.obtainReference();
        DatacenterAsyncDeliveryStage stage;
        try {
          stage = DatacenterAsyncDeliveryStage.open(service.getDataNode(), guard, boot,
              intent, grant, held, () -> {
                var owned = holder.get();
                if (owned != null) {
                  stages.remove(intent.getCapacity().getBlockId(), owned);
                }
                release.run();
              }, transport);
        } catch (IOException failure) {
          held.close();
          throw failure;
        }
        holder.set(stage);
        if (stages.putIfAbsent(intent.getCapacity().getBlockId(), stage) != null || stopping) {
          stage.close();
          throw new IOException("Delivery receiver already owns this block or is stopping");
        }
        returned = true;
        return stage;
      }
      throw new IOException("No matching native delivery storage");
    } finally {
      if (!returned) {
        release.run();
      }
    }
  }

  private final java.util.concurrent.ThreadPoolExecutor deliveryWorkers =
      new java.util.concurrent.ThreadPoolExecutor(0, 2, 30, java.util.concurrent.TimeUnit.SECONDS,
          new java.util.concurrent.SynchronousQueue<>(), task -> {
            Thread thread = new Thread(task, "AsyncDeliverySource");
            thread.setDaemon(true);
            return thread;
          });

  private final java.util.Set<DatacenterAsyncDeliverySender.Cancellation> sourceJobs =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  byte[] deliverSealed(org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand
      command) throws IOException {
    if (stopping || installedEpoch == 0 || !worker.isAlive()) {
      throw new IOException("Native source authority is not ready");
    }
    long remaining = Math.min(30000, command.getDeadline() - Time.now());
    if (remaining <= 0) {
      throw new IOException("Delivery command deadline expired");
    }
    java.util.concurrent.Future<byte[]> future;
    var cancellation = new DatacenterAsyncDeliverySender.Cancellation();
    sourceJobs.add(cancellation);
    try {
      future = deliveryWorkers.submit(() -> DatacenterAsyncDeliverySender.send(
          service.getDataNode(), guard, boot, command, cancellation, this::capturePrefix));
    } catch (java.util.concurrent.RejectedExecutionException full) {
      sourceJobs.remove(cancellation);
      throw new IOException("Native source delivery capacity exhausted", full);
    }
    try {
      return future.get(remaining, java.util.concurrent.TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      future.cancel(true);
      cancellation.close();
      Thread.currentThread().interrupt();
      throw new IOException("Native delivery command interrupted", interrupted);
    } catch (java.util.concurrent.TimeoutException expired) {
      future.cancel(true);
      cancellation.close();
      throw new IOException("Native delivery command timed out", expired);
    } catch (java.util.concurrent.ExecutionException failed) {
      throw new IOException("Native source delivery failed", failed.getCause());
    } finally {
      sourceJobs.remove(cancellation);
    }
  }

  org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead capturePrefix(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent source,
      byte[] encodedGrant, org.apache.hadoop.hdfs.protocol.ExtendedBlock prefix,
      byte[] expected, long deadline) throws IOException {
    if (stopping || installedEpoch == 0 || !worker.isAlive()) {
      throw new IOException("Native prefix capture authority is not ready");
    }
    var dn = service.getDataNode();
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(
        service.getBlockPoolId(), encodedGrant,
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .BOUND_SOURCE_INSPECTION_GRANT);
    grant.requirePipelineIntent(source);
    boolean frozen;
    synchronized (writerAdmission) {
      frozen = frozenWriters.containsKey(prefix.getBlockId());
    }
    if (frozen) {
      return captureFrozenPrefix(source, grant, prefix, expected, deadline);
    }
    var context = writers.get(prefix.getBlockId());
    if (context == null || !java.util.Arrays.equals(context.getRequest().getIntent().toBytes(),
        source.toBytes())) {
      throw new IOException("No exact live writer context for confirmed-prefix capture");
    }
    var cancellation = new DatacenterAsyncDeliverySender.Cancellation();
    cancellation.start();
    try (var retained = context.retain();
        var lease = guard.acquireMutation(grant.getClaims().getEpoch(), cancellation::close)) {
      return dn.getFSDataset().pinDatacenterAsyncPrefixRead(prefix, context, grant, expected,
          Math.min(deadline, grant.getExpiresAt()), () -> {
            lease.check();
            if (stopping) {
              throw new IOException("Native prefix capture stopped");
            }
          });
    } finally {
      cancellation.finish();
    }
  }

  private org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead captureFrozenPrefix(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent source,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.protocol.ExtendedBlock prefix, byte[] digest, long deadline)
      throws IOException {
    var dn = service.getDataNode();
    String pool = service.getBlockPoolId();
    var member = source.getMembers().stream().filter(m ->
        m.getDatanodeUuid().equals(dn.getDatanodeUuid())).findFirst()
        .orElseThrow(() -> new IOException("Frozen source grant does not name this DataNode"));
    var cancel = new DatacenterAsyncDeliverySender.Cancellation();
    cancel.start();
    try (var lease = guard.acquireMutation(grant.getClaims().getEpoch(), cancel::close)) {
      var target = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
          member.getDatanodeUuid(), member.getStorageId());
      DatacenterAsyncStorageLayout.requireWriterFreezeSource(dn, member.getStorageId(), source);
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool, member.getStorageId(), guard);
      return dn.getFSDataset().pinDatacenterAsyncFrozenPrefix(prefix, source, grant,
          member.getStorageId(), digest, Math.min(deadline, grant.getExpiresAt()), () -> {
            lease.check();
            grant.requireScope(source.getFileId(), source.getCapacity(),
                grant.getClaims().getEpoch(), source.getStreamId(), source.getContractDigest(),
                target, false);
            if (stopping) {
              throw new IOException("Frozen prefix capture stopped");
            }
            requireFrozenInspection(source);
          });
    } finally {
      cancel.finish();
    }
  }

  byte[] inspectRetirementStatus(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncRetirementCommand.Request request) throws IOException {
    var command = request.getCommand();
    var target = command.getTarget();
    var intent = target.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var member = intent.getMembers().get(0);
    var dn = service.getDataNode();
    if (stopping || !worker.isAlive() || installedEpoch == 0 || observationNonce == null
        || !pool.equals(service.getBlockPoolId())
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getBootId().equals(boot) || !target.getObservation().equals(observationNonce)) {
      throw new IOException("Retirement command belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_STATUS_GRANT);
    grant.requireRetirementStatus(command);
    try (var lease = guard.acquireMutation(intent.getAuthorityEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireRetirementStatus(command);
        if (stopping || !target.getObservation().equals(observationNonce)) {
          throw new IOException("Retirement command lifecycle changed");
        }
      };
      check.check();
      long deadline = Math.min(grant.getExpiresAt(), Time.now() + 30000);
      var status = dn.getFSDataset().inspectDatacenterAsyncRetirementStatus(command, grant,
          deadline, check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncRetirementStatusReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
              .retirementStatusReceipt(status), grant, deadline);
      check.check();
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus
          .Response(status, receipt).toBytes();
    }
  }

  byte[] quarantineRetirement(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncRetirementCommand.Request request) throws IOException {
    var command = request.getCommand();
    var target = command.getTarget();
    var intent = target.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var member = intent.getMembers().get(0);
    var dn = service.getDataNode();
    if (stopping || !worker.isAlive() || installedEpoch == 0 || observationNonce == null
        || !pool.equals(service.getBlockPoolId())
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getBootId().equals(boot) || !target.getObservation().equals(observationNonce)) {
      throw new IOException("Retirement command belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_QUARANTINE_GRANT);
    grant.requireRetirementCommand(command);
    try (var lease = guard.acquireMutation(intent.getAuthorityEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireRetirementCommand(command);
        if (stopping || !target.getObservation().equals(observationNonce)) {
          throw new IOException("Retirement command lifecycle changed");
        }
      };
      check.check();
      long deadline = Math.min(grant.getExpiresAt(), Time.now() + 30000);
      dn.getFSDataset().quarantineDatacenterAsyncRetirement(command, grant, deadline, check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncQuarantinedReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
              .retirementQuarantinedReceipt(command), grant, deadline);
      check.check();
      return receipt;
    }
  }

  byte[] cancelRetirement(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncRetirementCommand.Request request) throws IOException {
    var command = request.getCommand();
    var target = command.getTarget();
    var intent = target.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var member = intent.getMembers().get(0);
    var dn = service.getDataNode();
    if (stopping || !worker.isAlive() || installedEpoch == 0 || observationNonce == null
        || !pool.equals(service.getBlockPoolId())
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getBootId().equals(boot) || !target.getObservation().equals(observationNonce)) {
      throw new IOException("Retirement command belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_CANCEL_GRANT);
    grant.requireRetirementCancellation(command);
    try (var lease = guard.acquireMutation(intent.getAuthorityEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireRetirementCancellation(command);
        if (stopping || !target.getObservation().equals(observationNonce)) {
          throw new IOException("Retirement command lifecycle changed");
        }
      };
      check.check();
      long deadline = Math.min(grant.getExpiresAt(), Time.now() + 30000);
      dn.getFSDataset().cancelDatacenterAsyncRetirement(command, grant, deadline, check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncCancelledReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
              .retirementCancelledReceipt(command), grant, deadline);
      check.check();
      return receipt;
    }
  }

  void prepareBlockRelease(byte[] encoded) throws IOException {
    applyBlockRelease(encoded, false);
  }

  byte[] purgeBlockRelease(byte[] encoded) throws IOException {
    return applyBlockRelease(encoded, true);
  }

  private byte[] applyBlockRelease(byte[] encoded, boolean purge) throws IOException {
    var dn = service.getDataNode();
    String pool = service.getBlockPoolId();
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, encoded,
        DatacenterAsyncProof.Purpose.BLOCK_RELEASE_GRANT);
    var claims = grant.getClaims();
    var block = claims.getBlock();
    String storage = claims.getTargets().get(0).getStorageId();
    var local = new DatacenterAsyncProof.Target(dn.getDatanodeUuid(), storage);
    long epoch = claims.getEpoch();
    try (var lease = guard.acquireMutation(epoch, () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        if (stopping || !worker.isAlive() || epoch != installedEpoch) {
          throw new IOException("Block release requires the current DataNode installation");
        }
        grant.requireBlockRelease(claims.getFileId(), block, epoch, local, boot, observationNonce);
      };
      check.check();
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool, storage, guard);
      if (purge) {
        dn.getFSDataset().purgeDatacenterAsyncBlockRelease(grant, check);
        check.check();
        return keys.get(pool).generateDatacenterAsyncBlockReleasedReceipt(grant);
      }
      dn.getFSDataset().prepareDatacenterAsyncBlockRelease(grant, check);
      check.check();
      return null;
    }
  }

  byte[] reclaimRetirement(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncRetirementCommand.Request request) throws IOException {
    var command = request.getCommand();
    var target = command.getTarget();
    var intent = target.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var member = intent.getMembers().get(0);
    var dn = service.getDataNode();
    if (stopping || !worker.isAlive() || installedEpoch == 0 || observationNonce == null
        || !pool.equals(service.getBlockPoolId())
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getBootId().equals(boot) || !target.getObservation().equals(observationNonce)) {
      throw new IOException("Retirement command belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_RECLAIM_GRANT);
    grant.requireRetirementReclamation(command);
    try (var lease = guard.acquireMutation(intent.getAuthorityEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireRetirementReclamation(command);
        if (stopping || !target.getObservation().equals(observationNonce)) {
          throw new IOException("Retirement command lifecycle changed");
        }
      };
      check.check();
      long deadline = Math.min(grant.getExpiresAt(), Time.now() + 30000);
      dn.getFSDataset().reclaimDatacenterAsyncRetirement(command, grant, deadline, check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncReclaimedReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
              .retirementReclaimedReceipt(command), grant, deadline);
      check.check();
      return receipt;
    }
  }

  byte[] inspectRetirement(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncRetirementInspection.Request request) throws IOException {
    var inspection = request.getInspection();
    var intent = inspection.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var member = intent.getMembers().get(0);
    var dn = service.getDataNode();
    if (stopping || installedEpoch == 0 || observationNonce == null
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getBootId().equals(boot)
        || !inspection.getObservation().equals(observationNonce)) {
      throw new IOException("Retirement inspection belongs to another DN boot/observation");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .RETIREMENT_INSPECTION_GRANT);
    grant.requireRetirementInspection(inspection);
    try (var lease = guard.acquireMutation(intent.getAuthorityEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireRetirementInspection(inspection);
        if (stopping || !inspection.getObservation().equals(observationNonce)) {
          throw new IOException("Retirement inspection lifecycle changed");
        }
      };
      check.check();
      byte[] fingerprint = dn.getFSDataset().inspectDatacenterAsyncRetirement(inspection, grant,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncRetirementReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.retirementStateReceipt(
              inspection, fingerprint), grant, Math.min(grant.getExpiresAt(), Time.now() + 30000));
      check.check();
      return receipt;
    }
  }

  byte[] inspectExistingDelivery(
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest request,
      java.io.Closeable transport) throws IOException {
    var intent = request.getIntent();
    String pool = intent.getCapacity().getBlockPoolId();
    var purpose = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .fromBytes(request.getGrant()).getClaims().getPurpose();
    if (purpose != org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
        .DELIVERY_FINALIZED_GRANT && purpose != org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT) {
      return null; // Stage-only grants never inspect or publish native replicas.
    }
    if (stopping || installedEpoch == 0 || observationNonce == null) {
      throw new IOException("Native delivery inspection authority is not ready");
    }
    var dn = service.getDataNode();
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(), purpose);
    var member = intent.getMembers().get(0);
    grant.requireDeliveryReceiver(intent, dn.getDatanodeUuid(), member.getStorageId(), boot);
    try (var lease = guard.acquireMutation(grant.getClaims().getEpoch(), transport::close)) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requirePipelineIntent(intent);
        if (stopping) {
          throw new IOException("Native inspection lifecycle stopped");
        }
      };
      check.check();
      var actual = dn.getFSDataset().inspectExistingDatacenterAsyncDelivery(intent, grant,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      if (actual == null) {
        return null;
      }
      check.check();
      var observed = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
          member.getDatanodeUuid(), member.getStorageId(), observationNonce);
      boolean prefix = purpose == org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
          .Purpose.DELIVERY_PREFIX_GRANT;
      var claim = prefix ? org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
          .deliveryPrefixReceipt(intent, actual.getContentDigest(), observed)
              : org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
                  .deliveryFinalizedReceipt(intent, actual.getContentDigest(), observed);
      byte[] receipt = prefix ? keys.get(pool).generateDatacenterAsyncPrefixDeliveryReceipt(claim,
          grant, Time.now() + 30000) : keys.get(pool).generateDatacenterAsyncDeliveryReceipt(claim,
              grant, Time.now() + 30000);
      check.check();
      return receipt;
    }
  }

  byte[] publishPrefixDelivery(DatacenterAsyncDeliveryStage stage) throws IOException {
    if (stopping || observationNonce == null || installedEpoch == 0) {
      throw new IOException("No current native installation for prefix delivery");
    }
    return stage.publishPrefixReceipt(service.getDataNode(), observationNonce, Time.now() + 30000);
  }

  byte[] publishDelivery(DatacenterAsyncDeliveryStage stage) throws IOException {
    if (stopping || observationNonce == null || installedEpoch == 0) {
      throw new IOException("No current native installation observation for delivery");
    }
    return stage.publishFinalized(service.getDataNode(), observationNonce, Time.now() + 30000);
  }

  DatacenterAsyncPacketWriteContext openPacketWriter(
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest request,
      java.io.Closeable client) throws IOException {
    if (stopping || !worker.isAlive() || installedEpoch == 0) {
      throw new IOException("Native async packet lifecycle is not bootstrapped");
    }
    long block = request.getIntent().getCapacity().getBlockId();
    boolean resume = request.isResume();
    if (resume && !service.getDataNode().getConf().getBoolean(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_TRANSITION_ENABLED, false)) {
      throw new IOException("Recovered writer admission is disabled");
    }
    if (!resume) {
      synchronized (writerAdmission) {
        if (frozenWriters.containsKey(block)) {
          throw new IOException("Async writer attempt is locally frozen for recovery");
        }
      }
    }
    var holder = new java.util.concurrent.atomic.AtomicReference<
        DatacenterAsyncPacketWriteContext>();
    DatacenterAsyncPacketWriteContext context = DatacenterAsyncPacketWriteContext.open(
        service.getDataNode(), guard, boot, request, client, () -> {
          var owned = holder.get();
          if (owned != null) {
            writers.remove(block, owned);
          }
        });
    holder.set(context);
    try {
      FrozenWriter frozen;
      synchronized (writerAdmission) {
        frozen = frozenWriters.get(block);
        if (!resume) {
          DatacenterAsyncStorageLayout.requireNoWriterTransition(service.getDataNode(),
              request.getIntent().getCapacity().getBlockPoolId(), request.getWrite().getStorageId(),
              block);
        } else if (frozen != null) {
          if (java.util.Arrays.equals(frozen.intent, request.getIntent().toBytes())) {
            throw new IOException("Resumed writer attempt is locally frozen for recovery");
          }
          if (frozen.context != null) {
            frozen.context.requireDrainedWriter();
          }
        }
        if (stopping || (!resume && frozen != null)
            || writers.putIfAbsent(block, context) != null) {
          throw new IOException("Async writer exists, is locally frozen, or lifecycle is stopping");
        }
      }
      if (resume) {
        var dn = service.getDataNode();
        DatacenterAsyncStorageLayout.requireGuardedStorage(dn,
            request.getIntent().getCapacity().getBlockPoolId(), request.getWrite().getStorageId(),
            guard);
        dn.getFSDataset().pinDatacenterAsyncResumedWriter(context, boot,
            frozen == null ? null : frozen.intent);
        context.check();
        synchronized (writerAdmission) {
          // The pinned resume state is durable. Its transition marker now fences the
          // original attempt even if the recovered connection fails or this DN restarts.
          frozenWriters.remove(block, frozen);
        }
      }
    } catch (IOException | RuntimeException failure) {
      try {
        context.close();
      } catch (IOException closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
    return context;
  }

  /**
   * Internal local freeze/drain primitive, NOT a remotely authorized recovery RPC.
   * Future caller must authenticate committed NN recovery authority before invoking it.
   * No new writer admission is enabled here, and no proof/receipt is returned.
   */
  void freezePacketWriterLocally(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent expected,
      long waitMillis) throws IOException {
    freezePacketWriterLocally(expected, waitMillis, false);
  }

  private void freezePacketWriterLocally(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent expected,
      long waitMillis, boolean rebootFenced) throws IOException {
    if (expected == null || waitMillis <= 0 || waitMillis > 30000 || stopping
        || !service.getBlockPoolId().equals(expected.getCapacity().getBlockPoolId())) {
      throw new IOException("Invalid local writer freeze scope or lifecycle");
    }
    var member = expected.getMembers().stream().filter(m ->
        m.getDatanodeUuid().equals(service.getDataNode().getDatanodeUuid())).findFirst()
        .orElseThrow(() -> new IOException("Local writer barrier changes DN identity"));
    boolean ownBoot = member.getBootId().equals(boot);
    if (ownBoot == rebootFenced) {
      throw new IOException("Local writer barrier mode does not match historical/current boot");
    }
    long block = expected.getCapacity().getBlockId();
    byte[] encoded = expected.toBytes();
    FrozenWriter frozen;
    synchronized (writerAdmission) {
      DatacenterAsyncStorageLayout.requireWriterFreezeSource(service.getDataNode(),
          member.getStorageId(), expected);
      if (rebootFenced && writers.get(block) != null) {
        throw new IOException(
            "Current incarnation writer exists; reboot barrier must not cancel it");
      }
      frozen = frozenWriters.get(block);
      if (frozen != null && !java.util.Arrays.equals(encoded, frozen.intent)) {
        throw new IOException("A different local writer recovery freeze owns this block");
      }
      if (frozen == null) {
        if (frozenWriters.size() >= maximumFrozenWriters) {
          throw new IOException("Local writer freeze head limit reached; existing heads retained");
        }
        var current = writers.get(block);
        if (current != null && !java.util.Arrays.equals(encoded,
            current.getRequest().getIntent().toBytes())) {
          throw new IOException("Local writer freeze changes the current exact attempt");
        }
        frozen = new FrozenWriter(encoded, current);
        frozenWriters.put(block, frozen); // BEFORE cancellation; retained on timeout/error.
      }
    }
    if (frozen.context != null) {
      frozen.context.cancelAndAwaitDrain(waitMillis); // No admission lock during IO/drain.
    }
  }

  byte[] freezeWriter(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterFreeze.Request request) throws IOException {
    var command = request.getCommand();
    var dn = service.getDataNode();
    String pool = command.getIntent().getCapacity().getBlockPoolId();
    if (stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !command.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !command.getBoot().equals(boot) || !command.getObservation().equals(observationNonce)) {
      throw new IOException("Writer freeze belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .WRITER_FREEZE_GRANT);
    grant.requireWriterFreeze(command);
    if (!writerFreezePermits.tryAcquire()) {
      throw new IOException("Writer freeze concurrency exhausted; retry later");
    }
    try (var lease = guard.acquireMutation(command.getEpoch(), () -> { })) {
      lease.check();
      long remaining = Math.min(command.getWaitMillis(), grant.getExpiresAt() - Time.now());
      if (remaining <= 0) {
        throw new IOException("Writer freeze grant expired before drain");
      }
      if (command.isRebootFenced()) {
        // Old boot cannot retain native mutations while this guard owns the same storage root.
        DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
            command.getReceiver().getStorageId(), guard);
        lease.check();
      }
      freezePacketWriterLocally(command.getIntent(), remaining, command.isRebootFenced());
      lease.check();
      grant.requireWriterFreeze(command);
      DatacenterAsyncStorageLayout.requireWriterFreezeSource(dn,
          command.getReceiver().getStorageId(), command.getIntent());
      if (stopping || !command.getObservation().equals(observationNonce)) {
        throw new IOException("Writer freeze lifecycle changed during drain");
      }
      byte[] receipt = keys.get(pool).generateDatacenterAsyncDrainedReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.writerFreeze(command,
              true), grant, grant.getExpiresAt());
      lease.check();
      grant.requireWriterFreeze(command);
      return receipt;
    } finally {
      writerFreezePermits.release(); // Server lifetime, never the caller's RPC timeout.
    }
  }

  private void requireWriterTransitionExclusion(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze scope)
      throws IOException {
    synchronized (writerAdmission) {
      long block = scope.getIntent().getCapacity().getBlockId();
      var current = writers.get(block);
      var frozen = frozenWriters.get(block);
      if (current != null && (frozen == null || current != frozen.context
          || !java.util.Arrays.equals(frozen.intent, scope.getIntent().toBytes()))) {
        throw new IOException("Writer transition refuses a different current writer");
      }
      if (current != null) {
        current.requireDrainedWriter();
      }
    }
  }

  byte[] inspectWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    var dn = service.getDataNode();
    String pool = scope.getIntent().getCapacity().getBlockPoolId();
    if (!dn.getConf().getBoolean(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_TRANSITION_ENABLED, false)
        || stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !scope.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !scope.getBoot().equals(boot) || !scope.getObservation().equals(observationNonce)) {
      throw new IOException("Adopted-status disabled or belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .WRITER_ADOPTED_STATUS_GRANT);
    grant.requireWriterAdoptionStatus(command, null);
    try (var lease = guard.acquireMutation(scope.getEpoch(), () -> { })) {
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          scope.getReceiver().getStorageId(), guard);
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireWriterAdoptionStatus(command, null);
        if (stopping || !scope.getBoot().equals(boot)
            || !scope.getObservation().equals(observationNonce)) {
          throw new IOException("Adopted-status lifecycle changed");
        }
        requireWriterTransitionExclusion(scope);
      };
      check.check();
      byte[] state = dn.getFSDataset().inspectDatacenterAsyncWriterAdoption(command,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      check.check();
      byte[] fingerprint = org.apache.hadoop.hdfs.security.token.block
          .DatacenterAsyncWriterInspection.hash(state);
      byte[] receipt = keys.get(pool).generateDatacenterAsyncAdoptedStatusReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.writerAdoptionStatus(
              command, fingerprint), grant, grant.getExpiresAt());
      check.check();
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus(
          state, receipt).toBytes();
    }
  }

  byte[] beginWriterPublication(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterPublicationCommand.Request request) throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    var dn = service.getDataNode();
    String pool = scope.getIntent().getCapacity().getBlockPoolId();
    if (!dn.getConf().getBoolean(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_TRANSITION_ENABLED, false)
        || stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !scope.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !scope.getBoot().equals(boot) || !scope.getObservation().equals(observationNonce)) {
      throw new IOException("Writer publication disabled or belongs to another DN lifecycle");
    }
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        request.getGrant(), org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
            .Purpose.WRITER_PUBLICATION_GRANT);
    grant.requireWriterPublication(command);
    try (var lease = guard.acquireMutation(scope.getEpoch(), () -> { })) {
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          scope.getReceiver().getStorageId(), guard);
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireWriterPublication(command);
        if (stopping || !scope.getBoot().equals(boot)
            || !scope.getObservation().equals(observationNonce)) {
          throw new IOException("Writer publication lifecycle changed");
        }
        requireWriterTransitionExclusion(scope);
      };
      check.check();
      byte[] result = dn.getFSDataset().beginDatacenterAsyncWriterPublication(command, grant,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      check.check();
      return result;
    }
  }

  void finishWriterPublication(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterPublicationCommand.Request request, boolean resume) throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    var dn = service.getDataNode();
    String pool = scope.getIntent().getCapacity().getBlockPoolId();
    if (!dn.getConf().getBoolean(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_TRANSITION_ENABLED, false)
        || stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !scope.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())) {
      throw new IOException("Writer activation is disabled or belongs to another DataNode");
    }
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        request.getGrant(), resume
            ? org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
                .Purpose.WRITER_RESUME_GRANT
            : org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
                .Purpose.WRITER_ACTIVATION_GRANT);
    byte[] binding = grant.getClaims().getContentDigest();
    if (!resume) {
      grant.requireWriterActivation(command, binding);
    }
    try (var lease = guard.acquireMutation(scope.getEpoch(), () -> { })) {
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          scope.getReceiver().getStorageId(), guard);
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        if (!resume) {
          grant.requireWriterActivation(command, binding);
        }
        if (stopping || !scope.getBoot().equals(boot)
            || !scope.getObservation().equals(observationNonce)) {
          throw new IOException("Writer activation belongs to another DataNode lifecycle");
        }
        requireWriterTransitionExclusion(scope);
      };
      if (resume) {
        dn.getFSDataset().persistDatacenterAsyncWriterResume(command, grant, check);
      } else {
        dn.getFSDataset().activateDatacenterAsyncWriter(command, grant, check);
      }
    }
  }

  byte[] beginWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    return executeWriterAdoption(request, false);
  }

  byte[] commitWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    return executeWriterAdoption(request, true);
  }

  private byte[] executeWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request, boolean commit) throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    var dn = service.getDataNode();
    String pool = scope.getIntent().getCapacity().getBlockPoolId();
    if (!dn.getConf().getBoolean(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_TRANSITION_ENABLED, false)
        || stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !scope.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !scope.getBoot().equals(boot) || !scope.getObservation().equals(observationNonce)) {
      throw new IOException("Writer adoption disabled or belongs to another DN lifecycle");
    }
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        request.getGrant(), org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
            .Purpose.WRITER_ADOPTION_GRANT);
    grant.requireWriterAdoption(command);
    try (var lease = guard.acquireMutation(scope.getEpoch(), () -> { })) {
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          scope.getReceiver().getStorageId(), guard);
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireWriterAdoption(command);
        if (stopping || !scope.getBoot().equals(boot)
            || !scope.getObservation().equals(observationNonce)) {
          throw new IOException("Writer adoption lifecycle changed");
        }
        requireWriterTransitionExclusion(scope);
      };
      check.check();
      long deadline = Math.min(grant.getExpiresAt(), Time.now() + 30000);
      byte[] result = commit
          ? dn.getFSDataset().commitDatacenterAsyncWriterAdoption(command, grant, deadline, check)
          : dn.getFSDataset().beginDatacenterAsyncWriterAdoption(command, grant, deadline, check);
      check.check();
      return result; // Not a MAC receipt and not physical adoption completion.
    }
  }

  byte[] prepareWriterTransition(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterTransitionCommand.Request request) throws IOException {
    var command = request.getCommand();
    var scope = command.getScope();
    var dn = service.getDataNode();
    String pool = scope.getIntent().getCapacity().getBlockPoolId();
    if (stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !scope.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !scope.getBoot().equals(boot) || !scope.getObservation().equals(observationNonce)) {
      throw new IOException("Writer transition belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .WRITER_TRANSITION_PREPARE_GRANT);
    grant.requireWriterTransition(command, null);
    try (var lease = guard.acquireMutation(scope.getEpoch(), () -> { })) {
      lease.check();
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          scope.getReceiver().getStorageId(), guard);
      var decision = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
          .fromBytes(command.getDecision());
      boolean imported = decision.isReplacement()
          && java.util.Arrays.equals(scope.getIntent().toBytes(),
              decision.replacementPrefixIntent().toBytes());
      if (!imported && !DatacenterAsyncStorageLayout.hasSelectedWriterTransition(dn, pool,
          scope.getReceiver().getStorageId(), scope.getIntent().getCapacity())) {
        long remaining = Math.min(scope.getWaitMillis(), grant.getExpiresAt() - Time.now());
        freezePacketWriterLocally(scope.getIntent(), remaining, scope.isRebootFenced());
      }
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireWriterTransition(command, null);
        if (stopping || !scope.getObservation().equals(observationNonce)) {
          throw new IOException("Writer transition lifecycle changed");
        }
        requireWriterTransitionExclusion(scope);
      };
      check.check();
      byte[] marker = dn.getFSDataset().prepareDatacenterAsyncWriterTransition(command, grant,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      check.check();
      byte[] receipt = keys.get(pool).generateDatacenterAsyncWriterPreparedReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.writerTransition(
              command, marker), grant, grant.getExpiresAt());
      check.check();
      return receipt;
    }
  }

  private void requireFrozenInspection(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    synchronized (writerAdmission) {
      long block = intent.getCapacity().getBlockId();
      var frozen = frozenWriters.get(block);
      if (frozen == null || !java.util.Arrays.equals(frozen.intent, intent.toBytes())
          || (writers.get(block) != null && writers.get(block) != frozen.context)) {
        throw new IOException("Writer inspection requires the exact retained, drained local fence");
      }
      if (frozen.context != null) {
        frozen.context.requireDrainedWriter();
      }
    }
  }

  byte[] inspectWriter(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Request request)
      throws IOException {
    var command = request.getCommand();
    var barrier = command.getBarrier();
    var dn = service.getDataNode();
    String pool = barrier.getIntent().getCapacity().getBlockPoolId();
    if (stopping || !worker.isAlive() || installedEpoch == 0
        || !pool.equals(service.getBlockPoolId())
        || !barrier.getReceiver().getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !barrier.getBoot().equals(boot) || !barrier.getObservation().equals(observationNonce)) {
      throw new IOException("Writer inspection belongs to another DN lifecycle");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    var grant = keys.verifyDatacenterAsyncProof(pool, request.getGrant(),
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose
            .WRITER_INSPECTION_GRANT);
    grant.requireWriterInspection(command, null);
    try (var lease = guard.acquireMutation(barrier.getEpoch(), () -> { })) {
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        lease.check();
        grant.requireWriterInspection(command, null);
        if (stopping || !barrier.getObservation().equals(observationNonce)) {
          throw new IOException("Writer inspection lifecycle changed");
        }
        requireFrozenInspection(barrier.getIntent());
      };
      check.check();
      DatacenterAsyncStorageLayout.requireWriterFreezeSource(dn,
          barrier.getReceiver().getStorageId(), barrier.getIntent());
      DatacenterAsyncStorageLayout.requireGuardedStorage(dn, pool,
          barrier.getReceiver().getStorageId(), guard);
      var result = dn.getFSDataset().inspectDatacenterAsyncFrozenWriter(command,
          Math.min(grant.getExpiresAt(), Time.now() + 30000), check);
      check.check();
      DatacenterAsyncStorageLayout.requireWriterFreezeSource(dn,
          barrier.getReceiver().getStorageId(), barrier.getIntent());
      byte[] receipt = keys.get(pool).generateDatacenterAsyncWriterInspectionReceipt(
          org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.writerInspection(
              command, result.digest()), grant, grant.getExpiresAt());
      check.check();
      return result.signed(receipt).toBytes();
    }
  }

  int writerFreezeAvailableForTests() {
    return writerFreezePermits.availablePermits();
  }

  DatacenterAsyncPacketWriteContext packetWriterForTests(long block) throws IOException {
    var writer = writers.get(block);
    if (writer == null) {
      throw new IOException("No local packet writer");
    }
    return writer;
  }

  byte[] checkpointPrefix(org.apache.hadoop.hdfs.protocol.ExtendedBlock prefix,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      boolean sync, long deadline, String boundary) throws IOException {
    var writer = writers.get(prefix.getBlockId());
    if (writer == null || stopping) {
      throw new IOException("No active native writer for prefix checkpoint");
    }
    try (var reference = writer.retain()) {
      grant.requirePipelineIntent(writer.getRequest().getIntent());
      return service.getDataNode().getFSDataset().checkpointDatacenterAsyncPrefix(prefix,
          writer, grant, sync, deadline, boundary);
    }
  }

  long getRequests() {
    return requests.get();
  }

  DatacenterAsyncAuthorityController(BPOfferService service, DatacenterAsyncEpochGuard guard)
      throws IOException {
    this.service = service;
    this.guard = guard;
    guard.requireOwner(service.getBlockPoolId(), service.getDataNode().getDatanodeUuid());
    var configuration = service.getDataNode().getConf();
    int concurrency = configuration.getInt(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_FREEZE_MAX_CONCURRENT, 2);
    maximumFrozenWriters = configuration.getInt(
        DatacenterConfigKeys.DATANODE_ASYNC_WRITER_FREEZE_MAX_FROZEN_BLOCKS, 1024);
    if (concurrency < 1 || concurrency > 64 || maximumFrozenWriters < 1
        || maximumFrozenWriters > 1000000) {
      throw new IOException("Invalid writer freeze concurrency or retained-head bound");
    }
    writerFreezePermits = new java.util.concurrent.Semaphore(concurrency);
    worker = new Daemon(this);
    worker.setName("AsyncAuthority-" + service.getBlockPoolId());
  }

  DatacenterAsyncEpochGuard getGuard() {
    return guard;
  }

  void start() {
    worker.start();
  }

  long getInstalledEpoch() {
    return installedEpoch;
  }

  long getFailures() {
    return failures.get();
  }

  boolean isAlive() {
    return worker.isAlive();
  }

  byte[] repairPrefix(byte[] grant, org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
      boolean sync, long deadline, String repairId) throws IOException {
    if (stopping || !worker.isAlive() || installedEpoch == 0) {
      throw new IOException("Native async authority lifecycle is not bootstrapped");
    }
    byte[] receipt = new DatacenterAsyncReplicaReceiptService(service.getDataNode(), guard,
        service.getBlockPoolId()).repairPrefix(grant, block, sync, deadline, repairId);
    if (stopping) {
      throw new IOException("Native async authority lifecycle stopped during receipt");
    }
    return receipt;
  }

  byte[] prefixReceipt(byte[] grant, org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
      boolean sync, long deadline, String boundary) throws IOException {
    if (stopping || !worker.isAlive() || installedEpoch == 0) {
      throw new IOException("Native async authority lifecycle is not bootstrapped");
    }
    byte[] receipt = new DatacenterAsyncReplicaReceiptService(service.getDataNode(), guard,
        service.getBlockPoolId()).prefixReceipt(grant, block, sync, deadline, boundary);
    if (stopping) {
      throw new IOException("Native async lifecycle stopped during checkpoint");
    }
    return receipt;
  }

  byte[] finalizedReceipt(byte[] grant, org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
      boolean sync, long deadline) throws IOException {
    return finalizedReceipt(grant, block, sync, deadline, false);
  }

  byte[] finalizedReceipt(byte[] grant, org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
      boolean sync, long deadline, boolean inspectSuccessor) throws IOException {
    if (stopping || !worker.isAlive() || installedEpoch == 0) {
      throw new IOException("Native async authority lifecycle is not bootstrapped");
    }
    byte[] receipt = new DatacenterAsyncReplicaReceiptService(service.getDataNode(), guard,
        service.getBlockPoolId()).finalizedReceipt(grant, block, sync, deadline, boot,
            inspectSuccessor);
    if (stopping) {
      throw new IOException("Native async authority lifecycle stopped during receipt");
    }
    return receipt;
  }

  void requestStop() {
    stopping = true;
    for (var job : sourceJobs) {
      try {
        job.close();
      } catch (IOException failure) {
        DataNode.LOG.info("Native source cancellation needs drain for {}",
            service.getBlockPoolId());
      }
    }
    deliveryWorkers.shutdownNow();
    worker.interrupt(); // Borrowed native RPC proxy stays owned by BPServiceActor.
    synchronized (wakeup) {
      wakeup.notifyAll();
    }
  }

  @Override
  public void run() {
    DatanodeProtocolClientSideTranslatorPB previous = null;
    DatanodeProtocolClientSideTranslatorPB successful = null;
    DatanodeRegistration previousRegistration = null;
    DatanodeRegistration successfulRegistration = null;
    long previousHint = 0;
    long nextAttempt = 0;
    int failuresInRow = 0;
    while (!stopping) {
      DatanodeProtocolClientSideTranslatorPB active = service.getActiveNN();
      DatanodeRegistration registration = service.bpRegistration;
      long hint = service.getAsyncAuthorityEpochHint();
      if (active != previous || registration != previousRegistration || hint > previousHint) {
        previous = active;
        previousRegistration = registration;
        nextAttempt = System.nanoTime();
        failuresInRow = 0;
      }
      previousHint = hint;
      boolean needsBootstrap = installedEpoch == 0 || active != successful
          || registration != successfulRegistration || hint > installedEpoch;
      long now = System.nanoTime();
      if (active != null && registration != null && needsBootstrap && now - nextAttempt >= 0) {
        try {
          String challenge = guard.getBootstrapChallenge();
          requests.incrementAndGet();
          byte[] encoded = active.requestDatacenterAsyncAuthority(registration, challenge,
              Time.now() + 30000, 1);
          if (stopping || service.getActiveNN() != active
              || service.bpRegistration != registration) {
            throw new IOException("Authority channel changed during bootstrap");
          }
          VerifiedAsyncAuthority proof = service.getDataNode().getBlockPoolTokenSecretManager()
              .verifyDatacenterAsyncAuthorityProof(service.getBlockPoolId(), encoded);
          if (hint > 0 && proof.getEpoch() < hint) {
            throw new IOException("Quorum witness is older than current discovery hint");
          }
          guard.installVerifiedAuthority(proof, 5000);
          try (DatacenterAsyncEpochGuard.Lease installed =
              guard.acquireMutation(proof.getEpoch())) {
            installed.check();
            if (stopping || service.getActiveNN() != active
                || service.bpRegistration != registration) {
              throw new IOException("Authority channel changed before DN installation ACK");
            }
            active.confirmDatacenterAsyncInstallation(registration, boot, encoded, 1, 1);
            installed.check();
          }
          if (!stopping && service.getActiveNN() == active
              && service.bpRegistration == registration) {
            observationNonce = challenge;
            installedEpoch = proof.getEpoch();
            successful = active;
            successfulRegistration = registration;
          }
          failuresInRow = 0;
          // A witness is point-in-time, not a lease to renew. Only channel,
          // registration or epoch discovery changes require another quorum probe.
          nextAttempt = System.nanoTime();
        } catch (IOException | RuntimeException failure) {
          if (stopping) {
            break;
          }
          failures.incrementAndGet();
          failuresInRow = Math.min(5, failuresInRow + 1);
          long delay = Math.min(10000L, 250L << failuresInRow);
          delay += ThreadLocalRandom.current().nextLong(Math.max(1, delay / 4));
          nextAttempt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay);
          // Log only the transition, not a per-retry WARN or any proof/key bytes.
          if (failuresInRow == 1) {
            DataNode.LOG.info("Async authority bootstrap unavailable for {}: {}",
                service.getBlockPoolId(), failure.getClass().getSimpleName());
          }
        }
      }
      synchronized (wakeup) {
        if (!stopping) {
          try {
            wakeup.wait(250);
          } catch (InterruptedException interrupted) {
            if (!stopping) {
              Thread.currentThread().interrupt();
              break;
            }
          }
        }
      }
    }
  }

  @Override
  public void close() throws IOException {
    requestStop();
    try {
      worker.join(5000);
      if (!deliveryWorkers.awaitTermination(5000, java.util.concurrent.TimeUnit.MILLISECONDS)) {
        throw new IOException("Source delivery workers have not drained; guard remains owned");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted joining async authority controller", interrupted);
    }
    if (worker.isAlive()) {
      throw new IOException("Async authority controller has not stopped; guard remains owned");
    }
    IOException failure = null;
    for (var stage : stages.values()) {
      try {
        try {
          stage.abortTransport();
        } finally {
          stage.close();
        }
      } catch (IOException problem) {
        if (failure == null) {
          failure = problem;
        } else {
          failure.addSuppressed(problem);
        }
      }
    }
    try {
      guard.close();
    } catch (IOException problem) {
      if (failure == null) {
        failure = problem;
      } else {
        failure.addSuppressed(problem);
      }
    }
    if (failure != null) {
      throw failure;
    }
  }
}
