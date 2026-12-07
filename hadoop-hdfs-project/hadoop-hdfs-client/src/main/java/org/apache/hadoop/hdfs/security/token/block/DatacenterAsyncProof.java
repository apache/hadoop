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

package org.apache.hadoop.hdfs.security.token.block;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.io.WritableUtils;

/**
 * Bounded immutable claims. Decoding is NOT signature validation or write authority.
 * No data operation is exposed. Legacy readers see an expired token with no modes.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncProof {
  public static final int MAX_BYTES = 64 * 1024;
  public static final int MAX_TARGETS = 256;
  static final int SIGNATURE_BYTES = 32;
  private static final int FENCE_KEY = -87;
  private static final int MAGIC = 0x44434131;

  public enum Purpose {
    LOCAL_WRITE_GRANT(1), LOCAL_FINALIZED_RECEIPT(2),
    LOCAL_CONFIRMED_PREFIX_RECEIPT(3), LOCAL_PREFIX_REPAIR_GRANT(4),
    BOUND_WRITE_GRANT(5), BOUND_PREFIX_RECEIPT(6), BOUND_FINALIZED_RECEIPT(7),
    BOUND_REPAIR_GRANT(8), BOUND_SOURCE_INSPECTION_GRANT(9), DELIVERY_STAGE_GRANT(10),
    DELIVERY_FINALIZED_GRANT(11), DELIVERY_FINALIZED_RECEIPT(12),
    SEALED_DELIVERY_DISPATCH_GRANT(13), DELIVERY_PREFIX_GRANT(14),
    DELIVERY_PREFIX_RECEIPT(15), PREFIX_DELIVERY_DISPATCH_GRANT(16),
    IMPORTED_SEALED_SOURCE_GRANT(17), RETIREMENT_INSPECTION_GRANT(18),
    RETIREMENT_STATE_RECEIPT(19), RETIREMENT_QUARANTINE_GRANT(20),
    RETIREMENT_QUARANTINED_RECEIPT(21), RETIREMENT_STATUS_GRANT(22),
    RETIREMENT_STATUS_RECEIPT(23), RETIREMENT_CANCEL_GRANT(24),
    RETIREMENT_CANCELLED_RECEIPT(25), RETIREMENT_RECLAIM_GRANT(26),
    RETIREMENT_RECLAIMED_RECEIPT(27), WRITER_FREEZE_GRANT(28), WRITER_DRAINED_RECEIPT(29),
    WRITER_INSPECTION_GRANT(30), WRITER_INSPECTION_RECEIPT(31),
    WRITER_TRANSITION_PREPARE_GRANT(32), WRITER_TRANSITION_PREPARED_RECEIPT(33),
    WRITER_ADOPTION_GRANT(34), WRITER_ADOPTED_STATUS_GRANT(35),
    WRITER_ADOPTED_STATUS_RECEIPT(36), WRITER_PUBLICATION_GRANT(37),
    WRITER_READY_RECEIPT(38), WRITER_ACTIVATION_GRANT(39), WRITER_RESUME_GRANT(40),
    WRITER_FINALIZED_RECEIPT(41), BLOCK_RELEASE_GRANT(42), BLOCK_RELEASED_RECEIPT(43);
    private final int code;
    Purpose(int code) {
      this.code = code;
    }
    public boolean isGrant() {
      return isWriteGrant() || isRepairGrant() || isSourceInspectionGrant() || isDeliveryGrant()
          || this == SEALED_DELIVERY_DISPATCH_GRANT || this == PREFIX_DELIVERY_DISPATCH_GRANT
          || this == IMPORTED_SEALED_SOURCE_GRANT || this == RETIREMENT_INSPECTION_GRANT
          || this == RETIREMENT_QUARANTINE_GRANT || this == RETIREMENT_STATUS_GRANT
          || this == RETIREMENT_CANCEL_GRANT || this == RETIREMENT_RECLAIM_GRANT
          || this == WRITER_FREEZE_GRANT || this == WRITER_INSPECTION_GRANT
          || this == WRITER_TRANSITION_PREPARE_GRANT
          || this == WRITER_ADOPTION_GRANT || this == WRITER_ADOPTED_STATUS_GRANT
          || this == WRITER_PUBLICATION_GRANT || this == WRITER_ACTIVATION_GRANT
          || this == WRITER_RESUME_GRANT || this == BLOCK_RELEASE_GRANT;
    }
    public boolean isDeliveryGrant() {
      return this == DELIVERY_STAGE_GRANT || this == DELIVERY_FINALIZED_GRANT
          || this == DELIVERY_PREFIX_GRANT;
    }
    public boolean hasContentDigest() {
      return isReceipt() || isDeliveryGrant() || this == SEALED_DELIVERY_DISPATCH_GRANT
          || this == PREFIX_DELIVERY_DISPATCH_GRANT || this == IMPORTED_SEALED_SOURCE_GRANT
          || this == RETIREMENT_INSPECTION_GRANT || this == RETIREMENT_QUARANTINE_GRANT
          || this == RETIREMENT_STATUS_GRANT || this == RETIREMENT_CANCEL_GRANT
          || this == RETIREMENT_RECLAIM_GRANT || this == WRITER_FREEZE_GRANT
          || this == WRITER_INSPECTION_GRANT || this == WRITER_TRANSITION_PREPARE_GRANT
          || this == WRITER_ADOPTION_GRANT || this == WRITER_ADOPTED_STATUS_GRANT
          || this == WRITER_PUBLICATION_GRANT || this == WRITER_ACTIVATION_GRANT
          || this == WRITER_RESUME_GRANT;
    }
    public boolean isReceipt() {
      return isFinalizedReceipt() || this == LOCAL_CONFIRMED_PREFIX_RECEIPT
          || this == BOUND_PREFIX_RECEIPT || this == DELIVERY_FINALIZED_RECEIPT
          || this == DELIVERY_PREFIX_RECEIPT || this == RETIREMENT_STATE_RECEIPT
          || this == RETIREMENT_QUARANTINED_RECEIPT || this == RETIREMENT_STATUS_RECEIPT
          || this == RETIREMENT_CANCELLED_RECEIPT || this == RETIREMENT_RECLAIMED_RECEIPT
          || this == WRITER_DRAINED_RECEIPT || this == WRITER_INSPECTION_RECEIPT
          || this == WRITER_TRANSITION_PREPARED_RECEIPT
          || this == WRITER_ADOPTED_STATUS_RECEIPT || this == WRITER_READY_RECEIPT
          || this == WRITER_FINALIZED_RECEIPT || this == BLOCK_RELEASED_RECEIPT;
    }
    public boolean isIntentBound() {
      return code >= 5;
    }
    public boolean isSourceInspectionGrant() {
      return this == BOUND_SOURCE_INSPECTION_GRANT;
    }
    public boolean isWriteGrant() {
      return this == LOCAL_WRITE_GRANT || this == BOUND_WRITE_GRANT;
    }
    public boolean isRepairGrant() {
      return this == LOCAL_PREFIX_REPAIR_GRANT || this == BOUND_REPAIR_GRANT;
    }
    public boolean isFinalizedReceipt() {
      return this == LOCAL_FINALIZED_RECEIPT || this == BOUND_FINALIZED_RECEIPT;
    }
    static Purpose decode(int code) throws IOException {
      for (Purpose p : values()) {
        if (p.code == code) {
          return p;
        }
      }
      throw new IOException("Unsupported async proof purpose");
    }
  }

  public static final class Target {
    private final String datanodeUuid;
    private final String storageId;
    private final String observationNonce;
    public Target(String datanodeUuid, String storageId) throws IOException {
      this(datanodeUuid, storageId, null);
    }
    public Target(String datanodeUuid, String storageId, String observationNonce)
        throws IOException {
      if (observationNonce != null) {
        try {
          if (!UUID.fromString(observationNonce).toString().equals(observationNonce)) {
            throw new IllegalArgumentException();
          }
        } catch (IllegalArgumentException invalid) {
          throw new IOException("Noncanonical receipt observation nonce", invalid);
        }
      }
      this.observationNonce = observationNonce;
      requireText(datanodeUuid);
      requireText(storageId);
      this.datanodeUuid = datanodeUuid;
      this.storageId = storageId;
    }
    public String getDatanodeUuid() {
      return datanodeUuid;
    }
    public String getStorageId() {
      return storageId;
    }
    public String getObservationNonce() {
      return observationNonce;
    }
  }

  public static final class Claims {
    private final Purpose purpose;
    private final long fileId;
    private final ExtendedBlock block;
    private final long epoch;
    private final String operation;
    private final byte[] contractDigest;
    private final byte[] contentDigest;
    private final byte[] authorityDigest;
    private final boolean sync;
    private final List<Target> targets;

    @SuppressWarnings("checkstyle:ParameterNumber")
    private Claims(Purpose purpose, long fileId, ExtendedBlock block, long epoch,
        String operation, byte[] contractDigest, byte[] contentDigest, boolean sync,
        List<Target> targets) throws IOException {
      this(purpose, fileId, block, epoch, operation, contractDigest, contentDigest, sync,
          targets, null);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private Claims(Purpose purpose, long fileId, ExtendedBlock block, long epoch,
        String operation, byte[] contractDigest, byte[] contentDigest, boolean sync,
        List<Target> targets, byte[] authorityDigest) throws IOException {
      if (purpose == null || fileId <= 0 || block == null || block.getBlockId() == 0
          || block.getGenerationStamp() <= 0 || block.getNumBytes() <= 0 || epoch <= 0
          || contractDigest == null || contractDigest.length != 32 || operation == null
          || targets == null || targets.isEmpty() || targets.size() > MAX_TARGETS
          || (purpose.isIntentBound()
              ? authorityDigest == null || authorityDigest.length != 32 : authorityDigest != null)
          || (purpose.hasContentDigest()
              ? contentDigest == null || contentDigest.length != 32 || targets.size() != 1
              : contentDigest != null)) {
        throw new IOException("Invalid async proof identity/shape");
      }
      requireText(block.getBlockPoolId());
      try {
        if (!UUID.fromString(operation).toString().equals(operation)) {
          throw new IllegalArgumentException();
        }
      } catch (IllegalArgumentException invalid) {
        throw new IOException("Invalid async proof operation UUID", invalid);
      }
      Set<String> uuids = new HashSet<>();
      for (Target target : targets) {
        if (target == null || !uuids.add(target.datanodeUuid)
            || ((purpose.isIntentBound() && purpose.isReceipt())
                != (target.observationNonce != null))) {
          throw new IOException("Duplicate or missing async pipeline DN");
        }
      }
      this.purpose = purpose;
      this.fileId = fileId;
      this.block = new ExtendedBlock(block);
      this.epoch = epoch;
      this.operation = operation;
      this.contractDigest = contractDigest.clone();
      this.contentDigest = contentDigest == null ? null : contentDigest.clone();
      this.authorityDigest = authorityDigest == null ? null : authorityDigest.clone();
      this.sync = sync;
      this.targets = Collections.unmodifiableList(new ArrayList<>(targets));
    }

    public Purpose getPurpose() {
      return purpose;
    }
    public long getFileId() {
      return fileId;
    }
    /** Grant: maximum permitted length; receipt: exact FINALIZED length. */
    public ExtendedBlock getBlock() {
      return new ExtendedBlock(block);
    }
    public long getEpoch() {
      return epoch;
    }
    public String getOperation() {
      return operation;
    }
    public byte[] getContractDigest() {
      return contractDigest.clone();
    }
    public byte[] getAuthorityDigest() {
      return authorityDigest == null ? null : authorityDigest.clone();
    }
    /** Receipt SHA-256 of actual block bytes; absent in a growing-block grant. */
    public byte[] getContentDigest() {
      return contentDigest == null ? null : contentDigest.clone();
    }
    /** Grant: requested minimum; receipt: actual achieved sync, never inferred from finalize. */
    public boolean getSync() {
      return sync;
    }
    /** Ordered full pipeline for a grant; exactly the signing DN/storage for a receipt. */
    public List<Target> getTargets() {
      return targets;
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public static Claims writeGrant(long fileId, ExtendedBlock allocated, long maximumLength,
      long epoch, String operation, byte[] contractDigest, List<Target> pipeline,
      boolean syncRequired) throws IOException {
    if (allocated == null || allocated.getNumBytes() != 0 || maximumLength <= 0) {
      throw new IOException("Async write grant requires an empty allocation and positive bound");
    }
    ExtendedBlock bounded = new ExtendedBlock(allocated);
    bounded.setNumBytes(maximumLength);
    return new Claims(Purpose.LOCAL_WRITE_GRANT, fileId, bounded, epoch, operation,
        contractDigest, null, syncRequired, pipeline);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public static Claims finalizedReceipt(long fileId, ExtendedBlock finalized, long epoch,
      String operation, byte[] contractDigest, byte[] contentDigest, Target target,
      boolean actuallySynced) throws IOException {
    return new Claims(Purpose.LOCAL_FINALIZED_RECEIPT, fileId, finalized, epoch, operation,
        contractDigest, contentDigest, actuallySynced, Collections.singletonList(target));
  }

  /** Source-only checksum/prefix repair, not a packet writer capability. */
  @SuppressWarnings("checkstyle:ParameterNumber")
  public static Claims prefixRepairGrant(long fileId, ExtendedBlock source, long maximumLength,
      long epoch, String stream, byte[] contractDigest, List<Target> pipeline,
      boolean syncRequired) throws IOException {
    if (source == null || maximumLength <= 0 || source.getNumBytes() < 0
        || source.getNumBytes() > maximumLength) {
      throw new IOException("Invalid protected prefix repair bound");
    }
    ExtendedBlock bounded = new ExtendedBlock(source);
    bounded.setNumBytes(maximumLength);
    return new Claims(Purpose.LOCAL_PREFIX_REPAIR_GRANT, fileId, bounded, epoch, stream,
        contractDigest, null, syncRequired, pipeline);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public static Claims confirmedPrefixReceipt(long fileId, ExtendedBlock prefix, long epoch,
      String stream, byte[] contractDigest, byte[] contentDigest, Target target,
      boolean actuallySynced) throws IOException {
    return new Claims(Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT, fileId, prefix, epoch, stream,
        contractDigest, contentDigest, actuallySynced, Collections.singletonList(target));
  }

  /** Initial writer capability binds the canonical persisted intent,including every DN boot. */
  public static Claims writeAttemptGrant(DatacenterAsyncPipelineIntent intent, boolean sync)
      throws IOException {
    return intentGrant(Purpose.BOUND_WRITE_GRANT, intent, intent == null ? 0
        : intent.getAuthorityEpoch(), sync);
  }

  /** Historical source intent remains immutable; repair may use a newer native authority. */
  public static Claims boundRepairGrant(DatacenterAsyncPipelineIntent source, long epoch,
      boolean sync) throws IOException {
    return intentGrant(Purpose.BOUND_REPAIR_GRANT, source, epoch, sync);
  }

  public static Claims sourceInspectionGrant(DatacenterAsyncPipelineIntent source, long epoch,
      boolean sync) throws IOException {
    return intentGrant(Purpose.BOUND_SOURCE_INSPECTION_GRANT, source, epoch, sync);
  }

  /** Fresh read-only sender authority for an already imported immutable sealed copy. */
  public static Claims importedSealedSourceGrant(DatacenterAsyncPipelineIntent source,
      byte[] expected) throws IOException {
    if (source == null || source.getMembers().size() != 1) {
      throw new IOException("Imported sender requires one exact source");
    }
    var member = source.getMembers().get(0);
    return new Claims(Purpose.IMPORTED_SEALED_SOURCE_GRANT, source.getFileId(),
        source.getCapacity(), source.getAuthorityEpoch(), source.getStreamId(),
        source.getContractDigest(), expected, false, Collections.singletonList(
            new Target(member.getDatanodeUuid(), member.getStorageId())), source.digest());
  }

  /** Copy-only authority for one exact target boot and expected content, never a client writer. */
  public static Claims deliveryStageGrant(DatacenterAsyncPipelineIntent target, byte[] expected)
      throws IOException {
    return deliveryGrant(Purpose.DELIVERY_STAGE_GRANT, target, expected);
  }

  public static Claims deliveryFinalizedGrant(DatacenterAsyncPipelineIntent target, byte[] expected)
      throws IOException {
    return deliveryGrant(Purpose.DELIVERY_FINALIZED_GRANT, target, expected);
  }

  /** Read-only exact prefix copy; it never declares the source block complete. */
  public static Claims deliveryPrefixGrant(DatacenterAsyncPipelineIntent target, byte[] expected)
      throws IOException {
    return deliveryGrant(Purpose.DELIVERY_PREFIX_GRANT, target, expected);
  }

  private static Claims deliveryGrant(Purpose purpose, DatacenterAsyncPipelineIntent target,
      byte[] expected) throws IOException {
    if (target == null || target.getMembers().size() != 1) {
      throw new IOException("Delivery requires one exact target");
    }
    var member = target.getMembers().get(0);
    return new Claims(purpose, target.getFileId(), target.getCapacity(),
        target.getAuthorityEpoch(), target.getStreamId(), target.getContractDigest(), expected,
        true, Collections.singletonList(
            new Target(member.getDatanodeUuid(), member.getStorageId())),
        target.digest());
  }

  /** Complete canonical dispatch digest includes destination address and both capabilities. */
  public static Claims sealedDeliveryDispatchGrant(DatacenterAsyncPipelineIntent source,
      ExtendedBlock sealed, long epoch, Target sender, byte[] commandDigest) throws IOException {
    return new Claims(Purpose.SEALED_DELIVERY_DISPATCH_GRANT, source.getFileId(), sealed,
        epoch, source.getStreamId(), source.getContractDigest(), commandDigest, false,
        Collections.singletonList(sender), commandDigest);
  }

  public static Claims prefixDeliveryDispatchGrant(DatacenterAsyncPipelineIntent source,
      ExtendedBlock prefix, long epoch, Target sender, byte[] commandDigest) throws IOException {
    return new Claims(Purpose.PREFIX_DELIVERY_DISPATCH_GRANT, source.getFileId(), prefix,
        epoch, source.getStreamId(), source.getContractDigest(), commandDigest, false,
        Collections.singletonList(sender), commandDigest);
  }

  public static Claims deliveryPrefixReceipt(DatacenterAsyncPipelineIntent target,
      byte[] digest, Target observed) throws IOException {
    return intentReceipt(Purpose.DELIVERY_PREFIX_RECEIPT, target, target.getCapacity(),
        target.getAuthorityEpoch(), digest, observed, true);
  }

  /** Exact durable imported seal; never a local writer receipt. */
  public static Claims deliveryFinalizedReceipt(DatacenterAsyncPipelineIntent target,
      byte[] digest, Target observed) throws IOException {
    return intentReceipt(Purpose.DELIVERY_FINALIZED_RECEIPT, target, target.getCapacity(),
        target.getAuthorityEpoch(), digest, observed, true);
  }

  private static Claims intentGrant(Purpose purpose, DatacenterAsyncPipelineIntent intent,
      long epoch, boolean sync) throws IOException {
    if (intent == null || epoch < intent.getAuthorityEpoch()) {
      throw new IOException("Missing or regressed pipeline intent authority");
    }
    List<Target> targets = new ArrayList<>();
    for (DatacenterAsyncPipelineIntent.Member member : intent.getMembers()) {
      targets.add(new Target(member.getDatanodeUuid(), member.getStorageId()));
    }
    return new Claims(purpose, intent.getFileId(), intent.getCapacity(), epoch,
        intent.getStreamId(), intent.getContractDigest(), null, sync, targets, intent.digest());
  }

  public static Claims boundPrefixReceipt(DatacenterAsyncPipelineIntent intent,
      ExtendedBlock prefix, long epoch, byte[] digest, Target target, boolean sync)
      throws IOException {
    return intentReceipt(Purpose.BOUND_PREFIX_RECEIPT, intent, prefix, epoch, digest, target, sync);
  }

  public static Claims boundFinalizedReceipt(DatacenterAsyncPipelineIntent intent,
      ExtendedBlock block, byte[] digest, Target target, boolean sync) throws IOException {
    return intentReceipt(Purpose.BOUND_FINALIZED_RECEIPT, intent, block,
        intent == null ? 0 : intent.getAuthorityEpoch(), digest, target, sync);
  }

  private static Claims intentReceipt(Purpose purpose, DatacenterAsyncPipelineIntent intent,
      ExtendedBlock block, long epoch, byte[] digest, Target target, boolean sync)
      throws IOException {
    if (intent == null || block == null || epoch < intent.getAuthorityEpoch()) {
      throw new IOException("Missing or regressed receipt intent authority");
    }
    ExtendedBlock capacity = intent.getCapacity();
    if (!capacity.getBlockPoolId().equals(block.getBlockPoolId())
        || capacity.getBlockId() != block.getBlockId()
        || capacity.getGenerationStamp() != block.getGenerationStamp()
        || block.getNumBytes() > capacity.getNumBytes()) {
      throw new IOException("Bound receipt changes its intended block version/capacity");
    }
    return new Claims(purpose, intent.getFileId(), block, epoch, intent.getStreamId(),
        intent.getContractDigest(), digest, sync, Collections.singletonList(target),
        intent.digest());
  }

  /** Publication authority is distinct from adoption34, observations35/36 and packet WRITE5. */
  public static Claims writerPublication(DatacenterAsyncWriterPublicationCommand command)
      throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    return new Claims(Purpose.WRITER_PUBLICATION_GRANT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(),
        command.migrationDigest(), false, Collections.singletonList(scope.getReceiver()),
        command.digest());
  }

  /** Authorizes activation of one prepared replica after the all-member READY commit. */
  public static Claims writerActivation(DatacenterAsyncWriterPublicationCommand command,
      byte[] installedBinding) throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    return new Claims(Purpose.WRITER_ACTIVATION_GRANT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(), installedBinding,
        false, Collections.singletonList(scope.getReceiver()), command.digest());
  }

  /** Exact confirmed cut on one installed member of the successor attempt. */
  public static Claims writerResume(DatacenterAsyncPipelineIntent intent, long cut,
      Target receiver, byte[] installedBinding, boolean sync) throws IOException {
    if (intent == null || installedBinding == null || installedBinding.length != 32) {
      throw new IOException("Missing successor intent or installed writer binding");
    }
    var block = intent.getCapacity();
    if (cut < 0 || cut > block.getNumBytes() || receiver == null
        || intent.getMembers().stream().noneMatch(member ->
            member.getDatanodeUuid().equals(receiver.getDatanodeUuid())
                && member.getStorageId().equals(receiver.getStorageId()))) {
      throw new IOException("Writer resume cut or storage is outside the successor intent");
    }
    byte[] cutBinding = ByteBuffer.allocate(Long.BYTES + installedBinding.length)
        .putLong(cut).put(installedBinding).array();
    return new Claims(Purpose.WRITER_RESUME_GRANT, intent.getFileId(), block,
        intent.getAuthorityEpoch(), intent.getStreamId(), intent.getContractDigest(),
        DatacenterAsyncWriterInspection.hash(cutBinding), sync,
        Collections.singletonList(receiver), intent.digest());
  }

  /** Proof of a prepared RBW during this publication, without packet WRITE authority. */
  public static Claims writerReady(DatacenterAsyncWriterPublicationCommand command,
      byte[] installedBinding) throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    var owner = scope.getReceiver();
    return new Claims(Purpose.WRITER_READY_RECEIPT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(), installedBinding,
        false, Collections.singletonList(new Target(owner.getDatanodeUuid(), owner.getStorageId(),
            scope.getObservation())), command.digest());
  }

  /** Read-only physical observation, never DATA sync, adoption mutation or packet WRITE. */
  public static Claims writerAdoptionStatus(DatacenterAsyncWriterAdoptionCommand command,
      byte[] result) throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    var own = scope.getReceiver();
    return new Claims(result == null ? Purpose.WRITER_ADOPTED_STATUS_GRANT
        : Purpose.WRITER_ADOPTED_STATUS_RECEIPT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(),
        result == null ? command.getTargetDigest() : result, false,
        Collections.singletonList(result == null ? own : new Target(own.getDatanodeUuid(),
            own.getStorageId(), scope.getObservation())), command.digest());
  }

  /** Permission to transition only. No DATA-sync, completion or packet WRITE claim. */
  public static Claims writerAdoption(DatacenterAsyncWriterAdoptionCommand command)
      throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    return new Claims(Purpose.WRITER_ADOPTION_GRANT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(),
        command.getTargetDigest(), false, Collections.singletonList(scope.getReceiver()),
        command.digest());
  }

  /** sync=true refers only to the denial marker barrier, not DATA or a writable copy. */
  public static Claims writerTransition(DatacenterAsyncWriterTransitionCommand command,
      byte[] marker) throws IOException {
    var scope = command.getScope();
    var intent = scope.getIntent();
    var own = scope.getReceiver();
    return new Claims(marker == null ? Purpose.WRITER_TRANSITION_PREPARE_GRANT
        : Purpose.WRITER_TRANSITION_PREPARED_RECEIPT, intent.getFileId(), intent.getCapacity(),
        scope.getEpoch(), scope.getOperationId(), intent.getContractDigest(),
        marker == null ? command.getDecisionDigest() : marker, true,
        Collections.singletonList(marker == null ? own : new Target(own.getDatanodeUuid(),
            own.getStorageId(), scope.getObservation())), command.digest());
  }

  public static Claims writerInspection(DatacenterAsyncWriterInspection command, byte[] result)
      throws IOException {
    var barrier = command.getBarrier();
    var intent = barrier.getIntent();
    var own = barrier.getReceiver();
    return new Claims(result == null ? Purpose.WRITER_INSPECTION_GRANT
        : Purpose.WRITER_INSPECTION_RECEIPT, intent.getFileId(), intent.getCapacity(),
        barrier.getEpoch(), barrier.getOperationId(), intent.getContractDigest(),
        result == null ? barrier.getHeadDigest() : result, false,
        Collections.singletonList(result == null ? own : new Target(own.getDatanodeUuid(),
            own.getStorageId(), barrier.getObservation())), command.digest());
  }

  public static Claims writerFreeze(DatacenterAsyncWriterFreeze command, boolean receipt)
      throws IOException {
    var intent = command.getIntent();
    var own = command.getReceiver();
    var target = receipt ? new Target(own.getDatanodeUuid(), own.getStorageId(),
        command.getObservation()) : own;
    return new Claims(receipt ? Purpose.WRITER_DRAINED_RECEIPT : Purpose.WRITER_FREEZE_GRANT,
        intent.getFileId(), intent.getCapacity(), command.getEpoch(), command.getOperationId(),
        intent.getContractDigest(), command.getHeadDigest(), false,
        Collections.singletonList(target), command.digest());
  }

  public static Claims retirementQuarantineGrant(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_QUARANTINE_GRANT, command);
  }

  /** Worker may issue only AFTER exact pair quarantine and native directory durability. */
  public static Claims retirementQuarantinedReceipt(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_QUARANTINED_RECEIPT, command);
  }

  public static Claims retirementCancelGrant(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_CANCEL_GRANT, command);
  }

  /** Durable operation denial only; NOT data durability, quarantine, or replica restoration. */
  public static Claims retirementCancelledReceipt(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_CANCELLED_RECEIPT, command);
  }

  public static Claims retirementReclaimGrant(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_RECLAIM_GRANT, command);
  }

  /** Durable absence of the private pair only; not DATA durability or immediate df availability. */
  public static Claims retirementReclaimedReceipt(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementCommandClaim(Purpose.RETIREMENT_RECLAIMED_RECEIPT, command);
  }

  /** Exact released block and current receiver boot, separate from replica retirement. */
  public static Claims blockReleaseGrant(long fileId, ExtendedBlock block, long epoch,
      Target target, String boot, String observation) throws IOException {
    if (block == null || target == null || target.getObservationNonce() != null) {
      throw new IOException("Missing async block release scope");
    }
    byte[] release;
    try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
      text(out, block.getBlockPoolId());
      out.writeLong(fileId);
      out.writeLong(block.getBlockId());
      out.writeLong(block.getGenerationStamp());
      out.writeLong(block.getNumBytes());
      release = releaseDigest(bytes.toByteArray());
    }
    requireText(boot);
    return new Claims(Purpose.BLOCK_RELEASE_GRANT, fileId, block, epoch, observation,
        release, null, false, Collections.singletonList(target),
        releaseDigest(boot.getBytes(StandardCharsets.UTF_8)));
  }

  private static byte[] releaseDigest(byte[] data) throws IOException {
    try {
      return java.security.MessageDigest.getInstance("SHA-256").digest(data);
    } catch (java.security.NoSuchAlgorithmException impossible) {
      throw new IOException("Cannot encode async block release scope", impossible);
    }
  }

  /** Receipt of exact native pair absence, issued only after directory sync. */
  public static Claims blockReleasedReceipt(Claims grant) throws IOException {
    if (grant.getPurpose() != Purpose.BLOCK_RELEASE_GRANT || grant.getTargets().size() != 1) {
      throw new IOException("Block release confirmation requires its own grant");
    }
    var target = grant.getTargets().get(0);
    byte[] identity = grant.getContractDigest();
    return new Claims(Purpose.BLOCK_RELEASED_RECEIPT, grant.getFileId(), grant.getBlock(),
        grant.getEpoch(), grant.getOperation(), identity, identity,
        true, Collections.singletonList(new Target(target.getDatanodeUuid(), target.getStorageId(),
            grant.getOperation())), grant.getAuthorityDigest());
  }

  private static Claims retirementCommandClaim(Purpose purpose,
      DatacenterAsyncRetirementCommand command) throws IOException {
    var inspection = command.getTarget();
    var intent = inspection.getIntent();
    var member = intent.getMembers().get(0);
    var target = purpose.isReceipt() ? new Target(member.getDatanodeUuid(), member.getStorageId(),
        inspection.getObservation()) : new Target(member.getDatanodeUuid(), member.getStorageId());
    return new Claims(purpose, intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
        intent.getStreamId(), intent.getContractDigest(), command.getTargetFingerprint(), true,
        Collections.singletonList(target), command.digest());
  }

  public static Claims retirementStatusGrant(DatacenterAsyncRetirementCommand command)
      throws IOException {
    return retirementStatusClaim(Purpose.RETIREMENT_STATUS_GRANT, command,
        command.getTargetFingerprint());
  }

  public static Claims retirementStatusReceipt(DatacenterAsyncRetirementStatus status)
      throws IOException {
    return retirementStatusClaim(Purpose.RETIREMENT_STATUS_RECEIPT, status.getCommand(),
        status.digest());
  }

  private static Claims retirementStatusClaim(Purpose purpose,
      DatacenterAsyncRetirementCommand command, byte[] content) throws IOException {
    var scope = command.getTarget();
    var intent = scope.getIntent();
    var member = intent.getMembers().get(0);
    var target = purpose.isReceipt() ? new Target(member.getDatanodeUuid(), member.getStorageId(),
        scope.getObservation()) : new Target(member.getDatanodeUuid(), member.getStorageId());
    return new Claims(purpose, intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
        intent.getStreamId(), intent.getContractDigest(), content, false,
        Collections.singletonList(target), command.digest());
  }

  public static Claims retirementInspectionGrant(DatacenterAsyncRetirementInspection inspection)
      throws IOException {
    return retirementInspectionClaim(Purpose.RETIREMENT_INSPECTION_GRANT, inspection,
        inspection.getContentDigest());
  }

  public static Claims retirementStateReceipt(DatacenterAsyncRetirementInspection inspection,
      byte[] fingerprint) throws IOException {
    return retirementInspectionClaim(Purpose.RETIREMENT_STATE_RECEIPT, inspection, fingerprint);
  }

  private static Claims retirementInspectionClaim(Purpose purpose,
      DatacenterAsyncRetirementInspection inspection, byte[] content) throws IOException {
    var intent = inspection.getIntent();
    var member = intent.getMembers().get(0);
    var target = purpose.isReceipt() ? new Target(member.getDatanodeUuid(), member.getStorageId(),
        inspection.getObservation()) : new Target(member.getDatanodeUuid(), member.getStorageId());
    return new Claims(purpose, intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
        intent.getStreamId(), intent.getContractDigest(), content, true,
        Collections.singletonList(target), inspection.digest());
  }

  public static Claims prefixReceiptForGrant(Claims grant, ExtendedBlock prefix, byte[] digest,
      Target target, boolean sync) throws IOException {
    return receiptForGrant(false, grant, prefix, digest, target, sync);
  }

  public static Claims finalizedReceiptForGrant(Claims grant, ExtendedBlock block, byte[] digest,
      Target target, boolean sync) throws IOException {
    return receiptForGrant(true, grant, block, digest, target, sync);
  }

  public static Claims writerFinalized(Claims grant, ExtendedBlock block, byte[] digest,
      Target target) throws IOException {
    if (grant == null || (grant.getPurpose() != Purpose.WRITER_RESUME_GRANT
        && grant.getPurpose() != Purpose.BOUND_SOURCE_INSPECTION_GRANT)) {
      throw new IOException("Successor FINALIZED receipt requires recovered writer authority");
    }
    return new Claims(Purpose.WRITER_FINALIZED_RECEIPT, grant.getFileId(), block, grant.getEpoch(),
        grant.getOperation(), grant.getContractDigest(), digest, true,
        Collections.singletonList(target), grant.getAuthorityDigest());
  }

  private static Claims receiptForGrant(boolean finalized, Claims grant, ExtendedBlock block,
      byte[] digest, Target target, boolean sync) throws IOException {
    if (grant == null || !grant.getPurpose().isGrant()
        || (finalized && !grant.getPurpose().isWriteGrant()
            && !grant.getPurpose().isSourceInspectionGrant())) {
      throw new IOException("Wrong parent capability for receipt");
    }
    Purpose purpose = finalized
        ? (grant.getPurpose().isIntentBound() ? Purpose.BOUND_FINALIZED_RECEIPT
            : Purpose.LOCAL_FINALIZED_RECEIPT)
        : (grant.getPurpose().isIntentBound() ? Purpose.BOUND_PREFIX_RECEIPT
            : Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT);
    return new Claims(purpose, grant.getFileId(), block, grant.getEpoch(), grant.getOperation(),
        grant.getContractDigest(), digest, sync, Collections.singletonList(target),
        grant.getAuthorityDigest()); // Building claims is not physical evidence or MAC validation.
  }

  private final Claims claims;
  private final int keyId;
  private final long issuedAt;
  private final long expiresAt;
  private final byte[] signature;

  DatacenterAsyncProof(Claims claims, int keyId, long issuedAt, long expiresAt, byte[] signature)
      throws IOException {
    if (claims == null || issuedAt < 0 || expiresAt <= issuedAt
        || (signature != null && signature.length != SIGNATURE_BYTES)) {
      throw new IOException("Invalid async proof lifetime/signature shape");
    }
    this.claims = claims;
    this.keyId = keyId;
    this.issuedAt = issuedAt;
    this.expiresAt = expiresAt;
    this.signature = signature == null ? null : signature.clone();
  }

  public Claims getClaims() {
    return claims;
  }
  public int getKeyId() {
    return keyId;
  }
  public long getIssuedAt() {
    return issuedAt;
  }
  public long getExpiresAt() {
    return expiresAt;
  }
  byte[] signature() {
    return signature == null ? null : signature.clone();
  }

  static void requireText(String value) throws IOException {
    if (value == null || value.isEmpty()
        || value.getBytes(StandardCharsets.UTF_8).length > 256) {
      throw new IOException("Missing or oversized async identity text");
    }
    // Reject malformed surrogate input before Java's encoder can replace it.
    StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
        .encode(java.nio.CharBuffer.wrap(value));
  }

  static void text(DataOutputStream out, String value) throws IOException {
    requireText(value);
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    out.writeInt(bytes.length);
    out.write(bytes);
  }

  static String text(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > 256 || length > in.available()) {
      throw new IOException("Invalid bounded async identity length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
  }

  byte[] signingBytes() throws IOException {
    ByteArrayOutputStream body = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(body)) {
      out.writeInt(MAGIC);
      out.writeByte(claims.purpose.isIntentBound() ? 2 : 1);
      out.writeByte(claims.purpose.code);
      out.writeInt(keyId);
      out.writeLong(issuedAt);
      out.writeLong(expiresAt);
      out.writeLong(claims.fileId);
      out.writeLong(claims.block.getGenerationStamp());
      out.writeLong(claims.block.getNumBytes());
      out.writeLong(claims.epoch);
      text(out, claims.operation);
      out.write(claims.contractDigest);
      if (claims.authorityDigest != null) {
        out.write(claims.authorityDigest);
      }
      out.writeBoolean(claims.sync);
      if (claims.contentDigest != null) {
        out.write(claims.contentDigest);
      }
      out.writeInt(claims.targets.size());
      for (Target target : claims.targets) {
        text(out, target.datanodeUuid);
        text(out, target.storageId);
        if (target.observationNonce != null) {
          text(out, target.observationNonce);
        }
      }
    }
    ByteArrayOutputStream framed = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(framed)) {
      WritableUtils.writeVLong(out, 0); // Legacy expiry: fail closed, even with tokens enabled.
      WritableUtils.writeVInt(out, FENCE_KEY);
      out.writeInt(-1); // No legacy user.
      text(out, claims.block.getBlockPoolId());
      WritableUtils.writeVLong(out, claims.block.getBlockId());
      WritableUtils.writeVInt(out, 0); // No ordinary READ/WRITE/COPY/REPLACE modes.
      WritableUtils.writeVInt(out, 0); // Storage types.
      WritableUtils.writeVInt(out, 0); // Storage IDs.
      WritableUtils.writeVInt(out, body.size() + SIGNATURE_BYTES);
      body.writeTo(out);
    }
    if (framed.size() + SIGNATURE_BYTES > MAX_BYTES) {
      throw new IOException("Async proof exceeds bounded transport size");
    }
    return framed.toByteArray();
  }

  public byte[] toBytes() throws IOException {
    if (signature == null) {
      throw new IOException("Unsigned async proof cannot be transported");
    }
    byte[] unsigned = signingBytes();
    byte[] encoded = Arrays.copyOf(unsigned, unsigned.length + SIGNATURE_BYTES);
    System.arraycopy(signature, 0, encoded, unsigned.length, SIGNATURE_BYTES);
    return encoded;
  }

  public static DatacenterAsyncProof fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length > MAX_BYTES || bytes.length < SIGNATURE_BYTES) {
      throw new IOException("Missing or oversized async proof");
    }
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
      if (WritableUtils.readVLong(in) != 0 || WritableUtils.readVInt(in) != FENCE_KEY
          || in.readInt() != -1) {
        throw new IOException("Missing async transport fence");
      }
      String pool = text(in);
      long blockId = WritableUtils.readVLong(in);
      for (int i = 0; i < 3; i++) {
        if (WritableUtils.readVInt(in) != 0) {
          throw new IOException("Ordinary token modes/storage cannot enter async transport");
        }
      }
      if (WritableUtils.readVInt(in) != in.available() || in.readInt() != MAGIC) {
        throw new IOException("Unsupported async proof frame/version");
      }
      int version = in.readUnsignedByte();
      Purpose purpose = Purpose.decode(in.readUnsignedByte());
      if (version != (purpose.isIntentBound() ? 2 : 1)) {
        throw new IOException("Unsupported purpose-specific async proof version");
      }
      int key = in.readInt();
      long issued = in.readLong();
      long expires = in.readLong();
      long file = in.readLong();
      long generation = in.readLong();
      long length = in.readLong();
      long epoch = in.readLong();
      String operation = text(in);
      byte[] contract = new byte[32];
      in.readFully(contract);
      byte[] authority = purpose.isIntentBound() ? new byte[32] : null;
      if (authority != null) {
        in.readFully(authority);
      }
      int sync = in.readUnsignedByte();
      if (sync > 1) {
        throw new IOException("Noncanonical async sync flag");
      }
      byte[] content = purpose.hasContentDigest() ? new byte[32] : null;
      if (content != null) {
        in.readFully(content);
      }
      int count = in.readInt();
      if (count <= 0 || count > MAX_TARGETS || count > in.available() / 10) {
        throw new IOException("Invalid async target count");
      }
      List<Target> targets = new ArrayList<>(count);
      for (int i = 0; i < count; i++) {
        String node = text(in);
        String storage = text(in);
        targets.add(new Target(node, storage, purpose.isIntentBound() && purpose.isReceipt()
            ? text(in) : null));
      }
      byte[] signature = new byte[SIGNATURE_BYTES];
      in.readFully(signature);
      if (in.read() != -1) {
        throw new IOException("Trailing async proof data");
      }
      Claims claims = new Claims(purpose, file,
          new ExtendedBlock(pool, blockId, length, generation),
          epoch, operation, contract, content, sync == 1, targets, authority);
      DatacenterAsyncProof parsed =
          new DatacenterAsyncProof(claims, key, issued, expires, signature);
      if (!Arrays.equals(bytes, parsed.toBytes())) {
        throw new IOException("Noncanonical async proof encoding");
      }
      return parsed;
    }
  }
}
