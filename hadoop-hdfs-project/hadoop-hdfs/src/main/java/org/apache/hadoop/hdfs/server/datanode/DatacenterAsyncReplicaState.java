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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Claims;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;

/**
 * Immutable LOCAL metadata, never a live authority or proof that bytes were inspected.
 * Loading checks corruption/identity, not a currently valid grant MAC: native keys
 * are unavailable before startup. Callers must hold native mutation authority and
 * inspect/preserve actual old prefixes before advancing this state.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncReplicaState {
  public static final int MAX_BYTES = DatacenterAsyncProof.MAX_BYTES + 4096;
  private static final int MAGIC = 0x44435231;
  private final DatacenterAsyncProof grant;
  private final Target target;
  private final Format format;
  private final long revision;
  private final long visible;
  private final long durable;
  private final byte[] visibleHash;
  private final byte[] durableHash;
  private final boolean finalized;
  private final String boundary;

  private static final class Format {
    private final Target target;
    private final DataChecksum.Type type;
    private final int bytesPerChecksum;
    private Format(Target target, DataChecksum checksum) throws IOException {
      if (target == null || checksum == null || checksum.getBytesPerChecksum() <= 0
          || checksum.getBytesPerChecksum() > 1024 * 1024
          || (checksum.getChecksumType() != DataChecksum.Type.CRC32
              && checksum.getChecksumType() != DataChecksum.Type.CRC32C)) {
        throw new IOException("Unsupported protected replica checksum specification");
      }
      this.target = target;
      this.type = checksum.getChecksumType();
      this.bytesPerChecksum = checksum.getBytesPerChecksum();
    }
  }

  private static final class Prefix {
    private final long length;
    private final byte[] digest;
    private Prefix(long length, byte[] digest) {
      this.length = length;
      this.digest = digest == null ? null : digest.clone();
    }
  }

  private DatacenterAsyncReplicaState(DatacenterAsyncProof grant, Format format,
      long revision, Prefix visibleState, Prefix durableState, boolean finalized,
      String boundary) throws IOException {
    long visibleLength = visibleState.length;
    long durableLength = durableState.length;
    byte[] visibleDigest = visibleState.digest;
    byte[] durableDigest = durableState.digest;
    Target ownTarget = format.target;
    Claims c = grant.getClaims();
    boolean imported = isImportedPurpose(c.getPurpose());
    boolean resumed = c.getPurpose() == DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT;
    if ((!c.getPurpose().isWriteGrant() && !imported && !resumed)
        || (imported && (!finalized || visibleLength != c.getBlock().getNumBytes()
            || durableLength != visibleLength
            || !Arrays.equals(visibleDigest, c.getContentDigest())))
        || c.getTargets().stream().noneMatch(t -> sameTarget(t, ownTarget))
        || revision <= 0 || visibleLength < 0 || durableLength < 0 || durableLength > visibleLength
        || visibleLength > c.getBlock().getNumBytes() || visibleDigest == null
        || visibleDigest.length != 32
        || durableDigest == null || durableDigest.length != 32 || (finalized && visibleLength == 0)
        || (visibleLength == 0 && !Arrays.equals(visibleDigest, hash(new byte[0])))
        || (durableLength == 0 && !Arrays.equals(durableDigest, hash(new byte[0])))
        || (visibleLength == durableLength && !Arrays.equals(visibleDigest, durableDigest))
        || (c.getSync() && durableLength != visibleLength)
        || (revision == 1 && !imported && (finalized || !c.getOperation().equals(boundary)
            || (resumed ? durableLength != visibleLength
                : visibleLength != 0)))) {
      throw new IOException("Invalid protected replica local metadata");
    }
    try {
      if (boundary == null || !UUID.fromString(boundary).toString().equals(boundary)) {
        throw new IllegalArgumentException("Noncanonical boundary");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid protected replica boundary identity", invalid);
    }
    this.grant = grant;
    this.target = ownTarget;
    this.format = format;
    this.revision = revision;
    this.visible = visibleLength;
    this.durable = durableLength;
    this.visibleHash = visibleDigest.clone();
    this.durableHash = durableDigest.clone();
    this.finalized = finalized;
    this.boundary = boundary;
  }

  private static boolean isImportedPurpose(DatacenterAsyncProof.Purpose purpose) {
    return purpose == DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT
        || purpose == DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT;
  }

  public boolean isImportedCopy() {
    return isImportedPurpose(grant.getClaims().getPurpose());
  }

  public boolean isOriginalSealedWriter() {
    return finalized && grant.getClaims().getPurpose()
        == DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT;
  }

  /** NN admission requires a new target boot; this local transition preserves exact seal scope. */
  public DatacenterAsyncReplicaState repairedOriginalSealedCopy(
      VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    if (!isOriginalSealedWriter()) {
      throw new IOException("Original repair requires a finalized bound writer");
    }
    return repairedSealedCopy(verified, intent);
  }

  /** Full verified copy repair preserves the exact sealed cut and remains read-only. */
  public DatacenterAsyncReplicaState repairedSealedCopy(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    DatacenterAsyncReplicaState candidate = sealedCopyCandidate(verified, intent);
    requireSealedCopySuccessor(candidate);
    return candidate;
  }

  /** Validates repair authority without installing the replacement state. */
  public void requireSealedCopyRepair(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    requireSealedCopySuccessor(sealedCopyCandidate(verified, intent));
  }

  private DatacenterAsyncReplicaState sealedCopyCandidate(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    if ((!isOriginalSealedWriter() && (!isImportedCopy() || isImportedPrefix() || !finalized))
        || verified == null
        || verified.getClaims().getPurpose()
            != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT) {
      throw new IOException("Sealed repair requires a finalized writer/copy and copy-only grant");
    }
    verified.requirePipelineIntent(intent);
    var c = verified.getClaims();
    verified.requireScope(grant.getClaims().getFileId(), getBlock(), c.getEpoch(), c.getOperation(),
        grant.getClaims().getContractDigest(), target, true);
    return new DatacenterAsyncReplicaState(
        DatacenterAsyncProof.fromBytes(verified.getEncodedProof()), new Format(target,
            intent.getChecksum()), revision + 1, new Prefix(visible, c.getContentDigest()),
        new Prefix(visible, c.getContentDigest()), true, c.getOperation());
  }

  private void requireSealedCopySuccessor(DatacenterAsyncReplicaState next) throws IOException {
    var a = grant.getClaims();
    var b = next.grant.getClaims();
    var x = getBlock();
    var y = next.getBlock();
    if ((!isOriginalSealedWriter() && (!isImportedCopy() || isImportedPrefix() || !finalized))
        || b.getPurpose()
        != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
        || b.getFileId() != a.getFileId() || !sameTarget(target, next.target)
        || !x.getBlockPoolId().equals(y.getBlockPoolId()) || x.getBlockId() != y.getBlockId()
        || x.getGenerationStamp() != y.getGenerationStamp() || next.visible != visible
        || next.getMaximumLength() != visible
        || next.durable != visible || !next.finalized || revision == Long.MAX_VALUE
        || next.revision != revision + 1 || b.getEpoch() < a.getEpoch()
        || format.type != next.format.type
        || format.bytesPerChecksum != next.format.bytesPerChecksum
        || !Arrays.equals(a.getContractDigest(), b.getContractDigest())
        || !Arrays.equals(visibleHash, next.visibleHash)) {
      throw new IOException("Sealed copy repair changes identity/content or regresses state");
    }
  }

  /** Eligibility for full sealed transfer only; not physical evidence or mutation authority. */
  public void requireSealedCopyReplacement(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    if (verified == null || verified.getClaims().getPurpose()
        != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT) {
      throw new IOException("Prefix promotion requires explicit sealed-copy authority");
    }
    requireCopyReplacement(verified, intent);
  }

  public void requireCopyReplacement(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    if (verified == null || !isImportedPurpose(verified.getClaims().getPurpose())) {
      throw new IOException("Copy replacement requires distinct copy-only authority");
    }
    verified.requirePipelineIntent(intent);
    requireImportedSuccessor(importedCopyCandidate(verified, target, intent.getChecksum()));
  }

  /** Locally complete immutable files, NOT a seal of the source's growing block. */
  public boolean isImportedPrefix() {
    return grant.getClaims().getPurpose() == DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT;
  }

  /** Must be called only after exact stage verification under the current native epoch lease. */
  static DatacenterAsyncReplicaState importedPrefix(VerifiedAsyncProof verified, Target target,
      DataChecksum checksum) throws IOException {
    if (verified == null || verified.getClaims().getPurpose()
        != DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT) {
      throw new IOException("Prefix import requires its distinct copy-only grant");
    }
    var c = verified.getClaims();
    verified.requireScope(c.getFileId(), c.getBlock(), c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, true);
    return new DatacenterAsyncReplicaState(
        DatacenterAsyncProof.fromBytes(verified.getEncodedProof()), new Format(target, checksum), 1,
        new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()),
        new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()), true, c.getOperation());
  }

  /** Metadata checks only: caller must prove the old bytes are an exact prefix of the new copy. */
  DatacenterAsyncReplicaState nextImportedCopy(VerifiedAsyncProof verified, Target owner,
      DataChecksum checksum) throws IOException {
    DatacenterAsyncReplicaState candidate = importedCopyCandidate(verified, owner, checksum);
    requireImportedSuccessor(candidate);
    return candidate;
  }

  private DatacenterAsyncReplicaState importedCopyCandidate(VerifiedAsyncProof verified,
      Target owner, DataChecksum checksum) throws IOException {
    if (!isImportedPrefix() || verified == null
        || !isImportedPurpose(verified.getClaims().getPurpose()) || revision == Long.MAX_VALUE) {
      throw new IOException("Only a read-only growing prefix may be replaced");
    }
    var c = verified.getClaims();
    verified.requireScope(c.getFileId(), c.getBlock(), c.getEpoch(), c.getOperation(),
        c.getContractDigest(), owner, true);
    return new DatacenterAsyncReplicaState(
        DatacenterAsyncProof.fromBytes(verified.getEncodedProof()), new Format(owner, checksum),
        revision + 1, new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()),
        new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()), true, c.getOperation());
  }

  private void requireImportedSuccessor(DatacenterAsyncReplicaState next) throws IOException {
    Claims a = grant.getClaims();
    Claims b = next.grant.getClaims();
    ExtendedBlock x = a.getBlock();
    ExtendedBlock y = b.getBlock();
    if (!isImportedPrefix() || !isImportedPurpose(b.getPurpose())
        || a.getFileId() != b.getFileId() || !sameTarget(target, next.target)
        || !x.getBlockPoolId().equals(y.getBlockPoolId()) || x.getBlockId() != y.getBlockId()
        || x.getGenerationStamp() != y.getGenerationStamp()
        || !MessageDigest.isEqual(a.getContractDigest(), b.getContractDigest())
        || b.getEpoch() < a.getEpoch() || next.revision != revision + 1
        || revision == Long.MAX_VALUE || boundary.equals(next.boundary)
        || format.type != next.format.type
        || format.bytesPerChecksum != next.format.bytesPerChecksum
        || next.visible < visible || next.durable < durable
        || (next.visible == visible && !Arrays.equals(next.visibleHash, visibleHash))) {
      throw new IOException("Read-only prefix replacement changes identity/history/authority");
    }
  }

  void requireReplacementPrefix(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      byte[] digest) throws IOException {
    var claims = grant.getClaims();
    var block = intent.getCapacity();
    var member = intent.getMembers().get(0);
    if (!isImportedPrefix() || claims.getFileId() != intent.getFileId()
        || claims.getEpoch() != intent.getAuthorityEpoch()
        || !claims.getOperation().equals(intent.getStreamId())
        || !claims.getBlock().equals(block)
        || claims.getBlock().getGenerationStamp() != block.getGenerationStamp()
        || visible != block.getNumBytes() || durable != visible
        || !Arrays.equals(claims.getAuthorityDigest(), intent.digest())
        || !Arrays.equals(claims.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(visibleHash, digest) || !Arrays.equals(durableHash, digest)
        || !Arrays.equals(getChecksum().getHeader(), intent.getChecksum().getHeader())
        || !target.getDatanodeUuid().equals(member.getDatanodeUuid())
        || !target.getStorageId().equals(member.getStorageId())) {
      throw new IOException("Imported copy does not match the committed replacement prefix");
    }
  }

  public void requireImportedPrefixInspection(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    var current = verified.getClaims();
    var old = grant.getClaims();
    if (!isImportedPrefix()
        || current.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT
        || current.getFileId() != old.getFileId() || current.getEpoch() < old.getEpoch()
        || !Arrays.equals(current.getContractDigest(), old.getContractDigest())
        || current.getBlock().getNumBytes() != visible
        || !Arrays.equals(current.getContentDigest(), visibleHash)) {
      throw new IOException("Existing prefix changes exact copy identity/hash/authority");
    }
    verified.requirePipelineIntent(intent);
    verified.requireScope(current.getFileId(), getBlock(), current.getEpoch(),
        intent.getStreamId(), current.getContractDigest(), target, true);
  }

  /** Read-only adoption under fresh authority; physical inspection is still required. */
  public void requireImportedInspection(VerifiedAsyncProof verified,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    Claims old = grant.getClaims();
    var current = verified.getClaims();
    if (old.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
        || current.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
        || old.getFileId() != current.getFileId() || !finalized
        || current.getEpoch() < old.getEpoch()
        || !Arrays.equals(old.getContractDigest(), current.getContractDigest())
        || !Arrays.equals(visibleHash, current.getContentDigest())
        || current.getBlock().getNumBytes() != visible) {
      throw new IOException("Existing native copy changes sealed file/version/hash/authority");
    }
    verified.requirePipelineIntent(intent);
    verified.requireScope(current.getFileId(), getBlock(), current.getEpoch(),
        intent.getStreamId(), current.getContractDigest(), target, true);
  }

  /** Called only after stage disk verification and under native epoch mutation authority. */
  static DatacenterAsyncReplicaState importedFinalized(VerifiedAsyncProof verified, Target target,
      DataChecksum checksum) throws IOException {
    if (verified == null || verified.getClaims().getPurpose()
        != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT) {
      throw new IOException("Native import requires exact sealed-copy grant");
    }
    var c = verified.getClaims();
    verified.requireScope(c.getFileId(), c.getBlock(), c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, true);
    return new DatacenterAsyncReplicaState(
        DatacenterAsyncProof.fromBytes(verified.getEncodedProof()), new Format(target, checksum), 1,
        new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()),
        new Prefix(c.getBlock().getNumBytes(), c.getContentDigest()), true, c.getOperation());
  }

  static DatacenterAsyncReplicaState allocated(VerifiedAsyncProof verified, Target target,
      DataChecksum checksum)
      throws IOException {
    if (verified == null) {
      throw new IOException("Protected allocation requires a verified server grant");
    }
    DatacenterAsyncProof grant = DatacenterAsyncProof.fromBytes(verified.getEncodedProof());
    Claims c = grant.getClaims();
    ExtendedBlock empty = c.getBlock();
    empty.setNumBytes(0);
    verified.requireScope(c.getFileId(), empty, c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, false);
    byte[] emptyHash = hash(new byte[0]);
    return new DatacenterAsyncReplicaState(grant, new Format(target, checksum), 1,
        new Prefix(0, emptyHash), new Prefix(0, emptyHash), false, c.getOperation());
  }

  static DatacenterAsyncReplicaState resumed(VerifiedAsyncProof verified, Target owner,
      String boot, DatacenterAsyncWriterPublicationIntent publication) throws IOException {
    var target = publication.getMigration().getTarget();
    var intent = target.getTarget().getPipelineIntent();
    long cut = target.getDecision().getCut();
    verified.requireWriterResume(intent, cut, owner.getDatanodeUuid(), owner.getStorageId(),
        boot, hash(publication.toBytes()));
    byte[] digest = target.getDecision().getContentDigest();
    var state = new DatacenterAsyncReplicaState(
        DatacenterAsyncProof.fromBytes(verified.getEncodedProof()),
        new Format(owner, intent.getChecksum()), 1, new Prefix(cut, digest),
        new Prefix(cut, digest), false, intent.getStreamId());
    state.requireResumeOrigin(publication);
    return state;
  }

  boolean isResumedWriter() {
    return grant.getClaims().getPurpose() == DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT;
  }

  /** Historical binding only. A live packet context is checked separately. */
  void requireResumeOrigin(DatacenterAsyncWriterPublicationIntent publication)
      throws IOException {
    var targetVersion = publication.getMigration().getTarget();
    var reservation = targetVersion.getTarget();
    var intent = reservation.getPipelineIntent();
    long cut = targetVersion.getDecision().getCut();
    byte[] digest = targetVersion.getDecision().getContentDigest();
    var expected = DatacenterAsyncProof.writerResume(intent, cut, target,
        hash(publication.toBytes()), reservation.getContract().isHflushLocalSync());
    var c = grant.getClaims();
    var block = c.getBlock();
    var capacity = intent.getCapacity();
    if (!isResumedWriter() || c.getFileId() != intent.getFileId()
        || c.getEpoch() != intent.getAuthorityEpoch()
        || !c.getOperation().equals(intent.getStreamId())
        || !capacity.equals(block) || capacity.getGenerationStamp() != block.getGenerationStamp()
        || capacity.getNumBytes() != block.getNumBytes() || c.getSync() != expected.getSync()
        || !Arrays.equals(c.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(c.getAuthorityDigest(), expected.getAuthorityDigest())
        || !Arrays.equals(c.getContentDigest(), expected.getContentDigest())
        || !Arrays.equals(getChecksum().getHeader(), intent.getChecksum().getHeader())
        || visible < cut || durable < cut || (revision == 1 && visible != cut)
        || (finalized && durable != visible)
        || (visible == cut && !Arrays.equals(visibleHash, digest))
        || (durable == cut && !Arrays.equals(durableHash, digest))) {
      throw new IOException("Successor progress differs from its durable recovery origin");
    }
  }

  /** Population of length and digest requires physical verification under the writer lock. */
  DatacenterAsyncReplicaState checkpointResumed(long length, byte[] digest, boolean synced,
      String operation) throws IOException {
    if (!isResumedWriter() || finalized || digest == null || digest.length != 32
        || length < visible || length > getMaximumLength()
        || (length == visible && !Arrays.equals(digest, visibleHash))
        || (isSyncRequired() && !synced) || revision == Long.MAX_VALUE) {
      throw new IOException("Successor checkpoint changes retained prefix or sync guarantee");
    }
    long nextDurable = synced ? length : durable;
    if (boundary.equals(operation)) {
      if (length != visible || nextDurable != durable) {
        throw new IOException("Successor checkpoint retry changes retained progress");
      }
      return this;
    }
    return new DatacenterAsyncReplicaState(grant, format, revision + 1,
        new Prefix(length, digest), new Prefix(nextDurable, synced ? digest : durableHash),
        false, operation);
  }

  /** Seal the observed successor pair after DATA and checksums have been forced. */
  DatacenterAsyncReplicaState sealResumed(long length, byte[] digest, String operation)
      throws IOException {
    if (!isResumedWriter() || digest == null || digest.length != 32
        || length < visible || length > getMaximumLength()
        || (length == visible && !Arrays.equals(digest, visibleHash))) {
      throw new IOException("Successor seal changes retained prefix or exceeds capacity");
    }
    if (finalized) {
      if (!boundary.equals(operation) || length != visible || durable != length) {
        throw new IOException("Successor seal retry differs from its committed result");
      }
      return this;
    }
    if (revision == Long.MAX_VALUE || boundary.equals(operation)) {
      throw new IOException("Successor seal must use a distinct terminal boundary");
    }
    return new DatacenterAsyncReplicaState(grant, format, revision + 1,
        new Prefix(length, digest), new Prefix(length, digest), true, operation);
  }

  /** Arithmetic/ownership validation only; physical prefix evidence is a separate prerequisite. */
  DatacenterAsyncReplicaState confirm(VerifiedAsyncProof verified, long length, byte[] digest,
      boolean synced, boolean finish, String operation) throws IOException {
    if (verified == null || digest == null || digest.length != 32) {
      throw new IOException("Missing protected prefix authority/digest");
    }
    DatacenterAsyncProof next = DatacenterAsyncProof.fromBytes(verified.getEncodedProof());
    requireSameBinding(next, target);
    Claims c = next.getClaims();
    ExtendedBlock prefix = c.getBlock();
    prefix.setNumBytes(length);
    verified.requireScope(c.getFileId(), prefix, c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, false);
    if ((c.getSync() && !synced) || c.getEpoch() < grant.getClaims().getEpoch() || length < visible
        || (length == visible && !Arrays.equals(digest, visibleHash))
        || (finalized && (!finish || length != visible)) || revision == Long.MAX_VALUE) {
      throw new IOException("Protected confirmation regresses prefix/finalization/authority");
    }
    long newDurable = synced ? length : durable;
    byte[] newDurableHash = synced ? digest : durableHash;
    if (boundary.equals(operation)) {
      if (length != visible || newDurable != durable || finalized != finish) {
        throw new IOException("Protected boundary retry changes its result");
      }
      return this;
    }
    return new DatacenterAsyncReplicaState(next, format, revision + 1,
        new Prefix(length, digest), new Prefix(newDurable, newDurableHash), finish, operation);
  }

  void requireGrant(VerifiedAsyncProof verified) throws IOException {
    if (verified == null) {
      throw new IOException("Missing live grant for protected replica");
    }
    DatacenterAsyncProof current = DatacenterAsyncProof.fromBytes(verified.getEncodedProof());
    requireSameBinding(current, target);
    if (current.getClaims().getEpoch() < grant.getClaims().getEpoch()) {
      throw new IOException("Protected local state belongs to a newer authority");
    }
    Claims c = current.getClaims();
    verified.requireScope(c.getFileId(), getBlock(), c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, false);
  }

  public void requireRetirementInspection(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection inspection)
      throws IOException {
    proof.requireRetirementInspection(inspection);
    var old = grant.getClaims();
    if (proof.getClaims().getPurpose()
        != DatacenterAsyncProof.Purpose.RETIREMENT_INSPECTION_GRANT
        || (!isOriginalSealedWriter() && (!isImportedCopy() || isImportedPrefix() || !finalized))
        || proof.getClaims().getEpoch() < old.getEpoch()
        || visible != inspection.getIntent().getCapacity().getNumBytes()
        || !Arrays.equals(visibleHash, inspection.getContentDigest())
        || !Arrays.equals(getChecksum().getHeader(), inspection.getIntent().getChecksum()
            .getHeader())) {
      throw new IOException("Retirement inspection does not cover this sealed physical state");
    }
    proof.requireScope(old.getFileId(), getBlock(), proof.getClaims().getEpoch(),
        inspection.getIntent().getStreamId(), old.getContractDigest(), target, true);
  }

  /** Native caller still owes physical inspection, pool/epoch locks and durable quarantine. */
  public void requireRetirementCommand(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    proof.requireRetirementCommand(command);
    requireRetirementStateBinding(proof, command,
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
  }

  /** Cancellation does not authorize quarantine, data repair, or write access. */
  public void requireRetirementCancellation(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    proof.requireRetirementCancellation(command);
    requireRetirementStateBinding(proof, command,
        DatacenterAsyncProof.Purpose.RETIREMENT_CANCEL_GRANT);
  }

  public void requireRetirementReclamation(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    proof.requireRetirementReclamation(command);
    requireRetirementStateBinding(proof, command,
        DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT);
  }

  public void requireRetirementStatus(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    proof.requireRetirementStatus(command);
    requireRetirementStateBinding(proof, command,
        DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_GRANT);
  }

  private void requireRetirementStateBinding(VerifiedAsyncProof proof,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      DatacenterAsyncProof.Purpose purpose) throws IOException {
    var inspection = command.getTarget();
    var old = grant.getClaims();
    if (proof.getClaims().getPurpose() != purpose
        || (!isOriginalSealedWriter() && (!isImportedCopy() || isImportedPrefix() || !finalized))
        || proof.getClaims().getEpoch() < old.getEpoch()
        || visible != inspection.getIntent().getCapacity().getNumBytes()
        || !Arrays.equals(visibleHash, inspection.getContentDigest())
        || !Arrays.equals(getChecksum().getHeader(), inspection.getIntent().getChecksum()
            .getHeader())
        || !MessageDigest.isEqual(hash(toBytes()), command.getTargetFingerprint())) {
      throw new IOException("Retirement command does not cover this sealed physical incarnation");
    }
    proof.requireScope(old.getFileId(), getBlock(), proof.getClaims().getEpoch(),
        inspection.getIntent().getStreamId(), old.getContractDigest(), target,
        purpose != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_GRANT);
  }

  /** Fresh authority is separate from the historical owner intent retained on disk. */
  public void requireImportedSourceInspection(VerifiedAsyncProof verified) throws IOException {
    var old = grant.getClaims();
    if (verified == null
        || old.getPurpose() != DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT
        || !finalized) {
      throw new IOException("Imported sender requires a physical sealed-copy label");
    }
    var current = verified.getClaims();
    if (current.getPurpose() != DatacenterAsyncProof.Purpose.IMPORTED_SEALED_SOURCE_GRANT
        || current.getFileId() != old.getFileId() || current.getEpoch() < old.getEpoch()
        || !Arrays.equals(current.getContractDigest(), old.getContractDigest())
        || current.getBlock().getNumBytes() != visible || durable != visible
        || !Arrays.equals(current.getContentDigest(), visibleHash)) {
      throw new IOException("Imported source authority changes its sealed identity/content");
    }
    verified.requireScope(old.getFileId(), getBlock(), current.getEpoch(), current.getOperation(),
        old.getContractDigest(), target, false);
  }

  public void requireSourceInspection(VerifiedAsyncProof verified) throws IOException {
    if (verified == null || !grant.getClaims().getPurpose().isIntentBound()) {
      throw new IOException("Source inspection requires bound local metadata");
    }
    var next = DatacenterAsyncProof.fromBytes(verified.getEncodedProof());
    var claims = next.getClaims();
    if (isResumedWriter()) {
      requireResumedSourceInspection(claims);
    } else {
      requireSameBinding(next, target, DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT,
          false);
    }
    if (claims.getEpoch() < grant.getClaims().getEpoch()) {
      throw new IOException("Source inspection regresses authority epoch");
    }
    verified.requireScope(claims.getFileId(), getBlock(), claims.getEpoch(), claims.getOperation(),
        claims.getContractDigest(), target, false);
  }

  private void requireResumedSourceInspection(Claims claims) throws IOException {
    var admitted = grant.getClaims();
    var original = admitted.getBlock();
    var requested = claims.getBlock();
    if (claims.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT
        || admitted.getFileId() != claims.getFileId()
        || !original.getBlockPoolId().equals(requested.getBlockPoolId())
        || original.getBlockId() != requested.getBlockId()
        || original.getGenerationStamp() != requested.getGenerationStamp()
        || original.getNumBytes() != requested.getNumBytes()
        || !admitted.getOperation().equals(claims.getOperation())
        || !Arrays.equals(admitted.getContractDigest(), claims.getContractDigest())
        || !Arrays.equals(admitted.getAuthorityDigest(), claims.getAuthorityDigest())) {
      throw new IOException("Recovered source changes its original pipeline scope");
    }
  }

  DatacenterAsyncReplicaState confirmInspection(VerifiedAsyncProof verified, long length,
      byte[] digest, boolean synced, String operation) throws IOException {
    requireSourceInspection(verified);
    if (digest == null || digest.length != 32 || length < visible || length > getMaximumLength()
        || (length == visible && !Arrays.equals(digest, visibleHash))
        || ((isSyncRequired() || verified.getClaims().getSync()) && !synced)
        || (finalized && length != visible) || revision == Long.MAX_VALUE) {
      throw new IOException("Inspection cannot regress retained prefix or sync guarantee");
    }
    long nextDurable = synced ? length : durable;
    if (boundary.equals(operation)) {
      if (length != visible || nextDurable != durable) {
        throw new IOException("Inspection boundary retry changes retained result");
      }
      return this;
    }
    return new DatacenterAsyncReplicaState(grant, format, revision + 1,
        new Prefix(length, digest), new Prefix(nextDurable, synced ? digest : durableHash),
        finalized, operation); // Source inspection never replaces historical writer authority.
  }

  void requireRepairGrant(VerifiedAsyncProof verified) throws IOException {
    if (verified == null) {
      throw new IOException("Missing source-only repair authority");
    }
    DatacenterAsyncProof current = DatacenterAsyncProof.fromBytes(verified.getEncodedProof());
    requireSameBinding(current, target, true);
    Claims c = current.getClaims();
    if (c.getEpoch() < grant.getClaims().getEpoch()) {
      throw new IOException("Repair authority regresses protected local epoch");
    }
    verified.requireScope(c.getFileId(), getBlock(), c.getEpoch(), c.getOperation(),
        c.getContractDigest(), target, false);
  }

  public boolean isSyncRequired() {
    return grant.getClaims().getSync();
  }

  DatacenterAsyncReplicaState repaired(VerifiedAsyncProof verified, boolean synced,
      String operation) throws IOException {
    requireRepairGrant(verified);
    if ((isSyncRequired() && !synced) || revision == Long.MAX_VALUE) {
      throw new IOException("Repair cannot weaken original sync policy or overflow revision");
    }
    long newDurable = synced ? visible : durable;
    byte[] newDurableHash = synced ? visibleHash : durableHash;
    if (boundary.equals(operation)) {
      if (newDurable != durable) {
        throw new IOException("Repair boundary retry changes its result");
      }
      return this;
    }
    // Historical writer binding remains metadata; a repair capability never becomes WRITE.
    return new DatacenterAsyncReplicaState(grant, format, revision + 1,
        new Prefix(visible, visibleHash), new Prefix(newDurable, newDurableHash),
        finalized, operation);
  }

  /** Complete an already admitted bounded native operation; this is not fresh authority. */
  DatacenterAsyncReplicaState finishAdmitted(DatacenterAsyncPacketWriteContext context,
      long length, byte[] digest, boolean synced, String operation) throws IOException {
    context.check();
    requireSameBinding(DatacenterAsyncProof.fromBytes(context.admittedGrant()), target);
    if (length < visible || digest == null || digest.length != 32 || revision == Long.MAX_VALUE
        || (length == visible && !Arrays.equals(digest, visibleHash))
        || (isSyncRequired() && !synced) || (finalized && length != visible)) {
      throw new IOException("Admitted completion changes protected prefix/version/sync policy");
    }
    return new DatacenterAsyncReplicaState(grant, format, revision + 1,
        new Prefix(length, digest), new Prefix(synced ? length : durable,
            synced ? digest : durableHash), true, operation);
  }

  void requireSuccessor(DatacenterAsyncReplicaState next) throws IOException {
    if ((isOriginalSealedWriter() || (isImportedCopy() && !isImportedPrefix() && finalized))
        && next.isImportedCopy() && !next.isImportedPrefix()) {
      requireSealedCopySuccessor(next);
      return;
    }
    if (isImportedPrefix()) {
      requireImportedSuccessor(next);
      return;
    }
    requireSameBinding(next.grant, next.target);
    if (next.revision != revision + 1 || revision == Long.MAX_VALUE
        || boundary.equals(next.boundary) || format.type != next.format.type
        || format.bytesPerChecksum != next.format.bytesPerChecksum
        || next.grant.getClaims().getEpoch() < grant.getClaims().getEpoch()
        || next.visible < visible || next.durable < durable
        || (next.visible == visible && !Arrays.equals(next.visibleHash, visibleHash))
        || (next.durable == durable && !Arrays.equals(next.durableHash, durableHash))
        || (finalized && (!next.finalized || next.visible != visible))) {
      throw new IOException("Nonmonotonic protected replica state update");
    }
  }

  private void requireSameBinding(DatacenterAsyncProof next, Target own) throws IOException {
    requireSameBinding(next, own, false);
  }

  private void requireSameBinding(DatacenterAsyncProof next, Target own, boolean repair)
      throws IOException {
    Claims a = grant.getClaims();
    DatacenterAsyncProof.Purpose expected = repair
        ? (a.getPurpose().isIntentBound() ? DatacenterAsyncProof.Purpose.BOUND_REPAIR_GRANT
            : DatacenterAsyncProof.Purpose.LOCAL_PREFIX_REPAIR_GRANT)
        : a.getPurpose();
    requireSameBinding(next, own, expected, !repair);
  }

  private void requireSameBinding(DatacenterAsyncProof next, Target own,
      DatacenterAsyncProof.Purpose expected, boolean exactSync) throws IOException {
    Claims a = grant.getClaims();
    Claims b = next.getClaims();
    ExtendedBlock x = a.getBlock();
    ExtendedBlock y = b.getBlock();
    if (b.getPurpose() != expected
        || a.getFileId() != b.getFileId() || !sameTarget(target, own)
        || !x.getBlockPoolId().equals(y.getBlockPoolId()) || x.getBlockId() != y.getBlockId()
        || x.getGenerationStamp() != y.getGenerationStamp() || x.getNumBytes() != y.getNumBytes()
        || !a.getOperation().equals(b.getOperation()) || (exactSync && a.getSync() != b.getSync())
        || !MessageDigest.isEqual(a.getContractDigest(), b.getContractDigest())
        || !Arrays.equals(a.getAuthorityDigest(), b.getAuthorityDigest())
        || (isResumedWriter() && (a.getEpoch() != b.getEpoch()
            || !Arrays.equals(a.getContentDigest(), b.getContentDigest())))
        || !samePipeline(a.getTargets(), b.getTargets())) {
      throw new IOException("Protected state changes immutable block/owner/stream/pipeline");
    }
  }

  private static boolean samePipeline(List<Target> a, List<Target> b) {
    if (a.size() != b.size()) {
      return false;
    }
    for (int i = 0; i < a.size(); i++) {
      if (!sameTarget(a.get(i), b.get(i))) {
        return false;
      }
    }
    return true;
  }

  private static boolean sameTarget(Target a, Target b) {
    return a.getDatanodeUuid().equals(b.getDatanodeUuid())
        && a.getStorageId().equals(b.getStorageId());
  }

  /** Historical identity check. The caller must fence and inspect the physical replica. */
  public void requireFrozenWriterIntent(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    var claims = grant.getClaims();
    if (intent == null || finalized || isImportedCopy()
        || (claims.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT
            && !isResumedWriter())
        || claims.getFileId() != intent.getFileId()
        || !Arrays.equals(claims.getAuthorityDigest(), intent.digest())
        || !Arrays.equals(claims.getContractDigest(), intent.getContractDigest())
        || !claims.getBlock().equals(intent.getCapacity())
        || claims.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
        || claims.getEpoch() != intent.getAuthorityEpoch()
        || intent.getMembers().stream().noneMatch(member ->
            member.getDatanodeUuid().equals(target.getDatanodeUuid())
                && member.getStorageId().equals(target.getStorageId()))) {
      throw new IOException("Local STATE does not belong to the frozen original writer intent");
    }
  }

  public DataChecksum getChecksum() {
    return DataChecksum.newDataChecksum(format.type, format.bytesPerChecksum);
  }

  public long getRevision() {
    return revision;
  }
  public ExtendedBlock getBlock() {
    ExtendedBlock block = grant.getClaims().getBlock();
    block.setNumBytes(visible);
    return block;
  }
  public long getMaximumLength() {
    return grant.getClaims().getBlock().getNumBytes();
  }

  /** Match a verified release to the local sealed label, including its original file owner. */
  public void requireBlockRelease(VerifiedAsyncProof proof) throws IOException {
    var local = grant.getClaims();
    var release = proof.getClaims();
    var version = release.getBlock();
    var block = getBlock();
    var receiver = release.getTargets().get(0);
    if (release.getPurpose() != DatacenterAsyncProof.Purpose.BLOCK_RELEASE_GRANT
        || !finalized || release.getFileId() != local.getFileId()
        || release.getEpoch() < local.getEpoch() || !version.equals(block)
        || version.getGenerationStamp() != block.getGenerationStamp()
        || version.getNumBytes() != block.getNumBytes()
        || !receiver.getDatanodeUuid().equals(getDatanodeUuid())
        || !receiver.getStorageId().equals(getStorageId())) {
      throw new IOException("Block release differs from protected sealed state");
    }
  }

  public long getVisiblePrefix() {
    return visible;
  }
  public long getDurablePrefix() {
    return durable;
  }
  public byte[] getVisibleHash() {
    return visibleHash.clone();
  }
  public byte[] getDurableHash() {
    return durableHash.clone();
  }
  public boolean isFinalized() {
    return finalized;
  }
  public String getDatanodeUuid() {
    return target.getDatanodeUuid();
  }
  public String getStorageId() {
    return target.getStorageId();
  }

  public byte[] toBytes() throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      out.writeInt(MAGIC);
      out.writeInt(2);
      out.writeLong(revision);
      out.writeLong(visible);
      out.writeLong(durable);
      out.write(visibleHash);
      out.write(durableHash);
      out.writeBoolean(finalized);
      out.writeUTF(boundary);
      out.writeUTF(target.getDatanodeUuid());
      out.writeUTF(target.getStorageId());
      getChecksum().writeHeader(out);
      byte[] parent = grant.toBytes();
      out.writeInt(parent.length);
      out.write(parent);
    }
    byte[] body = bytes.toByteArray();
    if (body.length + 32 > MAX_BYTES) {
      throw new IOException("Oversized protected replica state");
    }
    bytes.write(hash(body));
    return bytes.toByteArray();
  }

  public static DatacenterAsyncReplicaState fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length < 32 || bytes.length > MAX_BYTES) {
      throw new IOException("Invalid bounded protected replica state");
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!MessageDigest.isEqual(hash(body), Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Corrupt protected replica state");
    }
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != MAGIC || in.readInt() != 2) {
        throw new IOException("Unsupported protected replica state format");
      }
      long revision = in.readLong();
      long visible = in.readLong();
      long durable = in.readLong();
      byte[] visibleHash = new byte[32];
      byte[] durableHash = new byte[32];
      in.readFully(visibleHash);
      in.readFully(durableHash);
      boolean finalized = in.readBoolean();
      String boundary = in.readUTF();
      Target target = new Target(in.readUTF(), in.readUTF());
      DataChecksum checksum = DataChecksum.newDataChecksum(in);
      int size = in.readInt();
      if (size <= 0 || size > DatacenterAsyncProof.MAX_BYTES || size != in.available()) {
        throw new IOException("Invalid persisted protected grant size");
      }
      byte[] parent = new byte[size];
      in.readFully(parent);
      DatacenterAsyncReplicaState state = new DatacenterAsyncReplicaState(
          DatacenterAsyncProof.fromBytes(parent), new Format(target, checksum), revision,
          new Prefix(visible, visibleHash), new Prefix(durable, durableHash), finalized, boundary);
      if (!Arrays.equals(bytes, state.toBytes())) {
        throw new IOException("Noncanonical protected replica state");
      }
      return state;
    }
  }

  static byte[] hash(byte[] bytes) throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(bytes);
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException("SHA-256 unavailable", impossible);
    }
  }
}
