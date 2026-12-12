/*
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
package org.apache.hadoop.hdfs.server.datanode.fsdataset.impl;

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Objects;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncRetirementResources;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptedState;
import org.apache.hadoop.hdfs.server.datanode.DatanodeUtil;
import org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard;
import org.apache.hadoop.util.DataChecksum;

/** Install unpublished new-GS metadata plus adopted STATE,
 * preserving original DATA and metadata. */
final class DatacenterAsyncWriterAdopter {
  interface Hook {
    void at(String phase) throws IOException;
  }
  private static volatile Hook hook = phase -> { };
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = Objects.requireNonNull(next);
    return old;
  }
  private DatacenterAsyncWriterAdopter() { }

  static ReplicaBeingWritten sourceReplica(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterTransition marker)
      throws IOException {
    var block = marker.getSource().getBlock();
    if (marker.getSource().isImportedPrefix()) {
      Path retained = store.writerImportedSourceDirectory(block);
      var directory = Files.notExists(retained.resolve(block.getBlockName()),
          LinkOption.NOFOLLOW_LINKS)
          ? DatanodeUtil.idToBlockDir(volume.getFinalizedDir(block.getBlockPoolId()),
              block.getBlockId())
          : retained.toFile();
      return new ReplicaBeingWritten(block.getLocalBlock(), volume, directory, null);
    }
    var initial = store.readWriterTransition(block.getBlockId()).getSource().getBlock();
    var directory = block.getGenerationStamp() == initial.getGenerationStamp()
        ? volume.getRbwDir(block.getBlockPoolId())
        : requireParent(store.writerCutPiece(
            block.getBlockId(), block.getGenerationStamp(), false)).toFile();
    return new ReplicaBeingWritten(block.getLocalBlock(), volume, directory, null);
  }

  /** Verify the original pair even if adoption stopped between its two durable renames. */
  static byte[] verifyImportedPreparedPair(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store, org.apache.hadoop.hdfs.protocol.ExtendedBlock block,
      long deadline, Guard authority) throws IOException {
    var state = store.readWriterAdoptionSource(block);
    var plan = store.readWriterAdoptionPlan(block);
    Path nativeDirectory = DatanodeUtil.idToBlockDir(
        volume.getFinalizedDir(block.getBlockPoolId()), block.getBlockId()).toPath();
    Path retained = store.writerImportedSourceDirectory(block);
    String dataName = block.getBlockName();
    String metaName = DatanodeUtil.getMetaName(dataName, block.getGenerationStamp());
    Path data = soleImportedPiece(nativeDirectory, retained, dataName);
    Path meta = soleImportedPiece(nativeDirectory, retained, metaName);
    if (!state.isImportedPrefix()
        || (requireParent(data).equals(retained) && !requireParent(meta).equals(retained))) {
      throw new IOException("Imported writer source pair is outside the expected adoption state");
    }
    var replica = new ReplicaBeingWritten(state.getBlock().getLocalBlock(), volume,
        requireParent(data).toFile(), null) {
      @Override
      public java.io.File getMetaFile() {
        return meta.toFile();
      }
    };
    var dataBefore = attributes(data);
    var metaBefore = attributes(meta);
    byte[] digest = verifyAdoptionSource(replica, plan, deadline, authority);
    unchanged(dataBefore, attributes(data));
    unchanged(metaBefore, attributes(meta));
    authority.check();
    return digest;
  }

  private static Path soleImportedPiece(Path nativeDirectory, Path retained, String name)
      throws IOException {
    Path original = nativeDirectory.resolve(name);
    Path moved = retained.resolve(name);
    if (Files.notExists(moved, LinkOption.NOFOLLOW_LINKS)) {
      return original;
    }
    if (!Files.notExists(original, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Imported writer source has duplicate pair pieces");
    }
    return moved;
  }

  static byte[] verifyAdoptionSource(ReplicaBeingWritten replica,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptionPlan plan,
      long deadline, Guard authority) throws IOException {
    var decision = plan.getTarget().getDecision();
    var state = plan.getMarker().getSource();
    if (state.isImportedPrefix()) {
      return DatacenterAsyncReplicaVerifier.verifyPrefix(replica, state.getBlock(),
          decision.getCut(), false, deadline, state, authority);
    }
    return DatacenterAsyncFrozenWriterInspection.inspect(replica, decision.getHead(), state,
        decision.getCut(), deadline, authority);
  }

  /** Read-only current physical observation; no force, metadata repair or STATE mutation. */
  static byte[] status(FsVolumeImpl volume, DatacenterAsyncReplicaStateStore store,
      DatacenterAsyncWriterAdoptionCommand command, long deadline, Guard authority)
      throws IOException {
    authority.check();
    var block = command.getScope().getIntent().getCapacity();
    var state = store.readWriterAdoptedState(block);
    state.getPlan().requireStatusQuery(command);
    var physical = state.getBlock();
    physical.setNumBytes(state.getDataLength());
    var source = sourceReplica(volume, store, state.getPlan().getMarker());
    var replica = new ReplicaBeingWritten(physical.getLocalBlock(), volume,
        source.getBlockFile().getParentFile(), null);
    Path data = replica.getBlockFile().toPath();
    Path meta = replica.getMetaFile().toPath();
    var dataBefore = attributes(data);
    var metaBefore = attributes(meta);
    if (dataBefore.size() != state.getDataLength()
        || metaBefore.size() != state.getMetadataLength()) {
      throw new IOException("Adopted-status physical pair length changed");
    }
    var choice = state.getPlan().getTarget().getDecision();
    byte[] cut = DatacenterAsyncReplicaVerifier.verifyPrefix(replica, physical, choice.getCut(),
        false, deadline, state.getPlan().getMarker().getSource(), authority);
    if (!Arrays.equals(cut, choice.getContentDigest())
        || !Arrays.equals(state.getDataHash(), readFingerprint(data, deadline, authority))
        || !Arrays.equals(state.getMetadataHash(), readFingerprint(meta, deadline, authority))) {
      throw new IOException("Adopted-status DATA or new-GS metadata changed");
    }
    unchanged(dataBefore, attributes(data));
    unchanged(metaBefore, attributes(meta));
    if (!Arrays.equals(state.toBytes(),
        store.readWriterAdoptedState(block).toBytes())) {
      throw new IOException("Adopted-status state changed during physical observation");
    }
    authority.check();
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    return state.toBytes();
  }

  static final class PreparedWriter {
    private final ReplicaBeingWritten replica;
    private final byte[] binding;

    private PreparedWriter(ReplicaBeingWritten replica, byte[] binding) {
      this.replica = replica;
      this.binding = binding.clone();
    }

    ReplicaBeingWritten replica() {
      return replica;
    }

    byte[] binding() {
      return binding.clone();
    }
  }

  static PreparedWriter beginPublication(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      VerifiedAsyncProof grant, long deadline, Guard authority) throws IOException {
    authority.check();
    grant.requireWriterPublication(command);
    var migration = org.apache.hadoop.hdfs.server.blockmanagement
        .DatacenterAsyncWriterAdoptionOutcome.fromBytes(command.getMigration());
    var state = DatacenterAsyncWriterAdoptedState.fromBytes(status(volume, store,
        command.getTarget(), deadline, authority)); // CRC/full pair hashes, no new DATA force.
    state.getPlan().requireCommand(command.getTarget());
    migration.requireMemberState(state);
    var source = state.getPlan().getMarker().getSource();
    if (source.isImportedPrefix()) {
      var block = source.getBlock();
      var nativeDirectory = DatanodeUtil.idToBlockDir(
          volume.getFinalizedDir(block.getBlockPoolId()), block.getBlockId()).toPath();
      var retained = store.writerImportedSourceDirectory(block).resolve(block.getBlockName());
      if (!Files.isRegularFile(retained, LinkOption.NOFOLLOW_LINKS)
          || !Files.notExists(nativeDirectory.resolve(block.getBlockName()),
              LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Writer publication requires a private imported source");
      }
    }
    var intent = org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterPublicationIntent
        .create(migration, state);
    authority.check();
    grant.requireWriterPublication(command);
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    byte[] result = store.beginWriterPublication(intent, command, grant);
    Guard check = () -> {
      authority.check();
      DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    };
    byte[] metadataHash = stageCutMetadata(volume, store, state, deadline, check);
    stageCutData(volume, store, state, deadline, check);
    check.check();
    store.commitStagedWriterCut(state.getBlock().getBlockId(), metadataHash, command, grant);
    installCutPair(store, state, check);
    check.check();
    store.commitInstalledWriter(state.getBlock().getBlockId(), command, grant);
    var replica = openInstalledRbw(volume, store, state, check);
    if (replica.getBytesAcked() != state.getBlock().getNumBytes()
        || replica.getBytesOnDisk() != replica.getBytesAcked()) {
      throw new IOException("Installed RBW counters differ from the committed cut");
    }
    authority.check();
    grant.requireWriterPublication(command);
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    return new PreparedWriter(replica, result);
  }

  static ReplicaBeingWritten checkPreparedActivation(PreparedWriter prepared,
      FsVolumeImpl volume, DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      Guard check) throws IOException {
    check.check();
    long id = command.getScope().getIntent().getCapacity().getBlockId();
    var state = store.readWriterAdoptedState(command.getScope().getIntent().getCapacity());
    state.getPlan().requireCommand(command.getTarget());
    var installed = store.readCurrentInstalledWriter(id);
    if (!Arrays.equals(command.getMigration(), installed.getMigration().toBytes())
        || !Arrays.equals(prepared.binding(),
            org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
                .hash(installed.toBytes()))) {
      throw new IOException("Installed writer changed after preparation");
    }
    return checkPreparedReplica(prepared, volume, store, state, check);
  }

  static ReplicaBeingWritten checkPreparedReplica(PreparedWriter prepared, FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store, DatacenterAsyncWriterAdoptedState state, Guard check)
      throws IOException {
    var reopened = openInstalledRbw(volume, store, state, check);
    var replica = prepared.replica();
    if (replica.getVolume() != volume
        || replica.getGenerationStamp() != reopened.getGenerationStamp()
        || !replica.getBlockFile().equals(reopened.getBlockFile())
        || !replica.getMetaFile().equals(reopened.getMetaFile())
        || replica.getBytesAcked() != reopened.getBytesAcked()
        || replica.getBytesOnDisk() != reopened.getBytesOnDisk()) {
      throw new IOException("Prepared writer no longer matches the installed RBW");
    }
    return replica;
  }

  /** Build a detached RBW; the ordinary dataset map still belongs to the WRITE transition. */
  private static ReplicaBeingWritten openInstalledRbw(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store, DatacenterAsyncWriterAdoptedState state, Guard check)
      throws IOException {
    check.check();
    var block = state.getBlock();
    long id = block.getBlockId();
    long stamp = block.getGenerationStamp();
    var recorded = store.readCurrentInstalledWriter(id);
    recorded.requireState(state);
    Path data = store.writerCutPiece(id, stamp, false);
    Path meta = store.writerCutPiece(id, stamp, true);
    var replica = new ReplicaBeingWritten(block.getLocalBlock(), volume,
        requireParent(data).toFile(), null);
    if (!replica.getBlockFile().toPath().equals(data)
        || !replica.getMetaFile().toPath().equals(meta)) {
      throw new IOException("Installed RBW paths differ from the verified pair");
    }
    var checksum = state.getPlan().getMarker().getSource().getChecksum();
    byte[] last = verifyInstalledRbwTail(data, meta, block.getNumBytes(), checksum, check);
    replica.setLastChecksumAndDataLen(block.getNumBytes(), last);
    return replica;
  }

  static byte[] verifyInstalledRbwTail(Path data, Path meta, long length,
      DataChecksum checksum, Guard check) throws IOException {
    check.check();
    int chunk = checksum.getBytesPerChecksum();
    int tailLength = (int) ((length - 1) % chunk + 1);
    byte[] tail = new byte[tailLength];
    byte[] expected = new byte[checksum.getChecksumSize()];
    try (var contents = FileChannel.open(data, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
        var metadata = FileChannel.open(meta, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      var header = BlockMetadataHeader.preadHeader(metadata);
      DatacenterAsyncRetirementResources.charge(BlockMetadataHeader.getHeaderSize());
      if (header.getVersion() != BlockMetadataHeader.DATACENTER_ASYNC_VERSION
          || !Arrays.equals(header.getChecksum().getHeader(), checksum.getHeader())) {
        throw new IOException("Installed RBW checksum header differs from the original writer");
      }
      if (length == 0) {
        if (contents.size() != 0 || metadata.size() != BlockMetadataHeader.getHeaderSize()) {
          throw new IOException("Empty installed RBW has unexpected data or checksums");
        }
        check.check();
        return null;
      }
      contents.position(length - tailLength);
      metadata.position(metadata.size() - expected.length);
      readFully(contents, tail);
      readFully(metadata, expected);
    }
    checksum.reset();
    checksum.update(tail, 0, tail.length);
    byte[] actual = new byte[expected.length];
    checksum.writeValue(actual, 0, false);
    if (!Arrays.equals(actual, expected)) {
      throw new IOException("Installed RBW last checksum does not match DATA");
    }
    check.check();
    return expected;
  }

  private static void readFully(FileChannel channel, byte[] bytes) throws IOException {
    var buffer = ByteBuffer.wrap(bytes);
    while (buffer.hasRemaining()) {
      if (channel.read(buffer) < 0) {
        throw new IOException("Truncated installed RBW file");
      }
    }
    DatacenterAsyncRetirementResources.charge(bytes.length);
  }

  private static void installCutPair(DatacenterAsyncReplicaStateStore store,
      DatacenterAsyncWriterAdoptedState state, Guard check) throws IOException {
    var block = state.getBlock();
    long id = block.getBlockId();
    long stamp = block.getGenerationStamp();
    check.check();
    Path install = store.createWriterInstallDirectory(id, stamp);
    installCutPiece(store, id, stamp, false, install, check);
    installCutPiece(store, id, stamp, true, install, check);
  }

  private static void installCutPiece(DatacenterAsyncReplicaStateStore store,
      long block, long stamp, boolean metadata, Path install, Guard check) throws IOException {
    check.check();
    Path source = store.writerCutPiece(block, stamp, metadata);
    Path target = install.resolve(DatacenterAsyncReplicaStateStore.writerCutPieceName(
        block, stamp, metadata));
    if (!source.equals(target)) {
      Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
      hook.at(metadata ? "afterInstallCutMetadata" : "afterInstallCutData");
    }
    // Force both parents of the rename, including when a retry finds an installed piece.
    Path stagingDirectory = store.writerCutStagingPath(block, stamp, false).getParent();
    for (Path dir : new Path[]{install, stagingDirectory}) {
      try (var channel = FileChannel.open(dir, StandardOpenOption.READ,
          LinkOption.NOFOLLOW_LINKS)) {
        channel.force(true);
      }
    }
  }

  private static void stageCutData(FsVolumeImpl volume, DatacenterAsyncReplicaStateStore store,
      DatacenterAsyncWriterAdoptedState state, long deadline, Guard check) throws IOException {
    var block = state.getBlock();
    var choice = state.getPlan().getTarget().getDecision();
    var source = sourceReplica(volume, store, state.getPlan().getMarker());
    Path destination = store.writerCutPiece(block.getBlockId(), block.getGenerationStamp(),
        false);
    Path staged = store.writerCutStagingPath(block.getBlockId(), block.getGenerationStamp(),
        false);
    Path temporary = staged.resolveSibling("." + staged.getFileName() + ".tmp");
    check.check();
    Files.deleteIfExists(temporary);
    if (Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
      if (volume.getAvailable() < choice.getCut()) {
        throw new IOException("Insufficient space to stage the recovered DATA cut");
      }
      try {
        createCutData(source.getBlockFile().toPath(), temporary, state, check);
        hook.at("afterCutDataFileSync");
        check.check();
        Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE);
        hook.at("afterCutDataRename");
      } finally {
        Files.deleteIfExists(temporary);
      }
    } else if (attributes(destination).size() != choice.getCut()
        || !Arrays.equals(readFingerprint(destination, deadline, check),
            choice.getContentDigest())) {
      throw new IOException("Existing staged writer DATA differs from the committed cut");
    }
    check.check();
    try (var directory = FileChannel.open(requireParent(destination), StandardOpenOption.READ,
        LinkOption.NOFOLLOW_LINKS)) {
      directory.force(true);
    }
  }

  private static void createCutData(Path source, Path temporary,
      DatacenterAsyncWriterAdoptedState state, Guard check) throws IOException {
    var choice = state.getPlan().getTarget().getDecision();
    Files.createFile(temporary,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    var digest = newDigest();
    try (var input = new DataInputStream(DatacenterAsyncRetirementResources.track(
        Files.newInputStream(source, LinkOption.NOFOLLOW_LINKS)));
        var file = FileChannel.open(temporary, StandardOpenOption.WRITE,
            LinkOption.NOFOLLOW_LINKS)) {
      byte[] bytes = new byte[64 * 1024];
      for (long remaining = choice.getCut(); remaining > 0;) {
        check.check();
        int count = (int) Math.min(bytes.length, remaining);
        input.readFully(bytes, 0, count);
        digest.update(bytes, 0, count);
        ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, count);
        while (buffer.hasRemaining()) {
          file.write(buffer);
        }
        remaining -= count;
      }
      if (!Arrays.equals(digest.digest(), choice.getContentDigest())) {
        throw new IOException("Staged DATA does not match the committed cut");
      }
      check.check();
      file.force(true);
    }
  }

  private static byte[] stageCutMetadata(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store, DatacenterAsyncWriterAdoptedState state,
      long deadline, Guard check) throws IOException {
    var block = state.getBlock();
    var source = sourceReplica(volume, store, state.getPlan().getMarker());
    Path destination = store.writerCutPiece(block.getBlockId(), block.getGenerationStamp(),
        true);
    Path staged = store.writerCutStagingPath(block.getBlockId(), block.getGenerationStamp(),
        true);
    Path temporary = staged.resolveSibling("." + staged.getFileName() + ".tmp");
    // The pool write lock gives this block exclusive ownership of its scratch path.
    check.check();
    Files.deleteIfExists(temporary);
    Files.createFile(temporary,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    try {
      var choice = state.getPlan().getTarget().getDecision();
      try (var input = new DataInputStream(DatacenterAsyncRetirementResources.track(
          Files.newInputStream(source.getBlockFile().toPath(), LinkOption.NOFOLLOW_LINKS)));
          var file = FileChannel.open(temporary, StandardOpenOption.WRITE,
              LinkOption.NOFOLLOW_LINKS);
          var output = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(
              file)))) {
        byte[] digest = writeCutMetadata(input, output,
            state.getPlan().getMarker().getSource().getChecksum(), choice.getCut(), check);
        if (!Arrays.equals(digest, choice.getContentDigest())) {
          throw new IOException("Staged writer checksums do not match the committed cut");
        }
        check.check();
        output.flush();
        file.force(true);
      }
      hook.at("afterCutMetadataFileSync");
      check.check();
      byte[] metadataHash = readFingerprint(temporary, deadline, check);
      check.check();
      if (!Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
        attributes(destination);
        if (!Arrays.equals(readFingerprint(destination, deadline, check), metadataHash)) {
          throw new IOException("Existing staged writer checksum metadata differs");
        }
      } else {
        Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE);
      }
      hook.at("afterCutMetadataRename");
      try (var directory = FileChannel.open(requireParent(destination), StandardOpenOption.READ,
          LinkOption.NOFOLLOW_LINKS)) {
        directory.force(true);
      }
      return metadataHash;
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  static byte[] writeCutMetadata(DataInputStream data, DataOutputStream metadata,
      DataChecksum checksum, long length, Guard check) throws IOException {
    var digest = newDigest();
    metadata.writeShort(BlockMetadataHeader.DATACENTER_ASYNC_VERSION);
    checksum.writeHeader(metadata);
    byte[] chunk = new byte[checksum.getBytesPerChecksum()];
    long nextCheck = 0;
    for (long remaining = length; remaining > 0;) {
      long offset = length - remaining;
      if (offset >= nextCheck) {
        check.check();
        nextCheck = offset + 64 * 1024;
      }
      int count = (int) Math.min(chunk.length, remaining);
      data.readFully(chunk, 0, count);
      digest.update(chunk, 0, count);
      checksum.reset();
      checksum.update(chunk, 0, count);
      metadata.writeInt((int) checksum.getValue());
      remaining -= count;
    }
    return digest.digest();
  }

  private static MessageDigest newDigest() throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException("SHA-256 unavailable", unavailable);
    }
  }

  private static byte[] readFingerprint(Path file, long deadline, Guard authority)
      throws IOException {
    final MessageDigest sha;
    try {
      sha = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException("SHA-256 unavailable", unavailable);
    }
    try (var input = DatacenterAsyncRetirementResources.track(Files.newInputStream(file,
        LinkOption.NOFOLLOW_LINKS))) {
      byte[] bytes = new byte[64 * 1024];
      int size;
      while ((size = input.read(bytes)) != -1) {
        authority.check();
        DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
        sha.update(bytes, 0, size);
      }
    }
    authority.check();
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    return sha.digest();
  }

  static byte[] commit(FsVolumeImpl volume, DatacenterAsyncReplicaStateStore store,
      DatacenterAsyncWriterAdoptionCommand command, VerifiedAsyncProof grant, long deadline,
      Guard authority) throws IOException {
    check(grant, command, deadline, authority);
    var oldBlock = command.getScope().getIntent().getCapacity();
    var previous = store.hasWriterAdoptedState(oldBlock)
        ? store.readWriterAdoptedState(oldBlock) : null;
    var plan = previous == null ? store.readWriterAdoptionPlan(oldBlock)
        : new org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptionPlan(
            org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
                .fromBytes(command.getTarget()), previous.getPlan().getMarker());
    if (previous != null) {
      previous.getPlan().requireSuccessor(plan);
    }
    plan.requireCommand(command);
    if (previous == null) {
      store.readWriterAdoptionSource(oldBlock); // Revalidate the retained source STATE.
    }
    var choice = plan.getTarget().getDecision();
    if (previous == null && plan.getMarker().getSource().isImportedPrefix()) {
      retainImportedPair(volume, store, plan.getMarker().getSource().getBlock(),
          () -> check(grant, command, deadline, authority));
    }
    var replica = sourceReplica(volume, store, plan.getMarker());
    byte[] cut = verifyAdoptionSource(replica, plan, deadline, authority);
    if (!Arrays.equals(cut, choice.getContentDigest())) {
      throw new IOException("Adoption cut differs from committed choice");
    }
    Path data = replica.getBlockFile().toPath();
    Path oldMeta = replica.getMetaFile().toPath();
    Path newMeta = oldMeta.resolveSibling(DatanodeUtil.getMetaName(oldBlock.getBlockName(),
        plan.getTarget().getTarget().getAllocatedBlock().getGenerationStamp()));
    var dataBefore = attributes(data);
    var metaBefore = attributes(oldMeta);
    byte[] dataHash = hash(data, grant, command, deadline, authority);
    byte[] metaHash = hash(oldMeta, grant, command, deadline, authority);
    force(data);
    installMetadata(oldMeta, newMeta, metaHash, grant, command, deadline, authority);
    check(grant, command, deadline, authority);
    try (var directory = FileChannel.open(requireParent(newMeta), StandardOpenOption.READ)) {
      directory.force(true);
    }
    hook.at("afterPairDirectorySync");
    check(grant, command, deadline, authority);
    unchanged(dataBefore, attributes(data));
    unchanged(metaBefore, attributes(oldMeta));
    if (!Arrays.equals(dataHash, hash(data, grant, command, deadline, authority))
        || !Arrays.equals(metaHash, hash(newMeta, grant, command, deadline, authority))) {
      throw new IOException("Adoption physical pair changed before STATE commit");
    }
    var adopted = new DatacenterAsyncWriterAdoptedState(plan, dataBefore.size(), metaBefore.size(),
        dataHash, metaHash);
    if (previous != null) {
      previous.requireSuccessor(adopted);
    }
    check(grant, command, deadline, authority);
    byte[] result = store.commitWriterAdoption(adopted, command, grant);
    check(grant, command, deadline, authority);
    return result;
  }

  private static void retainImportedPair(FsVolumeImpl volume,
      DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.protocol.ExtendedBlock block, Guard guard) throws IOException {
    Path nativeDirectory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(block.getBlockPoolId()),
        block.getBlockId()).toPath();
    Path retained = store.writerImportedSourceDirectory(block);
    String data = block.getBlockName();
    String meta = DatanodeUtil.getMetaName(data, block.getGenerationStamp());
    moveImportedPiece(nativeDirectory, retained, meta, guard);
    hook.at("afterImportedMetadataMove");
    moveImportedPiece(nativeDirectory, retained, data, guard);
  }

  private static void moveImportedPiece(Path from, Path to, String name, Guard guard)
      throws IOException {
    guard.check();
    Path source = from.resolve(name);
    Path target = to.resolve(name);
    if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
      var before = attributes(source);
      force(source);
      guard.check();
      Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
      unchanged(before, attributes(target));
    } else {
      attributes(target);
      if (!Files.notExists(source, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Imported writer source has duplicate pair pieces");
      }
    }
    try (var destination = FileChannel.open(to, StandardOpenOption.READ);
        var original = FileChannel.open(from, StandardOpenOption.READ)) {
      destination.force(true);
      original.force(true);
    }
    guard.check();
  }

  private static void installMetadata(Path oldMeta, Path newMeta, byte[] expected,
      VerifiedAsyncProof grant, DatacenterAsyncWriterAdoptionCommand command, long deadline,
      Guard authority) throws IOException {
    if (Files.exists(newMeta, LinkOption.NOFOLLOW_LINKS)) {
      if (!Arrays.equals(expected, hash(newMeta, grant, command, deadline, authority))) {
        throw new IOException("Refusing unknown or changed adopted checksum metadata");
      }
      force(newMeta);
      return;
    }
    Path temporary = Files.createTempFile(requireParent(newMeta), ".async-adoption-", ".tmp",
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    try {
      try (InputStream input = DatacenterAsyncRetirementResources.track(
          Files.newInputStream(oldMeta, LinkOption.NOFOLLOW_LINKS));
          var output = FileChannel.open(temporary, StandardOpenOption.WRITE,
              LinkOption.NOFOLLOW_LINKS)) {
        byte[] bytes = new byte[64 * 1024];
        int size;
        while ((size = input.read(bytes)) != -1) {
          check(grant, command, deadline, authority);
          var buffer = ByteBuffer.wrap(bytes, 0, size);
          while (buffer.hasRemaining()) {
            output.write(buffer);
          }
        }
        check(grant, command, deadline, authority);
        output.force(true);
      }
      hook.at("afterMetadataFileSync");
      check(grant, command, deadline, authority);
      if (!Arrays.equals(expected, hash(temporary, grant, command, deadline, authority))) {
        throw new IOException("Adopted temporary metadata differs from verified original");
      }
      Files.move(temporary, newMeta, StandardCopyOption.ATOMIC_MOVE);
      hook.at("afterMetadataRename");
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  private static void force(Path file) throws IOException {
    attributes(file);
    try (var channel = FileChannel.open(file, StandardOpenOption.WRITE,
        LinkOption.NOFOLLOW_LINKS)) {
      channel.force(true);
    }
  }
  private static BasicFileAttributes attributes(Path file) throws IOException {
    var value = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!value.isRegularFile() || value.fileKey() == null
        || ((Number) Files.getAttribute(file, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
            .longValue() != 1) {
      throw new IOException("Adoption requires owned regular non-hardlinked pair files");
    }
    return value;
  }
  private static void unchanged(BasicFileAttributes before, BasicFileAttributes after)
      throws IOException {
    if (before.size() != after.size() || !Objects.equals(before.fileKey(), after.fileKey())
        || !before.lastModifiedTime().equals(after.lastModifiedTime())) {
      throw new IOException("Original adoption pair changed under mutation ownership");
    }
  }
  private static byte[] hash(Path file, VerifiedAsyncProof grant,
      DatacenterAsyncWriterAdoptionCommand command, long deadline, Guard authority)
      throws IOException {
    attributes(file);
    final MessageDigest sha;
    try {
      sha = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException("SHA-256 unavailable", unavailable);
    }
    try (var input = DatacenterAsyncRetirementResources.track(Files.newInputStream(file,
        LinkOption.NOFOLLOW_LINKS))) {
      byte[] bytes = new byte[64 * 1024];
      int size;
      while ((size = input.read(bytes)) != -1) {
        check(grant, command, deadline, authority);
        sha.update(bytes, 0, size);
      }
    }
    check(grant, command, deadline, authority);
    return sha.digest();
  }
  private static void check(VerifiedAsyncProof grant, DatacenterAsyncWriterAdoptionCommand command,
      long deadline, Guard authority) throws IOException {
    authority.check();
    grant.requireWriterAdoption(command);
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
  }
}
