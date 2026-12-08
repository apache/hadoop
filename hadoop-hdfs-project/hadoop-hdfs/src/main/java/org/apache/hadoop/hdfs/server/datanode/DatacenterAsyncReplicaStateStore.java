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

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireFileName;
import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand;

/**
 * Per-volume local metadata store. Not storage activation or data admission.
 * Native volume and epoch-guard ownership must cover its whole lifetime; this
 * store does not acquire the native volume's cross-process lock on their behalf.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncReplicaStateStore {
  interface Hook {
    void at(Path record, String phase) throws IOException;
  }
  private static volatile Hook hook = (record, phase) -> { };
  private static final int WRITER_CUT_RECORD_LENGTH = Integer.BYTES + Long.BYTES + 4 * 32;
  private static final int INSTALLED_WRITER_MAGIC = 0x44574931; // DWI1
  private static final int WRITER_RESUME_MAGIC = 0x44575231; // DWR1
  private static final int INSTALLED_WRITER_OVERHEAD = Integer.BYTES + 2 * 32;
  private static final Object[] STRIPES = new Object[256];
  static {
    for (int i = 0; i < STRIPES.length; i++) {
      STRIPES[i] = new Object();
    }
  }
  private final Path directory;
  private final String pool;
  private final Target owner;
  private final String generation;

  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }

  DatacenterAsyncReplicaStateStore(Path supplied, String pool, String datanode,
      String storage, String generation, boolean create) throws IOException {
    if (supplied == null || supplied.getParent() == null || supplied.getFileName() == null
        || pool == null || pool.isEmpty() || pool.length() > 256) {
      throw new IOException("Invalid protected replica store location/pool");
    }
    try {
      if (generation == null || !UUID.fromString(generation).toString().equals(generation)) {
        throw new IllegalArgumentException("Noncanonical activation generation");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid protected store generation", invalid);
    }
    this.directory = requireParent(supplied.toAbsolutePath()).toRealPath()
        .resolve(supplied.getFileName());
    this.pool = pool;
    this.owner = new Target(datanode, storage);
    this.generation = generation;
    synchronized (stripe(directory)) {
      if (create) {
        if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Cannot overwrite protected replica store activation");
        }
        Files.createDirectory(directory, PosixFilePermissions.asFileAttribute(
            PosixFilePermissions.fromString("rwx------")));
        forceDirectory(requireParent(directory));
        writeAtomic(directory.resolve("identity"), identity());
      }
      if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)
          || !Files.getPosixFilePermissions(directory).equals(
              PosixFilePermissions.fromString("rwx------"))
          || !Arrays.equals(identity(), readBounded(directory.resolve("identity"), 4096))) {
        throw new IOException("Missing/corrupt/wrong-owner protected store identity");
      }
    }
  }

  private static Object stripe(Path path) {
    return STRIPES[(path.hashCode() & Integer.MAX_VALUE) % STRIPES.length];
  }

  private Path path(long blockId) throws IOException {
    if (blockId == 0) {
      throw new IOException("Invalid protected block ID");
    }
    return directory.resolve("blk_" + blockId + ".state");
  }

  private void requireOwner(DatacenterAsyncReplicaState state, long blockId) throws IOException {
    if (state.getBlock().getBlockId() != blockId
        || !state.getBlock().getBlockPoolId().equals(pool)
        || !owner.getDatanodeUuid().equals(state.getDatanodeUuid())
        || !owner.getStorageId().equals(state.getStorageId())) {
      throw new IOException("Protected replica label belongs to another native owner/volume");
    }
  }

  /** A local classification signal, not evidence that the record is valid or bytes are durable. */
  public boolean hasState(long blockId) throws IOException {
    if (hasRetirement(blockId) || hasWriterTransition(blockId) || hasArmedBlockRelease(blockId)
        || !Files.notExists(blockReleasePath(blockId), LinkOption.NOFOLLOW_LINKS)) {
      return true; // Retained operation records keep the incarnation protected.
    }
    try {
      Files.readAttributes(path(blockId), java.nio.file.attribute.BasicFileAttributes.class,
          LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException missing) {
      return false;
    }
  }

  /** Missing/corrupt is an error, never permission to reinterpret a protected block as ordinary. */
  public DatacenterAsyncReplicaState read(long blockId) throws IOException {
    Path path = path(blockId);
    synchronized (stripe(path)) {
      if (!Files.notExists(writerPlacementPath(blockId), LinkOption.NOFOLLOW_LINKS)) {
        return readPlacedWriter(blockId);
      }
      requireNotRetired(blockId);
      DatacenterAsyncReplicaState state = DatacenterAsyncReplicaState.fromBytes(
          readBounded(path, DatacenterAsyncReplicaState.MAX_BYTES));
      requireOwner(state, blockId);
      if (state.isResumedWriter()) {
        throw new IOException("Successor progress requires the separate writer state path");
      }
      return state;
    }
  }

  /**
   * Caller already holds block/native epoch authority and physical prefix proof.
   * An uncertain outcome gives NO data/ACK permission. An identical retry forces
   * file and directory again; merely finding the new bytes is not durability.
   */
  void write(DatacenterAsyncReplicaState next) throws IOException {
    long blockId = next.getBlock().getBlockId();
    requireOwner(next, blockId);
    if (next.isResumedWriter()) {
      throw new IOException("Successor progress cannot replace original writer STATE");
    }
    Path path = path(blockId);
    byte[] bytes = next.toBytes();
    synchronized (stripe(path)) {
      requireNotRetired(blockId);
      requireNotReleased(blockId);
      if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
        DatacenterAsyncReplicaState old = read(blockId);
        if (!Arrays.equals(old.toBytes(), bytes)) {
          old.requireSuccessor(next);
        }
      } else if (next.getRevision() != 1) {
        throw new IOException("Missing protected state requires explicit native recovery");
      }
      writeAtomic(path, bytes);
    }
  }

  /** Any retained marker hides the native data/meta pair until aware reconciliation. */
  public boolean hasPendingPublication(long blockId) throws IOException {
    if (hasWriterTransition(blockId) && !isWriterPlacementComplete(blockId)) {
      return true;
    }
    try {
      Files.readAttributes(pendingPath(blockId), java.nio.file.attribute.BasicFileAttributes.class,
          LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  private Path blockReleasePath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".release");
  }

  byte[] readBlockRelease(long blockId) throws IOException {
    return readBounded(blockReleasePath(blockId), DatacenterAsyncReplicaState.MAX_BYTES);
  }

  /**
   * Record the exact sealed label before altering the native pair. Caller holds the
   * pool write lock and its current authority lease. The record is planning evidence.
   */
  public void prepareBlockRelease(VerifiedAsyncProof grant, ReclamationGuard guard)
      throws IOException {
    long id = grant.getClaims().getBlock().getBlockId();
    Path record = blockReleasePath(id);
    synchronized (stripe(path(id))) {
      guard.check();
      if (hasPendingPublication(id)) {
        throw new IOException("Cannot prepare release during protected publication");
      }
      var state = read(id);
      state.requireBlockRelease(grant);
      byte[] expected = state.toBytes();
      if (!Files.notExists(record, LinkOption.NOFOLLOW_LINKS)
          && !Arrays.equals(expected, readBlockRelease(id))) {
        throw new IOException("Block release retry changes the sealed local label");
      }
      guard.check();
      writeAtomic(record, expected); // Re-force the same bytes after an uncertain rename.
      guard.check();
    }
  }

  private Path armedBlockReleasePath(long id) throws IOException {
    return path(id).resolveSibling("blk_" + id + ".release-armed");
  }

  /** Presence alone keeps a possibly partial native pair out of startup publication. */
  public boolean hasArmedBlockRelease(long id) throws IOException {
    return !Files.notExists(armedBlockReleasePath(id), LinkOption.NOFOLLOW_LINKS)
        || hasAbsentBlockRelease(id);
  }

  private Path absentBlockReleasePath(long id) throws IOException {
    return path(id).resolveSibling("blk_" + id + ".release-absent");
  }

  public boolean hasAbsentBlockRelease(long id) throws IOException {
    return !Files.notExists(absentBlockReleasePath(id), LinkOption.NOFOLLOW_LINKS);
  }

  /** Fence a late delivery to a target that never published the requested block. */
  public void recordAbsentBlockRelease(VerifiedAsyncProof grant, ReclamationGuard guard)
      throws IOException {
    long id = grant.getClaims().getBlock().getBlockId();
    Path absent = absentBlockReleasePath(id);
    synchronized (stripe(path(id))) {
      guard.check();
      if (hasPendingPublication(id) || hasRetirement(id) || hasWriterTransition(id)
          || !Files.notExists(path(id), LinkOption.NOFOLLOW_LINKS)
          || !Files.notExists(blockReleasePath(id), LinkOption.NOFOLLOW_LINKS)
          || !Files.notExists(armedBlockReleasePath(id), LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Block release cannot confirm absence with retained native state");
      }
      byte[] identity = grant.getClaims().getContractDigest();
      if (hasAbsentBlockRelease(id) && !Arrays.equals(identity, readBounded(absent, 32))) {
        throw new IOException("Block release absence scope changed");
      }
      writeAtomic(absent, identity);
      guard.check();
    }
  }

  private void requireNotReleased(long id) throws IOException {
    if (hasArmedBlockRelease(id)) {
      throw new IOException("Protected block is being physically released");
    }
  }

  /** Caller holds the native pool write lock and pins the original activated volume. */
  public void purgeBlockRelease(VerifiedAsyncProof grant, Path data, Path meta,
      Runnable withdraw, ReclamationGuard guard) throws IOException {
    long id = grant.getClaims().getBlock().getBlockId();
    Path armed = armedBlockReleasePath(id);
    synchronized (stripe(path(id))) {
      guard.check();
      boolean retry = hasArmedBlockRelease(id);
      var state = retry && isWriterPlacementComplete(id) ? readWriterProgress(id) : read(id);
      requireOwner(state, id);
      state.requireBlockRelease(grant);
      if (hasPendingPublication(id) || !Arrays.equals(state.toBytes(), readBlockRelease(id))) {
        throw new IOException("Protected state changed after block release preparation");
      }
      if (!requireParent(data).equals(requireParent(meta))
          || !requireParent(data).toRealPath().equals(requireParent(data).toAbsolutePath())) {
        throw new IOException("Block release requires its canonical native directory");
      }
      final int fingerprintSize = Long.BYTES + 32;
      byte[] fingerprint;
      if (retry) {
        fingerprint = readBounded(armed, fingerprintSize);
        if (fingerprint.length != fingerprintSize) {
          throw new IOException("Incomplete armed block release record");
        }
      } else {
        long length = Files.readAttributes(meta, java.nio.file.attribute.BasicFileAttributes.class,
            LinkOption.NOFOLLOW_LINKS).size();
        fingerprint = ByteBuffer.allocate(fingerprintSize).putLong(length)
            .put(reclamationMetaHash(meta, guard)).array();
      }
      var metadata = ByteBuffer.wrap(fingerprint);
      long metaLength = metadata.getLong();
      byte[] metaHash = new byte[32];
      metadata.get(metaHash);
      verifyReclamationPiece(data, state.getBlock().getNumBytes(), state.getVisibleHash(),
          retry, guard);
      verifyReclamationPiece(meta, metaLength, metaHash, retry, guard);
      guard.check();
      writeAtomic(armed, fingerprint);
      guard.check();
      withdraw.run();
      guard.check();
      Files.deleteIfExists(data);
      hook.at(armed, "afterReleaseDataDelete");
      guard.check();
      Files.deleteIfExists(meta);
      forceDirectory(requireParent(data));
      guard.check();
    }
  }

  private Path pendingPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".publication");
  }

  private Path writerTransitionPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".writer-transition");
  }

  /** Existence alone is a permanent denial signal, even if decoding is impossible. */
  public boolean hasWriterTransition(long blockId) throws IOException {
    try {
      if (!Files.notExists(writerSourceDirectory(blockId), LinkOption.NOFOLLOW_LINKS)
          || hasWriterAdoptionPlan(blockId) || hasWriterAdoptedState(blockId)
          || !Files.notExists(writerPublicationDirectory(blockId), LinkOption.NOFOLLOW_LINKS)
          || hasWriterPublicationIntent(blockId)
          || Files.exists(writerCutMetadataPath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerCutDataPath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyWriterCutRecordPath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerInstallPath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyInstalledWriterStatePath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyWriterResumePath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyWriterProgressPath(blockId), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerPlacementPath(blockId), LinkOption.NOFOLLOW_LINKS)) {
        return true;
      }
      Files.readAttributes(writerTransitionPath(blockId),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  public DatacenterAsyncWriterTransition readWriterTransition(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      byte[] bytes = readBounded(writerTransitionPath(blockId),
          DatacenterAsyncWriterTransition.MAX_BYTES);
      var value = DatacenterAsyncWriterTransition.fromBytes(bytes);
      requireOwner(value.getSource(), blockId);
      Path root = writerSourceDirectory(blockId);
      if (!Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
        requirePrivateDirectory(root);
        Path source = generationInstallPath(root, value.getSource().getBlock()
            .getGenerationStamp());
        if (!Files.notExists(source, LinkOption.NOFOLLOW_LINKS)) {
          requirePrivateDirectory(source);
          Path history = source.resolve(writerTransitionPath(blockId).getFileName());
          if (!Files.notExists(history, LinkOption.NOFOLLOW_LINKS)
              && !Arrays.equals(bytes,
                  readBounded(history, DatacenterAsyncWriterTransition.MAX_BYTES))) {
            throw new IOException("Writer PREPARE differs from its source-generation record");
          }
        }
      }
      return value;
    }
  }

  /** Resolve PREPARE by source generation while the installed selector stays in place. */
  public DatacenterAsyncWriterTransition readWriterTransition(ExtendedBlock source)
      throws IOException {
    long id = source.getBlockId();
    synchronized (stripe(path(id))) {
      var marker = readWriterTransition(id);
      if (marker.getSource().getBlock().getGenerationStamp() != source.getGenerationStamp()) {
        Path history = writerPrepareHistory(id, source.getGenerationStamp());
        requirePrivateDirectory(requireParent(requireParent(history)));
        requirePrivateDirectory(requireParent(history));
        marker = DatacenterAsyncWriterTransition.fromBytes(
            readBounded(history, DatacenterAsyncWriterTransition.MAX_BYTES));
      }
      requireOwner(marker.getSource(), id);
      var retained = marker.getSource().getBlock();
      if (!retained.getBlockPoolId().equals(source.getBlockPoolId())
          || retained.getGenerationStamp() != source.getGenerationStamp()) {
        throw new IOException("Writer PREPARE belongs to another source generation");
      }
      return marker;
    }
  }

  /** Aware control read: retained history must still match the original on-disk STATE. */
  public DatacenterAsyncReplicaState readWriterTransitionSource(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      if (hasWriterAdoptedState(blockId)) {
        throw new IOException("Adopted physical STATE cannot re-attest original PREPARED scope");
      }
      var marker = readWriterTransition(blockId);
      var current = DatacenterAsyncReplicaState.fromBytes(readBounded(path(blockId),
          DatacenterAsyncReplicaState.MAX_BYTES));
      requireOwner(current, blockId);
      if (!Arrays.equals(current.toBytes(), marker.getSource().toBytes())) {
        throw new IOException("Writer transition original STATE changed");
      }
      return current;
    }
  }

  /** Private metadata staging path. Caller must hold the native pool write lock. */
  public Path writerCutMetadataPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-cut-meta");
  }

  /** Private DATA staging path. Caller must hold the native pool write lock. */
  public Path writerCutDataPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-cut-data");
  }

  private Path writerInstallPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-install");
  }

  private static Path generationInstallPath(Path root, long stamp) {
    return root.resolve("gs_" + stamp);
  }

  private long firstWriterTargetStamp(long id) throws IOException {
    return readWriterTransition(id).getDecision().getTarget().getAllocatedBlock()
        .getGenerationStamp();
  }

  public Path writerCutStagingPath(long id, long stamp, boolean metadata) throws IOException {
    Path legacy = metadata ? writerCutMetadataPath(id) : writerCutDataPath(id);
    return stamp == firstWriterTargetStamp(id) ? legacy
        : generationInstallPath(writerPublicationDirectory(id), stamp)
            .resolve(legacy.getFileName());
  }

  /** Existing installations may have their pieces directly in the legacy root. */
  private Path writerInstallDirectory(long block, long stamp) throws IOException {
    Path root = writerInstallPath(block);
    Path qualified = generationInstallPath(root, stamp);
    requirePrivateDirectory(root);
    if (Files.notExists(qualified, LinkOption.NOFOLLOW_LINKS)) {
      return stamp == firstWriterTargetStamp(block) ? root : qualified;
    }
    requirePrivateDirectory(qualified);
    if (stamp == firstWriterTargetStamp(block)
        && (!Files.notExists(root.resolve(writerCutPieceName(block, stamp, false)),
        LinkOption.NOFOLLOW_LINKS)
        || !Files.notExists(root.resolve(writerCutPieceName(block, stamp, true)),
            LinkOption.NOFOLLOW_LINKS))) {
      throw new IOException("Writer installation mixes legacy and generation directories");
    }
    return qualified;
  }

  /** Caller holds the native pool write lock and has committed the cut record. */
  public Path createWriterInstallDirectory(long block, long stamp) throws IOException {
    synchronized (stripe(path(block))) {
      requirePublicationGeneration(block, stamp);
      Path root = writerInstallPath(block);
      Path install;
      if (Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
        privateDirectory(root);
        install = generationInstallPath(root, stamp);
      } else {
        install = writerInstallDirectory(block, stamp);
      }
      // A retry may find the directory after creation but before the parent was forced.
      privateDirectory(install);
      return install;
    }
  }

  /** Locate an individual piece while a recorded installation may be partially complete. */
  public Path writerCutPiece(long block, long stamp, boolean metadata) throws IOException {
    synchronized (stripe(path(block))) {
      requirePublicationGeneration(block, stamp);
      return locateWriterCutPiece(block, stamp, metadata);
    }
  }

  private void requirePublicationGeneration(long block, long stamp) throws IOException {
    if (writerStamp(readWriterPublicationIntent(block, stamp)) != stamp) {
      throw new IOException("Writer cut piece belongs to another generation");
    }
  }

  /** Caller has already resolved this generation through its exact publication lineage. */
  private Path locateWriterCutPiece(long block, long stamp, boolean metadata) throws IOException {
    Path staged = writerCutStagingPath(block, stamp, metadata);
    Path install = writerInstallPath(block);
    if (Files.notExists(install, LinkOption.NOFOLLOW_LINKS)) {
      return staged;
    }
    install = writerInstallDirectory(block, stamp);
    Path record = generationWriterRecord(block, stamp, legacyWriterCutRecordPath(block));
    if (Files.notExists(record, LinkOption.NOFOLLOW_LINKS)) {
      // A directory can survive an interrupted cut commit, before either native piece moved.
      for (Path later : new Path[]{
          generationWriterRecord(block, stamp, legacyInstalledWriterStatePath(block)),
          generationWriterRecord(block, stamp, legacyWriterResumePath(block)),
          generationWriterRecord(block, stamp, legacyWriterProgressPath(block)),
          writerPlacementPath(block),
          install.resolve(writerCutPieceName(block, stamp, false)),
          install.resolve(writerCutPieceName(block, stamp, true))}) {
        if (!Files.notExists(later, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Writer installation lacks its committed cut record");
        }
      }
      return staged;
    }
    return writerCutPiece(staged, install.resolve(writerCutPieceName(block, stamp, metadata)));
  }

  public static String writerCutPieceName(long block, long stamp, boolean metadata) {
    String name = "blk_" + block;
    return metadata ? DatanodeUtil.getMetaName(name, stamp) : name;
  }

  private static Path writerCutPiece(Path staged, Path installed) throws IOException {
    boolean hasStaged = !Files.notExists(staged, LinkOption.NOFOLLOW_LINKS);
    boolean hasInstalled = !Files.notExists(installed, LinkOption.NOFOLLOW_LINKS);
    if (hasStaged == hasInstalled) {
      throw new IOException("Writer installation requires exactly one file per cut piece");
    }
    return hasInstalled ? installed : staged;
  }

  private Path legacyWriterCutRecordPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-cut-state");
  }

  private static byte[] writerCutRecord(DatacenterAsyncWriterPublicationIntent intent,
      byte[] metadataHash) throws IOException {
    var decision = intent.getMigration().getTarget().getDecision();
    var bytes = ByteBuffer.allocate(WRITER_CUT_RECORD_LENGTH);
    bytes.putInt(0x44435752); // DCWR
    bytes.putLong(decision.getCut());
    bytes.put(DatacenterAsyncWriterInspection.hash(decision.toBytes()));
    bytes.put(decision.getContentDigest());
    bytes.put(metadataHash);
    bytes.put(DatacenterAsyncWriterInspection.hash(Arrays.copyOf(bytes.array(), bytes.position())));
    return bytes.array();
  }

  /** Commit the verified private pair under the same native and authority locks as staging. */
  public void commitStagedWriterCut(long block, byte[] metadataHash,
      DatacenterAsyncWriterPublicationCommand command, VerifiedAsyncProof grant)
      throws IOException {
    if (metadataHash == null || metadataHash.length != 32
        || command.getScope().getIntent().getCapacity().getBlockId() != block) {
      throw new IOException("Invalid staged writer metadata fingerprint or block");
    }
    synchronized (stripe(path(block))) {
      grant.requireWriterPublication(command);
      var intent = readWriterPublicationIntent(block);
      if (!Arrays.equals(intent.getMigration().toBytes(), command.getMigration())) {
        throw new IOException("Staged writer cut requires the current publication intent");
      }
      var record = writerCutRecord(intent, metadataHash);
      long stamp = writerStamp(intent);
      createWriterInstallDirectory(block, stamp);
      Path destination = generationWriterRecord(block, stamp, legacyWriterCutRecordPath(block));
      if (!Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
        if (!Arrays.equals(record, readBounded(destination, WRITER_CUT_RECORD_LENGTH))) {
          throw new IOException("Existing staged writer cut record differs");
        }
        // A prior attempt can have renamed the record before forcing the directory.
        forceDirectory(requireParent(destination));
        return;
      }
      writeAtomic(destination, record);
    }
  }

  private Path legacyInstalledWriterStatePath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-installed-state");
  }

  private byte[] installedWriterBytes(DatacenterAsyncWriterPublicationIntent intent,
      byte[] cutRecord) throws IOException {
    byte[] binding = intent.toBytes();
    var bytes = ByteBuffer.allocate(INSTALLED_WRITER_OVERHEAD + binding.length);
    bytes.putInt(INSTALLED_WRITER_MAGIC).put(binding);
    bytes.put(DatacenterAsyncWriterInspection.hash(cutRecord));
    bytes.put(DatacenterAsyncWriterInspection.hash(Arrays.copyOf(bytes.array(), bytes.position())));
    return bytes.array();
  }

  private DatacenterAsyncWriterPublicationIntent decodeInstalledWriter(long block, byte[] bytes,
      byte[] cutRecord) throws IOException {
    if (bytes.length <= INSTALLED_WRITER_OVERHEAD
        || ByteBuffer.wrap(bytes).getInt() != INSTALLED_WRITER_MAGIC) {
      throw new IOException("Invalid installed writer STATE");
    }
    var recorded = DatacenterAsyncWriterPublicationIntent.fromBytes(Arrays.copyOfRange(bytes,
        Integer.BYTES, bytes.length - 64));
    recorded.requireStateOrForward(readWriterAdoptedState(publicationSource(recorded)));
    if (!Arrays.equals(bytes, installedWriterBytes(recorded, cutRecord))) {
      throw new IOException("Installed writer STATE differs from its cut record");
    }
    return recorded;
  }

  private void requireInstalledWriterPair(long block, DatacenterAsyncWriterPublicationIntent intent)
      throws IOException {
    var choice = intent.getMigration().getTarget().getDecision();
    long stamp = choice.getTarget().getAllocatedBlock().getGenerationStamp();
    var install = writerInstallDirectory(block, stamp);
    int chunk = choice.getTarget().getPipelineIntent().getChecksum().getBytesPerChecksum();
    long metadataLength = writerMetadataLength(choice.getCut(), chunk);
    var data = locateWriterCutPiece(block, stamp, false);
    var metadata = locateWriterCutPiece(block, stamp, true);
    if (!install.equals(requireParent(data)) || !install.equals(metadata.getParent())
        || !Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS)
        || stagedFileLength(data, choice.getCut(), true) != choice.getCut()
        || stagedFileLength(metadata, metadataLength, true) != metadataLength) {
      throw new IOException("Writer STATE requires a complete installed pair");
    }
  }

  /** Caller owns the pool and epoch locks and has verified and forced both installed files. */
  public void commitInstalledWriter(long block, DatacenterAsyncWriterPublicationCommand command,
      VerifiedAsyncProof grant) throws IOException {
    if (command.getScope().getIntent().getCapacity().getBlockId() != block) {
      throw new IOException("Installed writer command changes the block");
    }
    synchronized (stripe(path(block))) {
      var intent = readWriterPublicationIntent(block);
      if (!Arrays.equals(intent.getMigration().toBytes(), command.getMigration())) {
        throw new IOException("Installed writer STATE requires the current publication intent");
      }
      intent.requireState(readWriterAdoptedState(publicationSource(intent)));
      requireInstalledWriterPair(block, intent);
      long stamp = writerStamp(intent);
      Path cutPath = generationWriterRecord(block, stamp, legacyWriterCutRecordPath(block));
      byte[] cutRecord = readBounded(cutPath, WRITER_CUT_RECORD_LENGTH);
      byte[] expected = installedWriterBytes(intent, cutRecord);
      Path destination = generationWriterRecord(block, stamp,
          legacyInstalledWriterStatePath(block));
      if (!Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
        byte[] bytes = readBounded(destination,
            DatacenterAsyncWriterPublicationIntent.MAX_BYTES + INSTALLED_WRITER_OVERHEAD);
        var previous = decodeInstalledWriter(block, bytes, cutRecord);
        grant.requireWriterPublication(command);
        if (Arrays.equals(bytes, expected)) {
          forceDirectory(requireParent(destination));
          return;
        }
        previous.getMigration().requireForwardPhysicalLineage(intent.getMigration());
      }
      grant.requireWriterPublication(command);
      writeAtomic(destination, expected);
    }
  }

  /** Read a current installed binding under the caller's pool and epoch locks. */
  public DatacenterAsyncWriterPublicationIntent readCurrentInstalledWriter(long block)
      throws IOException {
    synchronized (stripe(path(block))) {
      var intent = readWriterPublicationIntent(block);
      var recorded = readInstalledWriterRecord(block, writerStamp(intent));
      if (!Arrays.equals(recorded.toBytes(), intent.toBytes())) {
        throw new IOException("Installed writer STATE has not reached the current revision");
      }
      requireInstalledWriterPair(block, recorded);
      return recorded;
    }
  }

  private DatacenterAsyncWriterPublicationIntent readInstalledWriterRecord(long block, long stamp)
      throws IOException {
    Path state = generationWriterRecord(block, stamp, legacyInstalledWriterStatePath(block));
    Path cut = generationWriterRecord(block, stamp, legacyWriterCutRecordPath(block));
    return decodeInstalledWriter(block, readBounded(state,
        DatacenterAsyncWriterPublicationIntent.MAX_BYTES + INSTALLED_WRITER_OVERHEAD),
        readBounded(cut, WRITER_CUT_RECORD_LENGTH));
  }

  private Path legacyWriterResumePath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-resume-state");
  }

  private static long writerStamp(DatacenterAsyncWriterPublicationIntent origin) {
    return origin.getMigration().getTarget().getTarget().getAllocatedBlock().getGenerationStamp();
  }

  private Path generationWriterRecord(long block, long stamp, Path legacy) throws IOException {
    Path root = writerInstallPath(block);
    if (Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
      return legacy;
    }
    Path installed = writerInstallDirectory(block, stamp);
    if (installed.equals(root)) {
      return legacy;
    }
    return stamp == firstWriterTargetStamp(block) ? writerRecordInDirectory(installed, legacy)
        : installed.resolve(legacy.getFileName());
  }

  private static Path writerRecordInDirectory(Path directory, Path legacy) throws IOException {
    Path qualified = directory.resolve(legacy.getFileName());
    if (Files.notExists(legacy, LinkOption.NOFOLLOW_LINKS)) {
      return qualified;
    }
    if (!Files.notExists(qualified, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Writer record exists in both legacy and generation directories");
    }
    return legacy;
  }

  /** Initial successor state. A retained record is history, never a live admission grant. */
  public void commitWriterResume(long block, String boot, VerifiedAsyncProof grant)
      throws IOException {
    synchronized (stripe(path(block))) {
      requireWriterResumeAvailable(block);
      var installed = readCurrentInstalledWriter(block);
      requireNoSuccessorPrepare(block, writerStamp(installed));
      var target = installed.getMigration().getTarget();
      var intent = target.getTarget().getPipelineIntent();
      byte[] expected = installed.toBytes();
      byte[] binding = DatacenterAsyncWriterInspection.hash(expected);
      long cut = target.getDecision().getCut();
      grant.requireWriterResume(intent, cut, owner.getDatanodeUuid(), owner.getStorageId(),
          boot, binding);

      Path destination = generationWriterRecord(block, writerStamp(installed),
          legacyWriterResumePath(block));
      if (!Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
        var previous = readWriterResumeRecord(block, destination);
        if (Arrays.equals(previous.toBytes(), expected)) {
          // Complete an earlier rename whose directory sync did not return.
          forceDirectory(requireParent(destination));
          grant.requireWriterResume(intent, cut, owner.getDatanodeUuid(), owner.getStorageId(),
              boot, binding);
          return;
        }
        previous.getMigration().requireForwardPhysicalLineage(installed.getMigration());
      }
      grant.requireWriterResume(intent, cut, owner.getDatanodeUuid(), owner.getStorageId(),
          boot, binding);
      byte[] record = ByteBuffer.allocate(Integer.BYTES + expected.length)
          .putInt(WRITER_RESUME_MAGIC).put(expected).array();
      writeAtomic(destination, record);
      grant.requireWriterResume(intent, cut, owner.getDatanodeUuid(), owner.getStorageId(),
          boot, binding);
    }
  }

  /** Verify the record and exact starting pair before any successor packets have been accepted. */
  public DatacenterAsyncWriterPublicationIntent readCurrentWriterResume(long block)
      throws IOException {
    synchronized (stripe(path(block))) {
      requireWriterResumeAvailable(block);
      var resumed = readCurrentWriterResumeLineage(block);
      requireNoSuccessorPrepare(block, writerStamp(resumed));
      requireInstalledWriterPair(block, resumed);
      return resumed;
    }
  }

  /** The immutable recovery origin remains available while the successor pair grows. */
  private DatacenterAsyncWriterPublicationIntent readCurrentWriterResumeLineage(long block)
      throws IOException {
    return readWriterResumeLineage(block, readWriterPublicationIntent(block));
  }

  private DatacenterAsyncWriterPublicationIntent readWriterResumeLineage(long block,
      DatacenterAsyncWriterPublicationIntent published) throws IOException {
    var resumePath = generationWriterRecord(block, writerStamp(published),
          legacyWriterResumePath(block));
    var resumed = readWriterResumeRecord(block, resumePath);
    var installed = readInstalledWriterRecord(block, writerStamp(published));
    if (!Arrays.equals(resumed.toBytes(), installed.toBytes())
        || !Arrays.equals(resumed.toBytes(), published.toBytes())) {
      throw new IOException("Writer resume state belongs to an older local revision");
    }
    return resumed;
  }

  private static final int WRITER_PLACEMENT_SIZE = 1 + 32;

  private Path writerPlacementPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-final-placement");
  }

  private Path writerFinalDirectory(long block) throws IOException {
    return DatanodeUtil.idToBlockDir(requireParent(requireParent(directory)).resolve("finalized")
        .toFile(), block).toPath();
  }

  @FunctionalInterface
  public interface WriterPlacementVerifier {
    void verify(DatacenterAsyncReplicaState sealed, Path destination) throws IOException;
  }

  /** Caller owns the volume and pool lock. Only replay of an existing intent may skip creation. */
  public void placeSealedWriter(long block, boolean replay,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard,
      WriterPlacementVerifier verifier) throws IOException {
    synchronized (stripe(path(block))) {
      guard.check();
      requireNotReleased(block);
      var sealed = readWriterProgress(block);
      if (!sealed.isFinalized()) {
        throw new IOException("Final placement requires a sealed successor");
      }
      Path journal = writerPlacementPath(block);
      Path destination = writerFinalDirectory(block);
      boolean existing = !Files.notExists(journal, LinkOption.NOFOLLOW_LINKS);
      if (existing) {
        readWriterPlacement(block, sealed);
      } else {
        if (replay) {
          throw new IOException("Startup placement requires an existing intent");
        }
        requireInstalledSealedPair(block, sealed);
        for (boolean metadata : new boolean[]{true, false}) {
          if (!Files.notExists(placementTarget(sealed, metadata), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Final placement refuses to claim existing native files");
          }
        }
        guard.check();
        writeAtomic(journal, writerPlacementBytes(sealed, false));
      }
      moveSealedWriterPair(sealed, destination, guard);
      verifier.verify(sealed, destination);
      guard.check();
      if (!readWriterPlacement(block, sealed)) {
        writeAtomic(journal, writerPlacementBytes(sealed, true));
      } else {
        forceDirectory(directory);
      }
      guard.check();
    }
  }

  private void requireInstalledSealedPair(long block, DatacenterAsyncReplicaState state)
      throws IOException {
    long stamp = state.getBlock().getGenerationStamp();
    Path install = writerInstallDirectory(block, stamp);
    Path data = locateWriterCutPiece(block, stamp, false);
    Path meta = locateWriterCutPiece(block, stamp, true);
    long length = state.getVisiblePrefix();
    long metaLength = writerMetadataLength(length, state.getChecksum().getBytesPerChecksum());
    if (!install.equals(requireParent(data)) || !install.equals(requireParent(meta))
        || stagedFileLength(data, length, true) != length
        || stagedFileLength(meta, metaLength, true) != metaLength) {
      throw new IOException("Final placement requires the exact installed sealed pair");
    }
  }

  private Path placementTarget(DatacenterAsyncReplicaState sealed, boolean metadata)
      throws IOException {
    var block = sealed.getBlock();
    return writerFinalDirectory(block.getBlockId()).resolve(
        writerCutPieceName(block.getBlockId(), block.getGenerationStamp(), metadata));
  }

  private Path placementPiece(DatacenterAsyncReplicaState sealed, boolean metadata)
      throws IOException {
    var block = sealed.getBlock();
    Path install = writerInstallDirectory(block.getBlockId(), block.getGenerationStamp());
    Path source = install.resolve(writerCutPieceName(block.getBlockId(),
        block.getGenerationStamp(), metadata));
    return writerCutPiece(source, placementTarget(sealed, metadata));
  }

  private void moveSealedWriterPair(DatacenterAsyncReplicaState sealed, Path destination,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    long block = sealed.getBlock().getBlockId();
    Path meta = placementPiece(sealed, true);
    Path data = placementPiece(sealed, false);
    long length = sealed.getVisiblePrefix();
    long metaLength = writerMetadataLength(length, sealed.getChecksum().getBytesPerChecksum());
    if (stagedFileLength(data, length, true) != length
        || stagedFileLength(meta, metaLength, true) != metaLength) {
      throw new IOException("Final placement lost part of the sealed pair");
    }
    // Check each component before creating subdirectories on the guarded volume.
    for (Path path = destination; !path.equals(requireParent(requireParent(directory)));
         path = requireParent(path)) {
      if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS)
          && !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Invalid finalized directory in successor placement");
      }
    }
    Files.createDirectories(destination);
    moveWriterPiece(sealed, meta, true, guard);
    moveWriterPiece(sealed, data, false, guard);
    forceDirectory(writerInstallDirectory(block, sealed.getBlock().getGenerationStamp()));
    forceDirectory(destination);
  }

  private void moveWriterPiece(DatacenterAsyncReplicaState sealed, Path source, boolean metadata,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    Path target = placementTarget(sealed, metadata);
    if (!source.equals(target)) {
      guard.check();
      Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
      hook.at(writerPlacementPath(sealed.getBlock().getBlockId()),
          metadata ? "afterMetadataMove" : "afterDataMove");
    }
  }

  private static byte[] writerPlacementBytes(DatacenterAsyncReplicaState sealed, boolean done)
      throws IOException {
    return ByteBuffer.allocate(WRITER_PLACEMENT_SIZE).put((byte) (done ? 1 : 0))
        .put(DatacenterAsyncWriterInspection.hash(sealed.toBytes())).array();
  }

  private boolean readWriterPlacement(long block, DatacenterAsyncReplicaState sealed)
      throws IOException {
    byte[] value = readBounded(writerPlacementPath(block), WRITER_PLACEMENT_SIZE);
    if (Arrays.equals(value, writerPlacementBytes(sealed, true))) {
      return true;
    }
    if (!Arrays.equals(value, writerPlacementBytes(sealed, false))) {
      throw new IOException("Final placement differs from the sealed successor");
    }
    return false;
  }

  public boolean isWriterPlacementComplete(long block) throws IOException {
    synchronized (stripe(path(block))) {
      if (Files.notExists(writerPlacementPath(block), LinkOption.NOFOLLOW_LINKS)) {
        return false;
      }
      var sealed = readWriterProgress(block);
      return sealed.isFinalized() && readWriterPlacement(block, sealed);
    }
  }

  /** The protected state of the exact committed successor in the native directory. */
  public DatacenterAsyncReplicaState readPlacedWriter(long block) throws IOException {
    synchronized (stripe(path(block))) {
      var sealed = readWriterProgress(block);
      if (!sealed.isFinalized() || !readWriterPlacement(block, sealed)) {
        throw new IOException("Successor placement has not committed");
      }
      checkPlacedWriterPair(sealed);
      return sealed;
    }
  }

  void requirePlacedWriterGrant(ExtendedBlock exact, VerifiedAsyncProof grant, String boot)
      throws IOException {
    long id = exact.getBlockId();
    synchronized (stripe(path(id))) {
      var sealed = readPlacedWriter(id);
      var version = sealed.getBlock();
      if (!version.equals(exact) || version.getGenerationStamp() != exact.getGenerationStamp()
          || version.getNumBytes() != exact.getNumBytes()) {
        throw new IOException("Successor receipt requires the exact placed version");
      }
      var origin = readCurrentWriterResumeLineage(id);
      var target = origin.getMigration().getTarget();
      var intent = target.getTarget().getPipelineIntent();
      if (grant.getClaims().getPurpose() == DatacenterAsyncProof.Purpose
          .BOUND_SOURCE_INSPECTION_GRANT) {
        grant.requirePipelineIntent(intent);
        if (grant.getClaims().getEpoch() != intent.getAuthorityEpoch()
            || intent.getMembers().stream().noneMatch(member ->
                member.getDatanodeUuid().equals(owner.getDatanodeUuid())
                    && member.getStorageId().equals(owner.getStorageId())
                    && member.getBootId().equals(boot))) {
          throw new IOException("Successor inspection requires its exact placed epoch and boot");
        }
      } else {
        grant.requireWriterResume(intent, target.getDecision().getCut(), owner.getDatanodeUuid(),
            owner.getStorageId(), boot, DatacenterAsyncWriterInspection.hash(origin.toBytes()));
        sealed.requireGrant(grant);
      }
    }
  }

  private void checkPlacedWriterPair(DatacenterAsyncReplicaState sealed) throws IOException {
    Path data = placementPiece(sealed, false);
    Path meta = placementPiece(sealed, true);
    long length = sealed.getVisiblePrefix();
    long metaLength = writerMetadataLength(length, sealed.getChecksum().getBytesPerChecksum());
    if (!data.equals(placementTarget(sealed, false)) || !meta.equals(placementTarget(sealed, true))
        || stagedFileLength(data, length, true) != length
        || stagedFileLength(meta, metaLength, true) != metaLength) {
      throw new IOException("Committed successor placement lost its exact native pair");
    }
  }

  public java.util.List<Long> writerPlacementBlocks() throws IOException {
    var blocks = new java.util.ArrayList<Long>();
    try (var records = Files.newDirectoryStream(directory, "blk_*.writer-final-placement")) {
      for (Path record : records) {
        String name = requireFileName(record);
        try {
          blocks.add(Long.parseLong(name.substring(4, name.indexOf('.'))));
        } catch (NumberFormatException invalid) {
          throw new IOException("Invalid writer placement filename", invalid);
        }
      }
    }
    return blocks;
  }

  private Path legacyWriterProgressPath(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-progress");
  }

  /** Install the initial checkpoint before permitting successor I/O on a verified exact pair. */
  void initializeWriterProgress(long block, String boot, VerifiedAsyncProof grant)
      throws IOException {
    synchronized (stripe(path(block))) {
      var origin = readCurrentWriterResume(block);
      var initial = DatacenterAsyncReplicaState.resumed(grant, owner, boot, origin);
      Path destination = generationWriterRecord(block, writerStamp(origin),
          legacyWriterProgressPath(block));
      if (!Files.notExists(destination, LinkOption.NOFOLLOW_LINKS)) {
        var old = readWriterProgressRecord(block, destination);
        if (old.state.getRevision() != 1) {
          throw new IOException("Successor progress already advanced beyond initial admission");
        }
        if (Arrays.equals(old.origin.toBytes(), origin.toBytes())) {
          forceDirectory(requireParent(destination));
          return;
        }
        old.origin.getMigration().requireForwardPhysicalLineage(origin.getMigration());
      }
      writeAtomic(destination, writerProgressBytes(origin, initial));
    }
  }

  /** Caller owns native IO and the current replica; observed bytes are verified before update. */
  void checkpointWriterProgress(long block, long length, byte[] digest, boolean synced,
      String operation) throws IOException {
    updateWriterProgress(block, length, digest, synced, operation, false);
  }

  void sealWriterProgress(long block, long length, byte[] digest, String operation)
      throws IOException {
    updateWriterProgress(block, length, digest, true, operation, true);
  }

  private void updateWriterProgress(long block, long length, byte[] digest, boolean synced,
      String operation, boolean seal) throws IOException {
    synchronized (stripe(path(block))) {
      requireWriterResumeAvailable(block);
      var origin = readCurrentWriterResumeLineage(block);
      Path destination = generationWriterRecord(block, writerStamp(origin),
          legacyWriterProgressPath(block));
      var before = requireWriterProgressOrigin(readWriterProgressRecord(block, destination),
          origin);
      var next = seal ? before.sealResumed(length, digest, operation)
          : before.checkpointResumed(length, digest, synced, operation);
      long capacity = next.getMaximumLength();
      long stamp = next.getBlock().getGenerationStamp();
      int chunk = next.getChecksum().getBytesPerChecksum();
      Path data = locateWriterCutPiece(block, stamp, false);
      Path meta = locateWriterCutPiece(block, stamp, true);
      Path install = writerInstallDirectory(block, stamp);
      long expectedMeta = writerMetadataLength(length, chunk);
      long dataLength = stagedFileLength(data, capacity, false);
      long metaLength = stagedFileLength(meta, writerMetadataLength(capacity, chunk), false);
      if (!install.equals(requireParent(data)) || !install.equals(requireParent(meta))
          || dataLength < length || metaLength < expectedMeta
          || (seal && (dataLength != length || metaLength != expectedMeta))) {
        throw new IOException("Successor checkpoint exceeds its installed DATA or checksum extent");
      }
      if (next == before) {
        forceDirectory(requireParent(destination));
      } else {
        before.requireSuccessor(next);
        next.requireResumeOrigin(origin);
        writeAtomic(destination, writerProgressBytes(origin, next));
      }
    }
  }

  public void requireCurrentResumedWriterForFreeze(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    var block = intent.getCapacity();
    synchronized (stripe(path(block.getBlockId()))) {
      if (currentWriterTargetStamp(block.getBlockId()) != block.getGenerationStamp()) {
        throw new IOException("Writer freeze requires the selected generation");
      }
      readResumedWriterForFreeze(intent);
    }
  }

  public DatacenterAsyncReplicaState readResumedWriterForFreeze(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    long block = intent.getCapacity().getBlockId();
    synchronized (stripe(path(block))) {
      requireWriterResumeAvailable(block);
      var origin = readWriterResumeLineage(block,
          readWriterPublicationIntent(block, intent.getCapacity().getGenerationStamp()));
      var stored = origin.getMigration().getTarget().getTarget().getPipelineIntent();
      Path record = generationWriterRecord(block, writerStamp(origin),
          legacyWriterProgressPath(block));
      var progress = requireWriterProgressOrigin(readWriterProgressRecord(block, record), origin);
      if (progress.isFinalized() || !Arrays.equals(stored.toBytes(), intent.toBytes())) {
        throw new IOException("Freeze requires the exact unsealed resumed writer");
      }
      return progress;
    }
  }

  public DatacenterAsyncReplicaState readWriterProgress(long block) throws IOException {
    synchronized (stripe(path(block))) {
      requireWriterResumeAvailable(block);
      var origin = readCurrentWriterResumeLineage(block);
      Path record = generationWriterRecord(block, writerStamp(origin),
          legacyWriterProgressPath(block));
      return requireWriterProgressOrigin(readWriterProgressRecord(block, record), origin);
    }
  }

  private static DatacenterAsyncReplicaState requireWriterProgressOrigin(WriterProgress record,
      DatacenterAsyncWriterPublicationIntent origin) throws IOException {
    if (!Arrays.equals(record.origin.toBytes(), origin.toBytes())) {
      throw new IOException("Writer progress belongs to a different recovery revision");
    }
    return record.state;
  }

  private static final int WRITER_PROGRESS_MAGIC = 0x44575031; // DWP1

  private static final class WriterProgress {
    private final DatacenterAsyncWriterPublicationIntent origin;
    private final DatacenterAsyncReplicaState state;
    private final int bytes;

    private WriterProgress(DatacenterAsyncWriterPublicationIntent origin,
        DatacenterAsyncReplicaState state, int bytes) {
      this.origin = origin;
      this.state = state;
      this.bytes = bytes;
    }
  }

  private static byte[] writerProgressBytes(DatacenterAsyncWriterPublicationIntent origin,
      DatacenterAsyncReplicaState state) throws IOException {
    byte[] anchor = origin.toBytes();
    byte[] progress = state.toBytes();
    return ByteBuffer.allocate(2 * Integer.BYTES + anchor.length + progress.length)
        .putInt(WRITER_PROGRESS_MAGIC).putInt(anchor.length).put(anchor).put(progress).array();
  }

  private WriterProgress readWriterProgressRecord(long block, Path record) throws IOException {
    byte[] raw = readBounded(record, 2 * Integer.BYTES
        + DatacenterAsyncWriterPublicationIntent.MAX_BYTES + DatacenterAsyncReplicaState.MAX_BYTES);
    if (raw.length <= 2 * Integer.BYTES) {
      throw new IOException("Truncated writer progress");
    }
    ByteBuffer frame = ByteBuffer.wrap(raw);
    int magic = frame.getInt();
    int length = frame.getInt();
    if (magic != WRITER_PROGRESS_MAGIC || length <= 0 || length >= frame.remaining()
        || length > DatacenterAsyncWriterPublicationIntent.MAX_BYTES) {
      throw new IOException("Invalid writer progress frame");
    }
    byte[] anchor = new byte[length];
    frame.get(anchor);
    var origin = DatacenterAsyncWriterPublicationIntent.fromBytes(anchor);
    origin.requireStateOrForward(readWriterAdoptedState(publicationSource(origin)));
    var state = DatacenterAsyncReplicaState.fromBytes(
        Arrays.copyOfRange(raw, frame.position(), raw.length));
    requireOwner(state, block);
    state.requireResumeOrigin(origin);
    return new WriterProgress(origin, state, raw.length);
  }

  private void requireWriterResumeAvailable(long block) throws IOException {
    // Unlike ordinary STATE access, this operation requires a writer transition.
    if (hasRetirement(block) || !Files.notExists(pendingPath(block), LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Writer resume conflicts with retirement or pending copy publication");
    }
  }

  private DatacenterAsyncWriterPublicationIntent readWriterResumeRecord(long block, Path path)
      throws IOException {
    byte[] record = readBounded(path,
        Integer.BYTES + DatacenterAsyncWriterPublicationIntent.MAX_BYTES);
    if (record.length <= Integer.BYTES || ByteBuffer.wrap(record).getInt() != WRITER_RESUME_MAGIC) {
      throw new IOException("Invalid writer resume state");
    }
    var resumed = DatacenterAsyncWriterPublicationIntent.fromBytes(
        Arrays.copyOfRange(record, Integer.BYTES, record.length));
    resumed.requireStateOrForward(readWriterAdoptedState(publicationSource(resumed)));
    return resumed;
  }

  private Path writerPublicationDirectory(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".writer-publications");
  }

  private Path legacyWriterPublicationPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".writer-publication");
  }

  private Path writerPublicationSelector(long id) throws IOException {
    return writerPublicationDirectory(id).resolve("current");
  }

  private long currentWriterTargetStamp(long id) throws IOException {
    Path selector = writerPublicationSelector(id);
    if (Files.notExists(selector, LinkOption.NOFOLLOW_LINKS)) {
      return firstWriterTargetStamp(id);
    }
    requirePrivateDirectory(requireParent(selector));
    byte[] bytes = readBounded(selector, Long.BYTES);
    if (bytes.length != Long.BYTES) {
      throw new IOException("Invalid writer publication selector");
    }
    long stamp = ByteBuffer.wrap(bytes).getLong();
    if (stamp <= firstWriterTargetStamp(id)) {
      throw new IOException("Writer publication selector regressed");
    }
    return stamp;
  }

  private Path writerPublicationPath(long id, long stamp) throws IOException {
    Path legacy = legacyWriterPublicationPath(id);
    Path root = writerPublicationDirectory(id);
    boolean first = stamp == firstWriterTargetStamp(id);
    if (first && Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
      return legacy;
    }
    requirePrivateDirectory(root);
    Path target = generationInstallPath(root, stamp);
    if (first && Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
      return legacy;
    }
    requirePrivateDirectory(target);
    return first ? writerRecordInDirectory(target, legacy) : target.resolve(legacy.getFileName());
  }

  public boolean hasWriterPublicationIntent(long blockId) throws IOException {
    Path record = Files.notExists(writerPublicationDirectory(blockId), LinkOption.NOFOLLOW_LINKS)
        ? legacyWriterPublicationPath(blockId)
        : writerPublicationPath(blockId, currentWriterTargetStamp(blockId));
    try {
      Files.readAttributes(record,
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  public DatacenterAsyncWriterPublicationIntent readWriterPublicationIntent(long blockId)
      throws IOException {
    synchronized (stripe(path(blockId))) {
      return readWriterPublicationIntent(blockId, currentWriterTargetStamp(blockId));
    }
  }

  private static ExtendedBlock publicationSource(DatacenterAsyncWriterPublicationIntent intent) {
    var head = intent.getMigration().getTarget().getDecision().getHead();
    return head.getSource().getAllocatedBlock();
  }

  private DatacenterAsyncWriterPublicationIntent readWriterPublicationIntent(long id, long stamp)
      throws IOException {
    var intent = DatacenterAsyncWriterPublicationIntent.fromBytes(readBounded(
        writerPublicationPath(id, stamp), DatacenterAsyncWriterPublicationIntent.MAX_BYTES));
    if (writerStamp(intent) != stamp || publicationSource(intent).getBlockId() != id) {
      throw new IOException("Writer publication record belongs to another block version");
    }
    var state = readWriterAdoptedState(publicationSource(intent));
    intent.requireStateOrForward(state);
    requireOwner(state.getPlan().getMarker().getSource(), id);
    return intent;
  }

  /** Caller has just inspected unchanged physical bytes under pool/epoch/volume ownership. */
  public byte[] beginWriterPublication(DatacenterAsyncWriterPublicationIntent intent,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant)
      throws IOException {
    grant.requireWriterPublication(command);
    long block = command.getScope().getIntent().getCapacity().getBlockId();
    synchronized (stripe(path(block))) {
      if (hasRetirement(block) || Files.exists(pendingPath(block), LinkOption.NOFOLLOW_LINKS)
          || !Arrays.equals(intent.getMigration().toBytes(), command.getMigration())) {
        throw new IOException("Publication intent conflicts with local mutation or migration");
      }
      var source = publicationSource(intent);
      var state = readWriterAdoptedState(source);
      state.getPlan().requireCommand(command.getTarget());
      intent.requireState(state);
      requireOwner(state.getPlan().getMarker().getSource(), block);
      long stamp = writerStamp(intent);
      long current = currentWriterTargetStamp(block);
      boolean advance = stamp > current;
      if (stamp < current || (advance && source.getGenerationStamp() != current)) {
        throw new IOException("Writer publication requires the current source generation");
      }
      if (!advance && hasWriterPublicationIntent(block)) {
        var previous = readWriterPublicationIntent(block);
        if (!Arrays.equals(previous.toBytes(), intent.toBytes())) {
          previous.getMigration().requireForwardPhysicalLineage(intent.getMigration());
        }
      }
      grant.requireWriterPublication(command);
      if (advance
          || Files.notExists(legacyWriterPublicationPath(block), LinkOption.NOFOLLOW_LINKS)) {
        Path root = writerPublicationDirectory(block);
        privateDirectory(root);
        privateDirectory(generationInstallPath(root, stamp));
      }
      Path record = writerPublicationPath(block, stamp);
      if (advance && !Files.notExists(record, LinkOption.NOFOLLOW_LINKS)) {
        var previous = readWriterPublicationIntent(block, stamp);
        if (!Arrays.equals(previous.toBytes(), intent.toBytes())) {
          previous.getMigration().requireForwardPhysicalLineage(intent.getMigration());
        }
      }
      writeAtomic(record, intent.toBytes());
      if (advance) {
        grant.requireWriterPublication(command);
        writeAtomic(writerPublicationSelector(block), ByteBuffer.allocate(Long.BYTES)
            .putLong(stamp).array());
      } else if (current > firstWriterTargetStamp(block)) {
        forceDirectory(writerPublicationDirectory(block));
      }
      grant.requireWriterPublication(command);
      return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .hash(intent.toBytes()); // Local persisted fact, not a signed completion or WRITE.
    }
  }

  private Path writerSourceDirectory(long block) throws IOException {
    return path(block).resolveSibling("blk_" + block + ".writer-source");
  }

  private Path sourceWriterRecord(long block, Path legacy) throws IOException {
    Path root = writerSourceDirectory(block);
    if (Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
      return legacy;
    }
    requirePrivateDirectory(root);
    long stamp = readWriterTransition(block).getSource().getBlock().getGenerationStamp();
    Path source = generationInstallPath(root, stamp);
    if (Files.notExists(source, LinkOption.NOFOLLOW_LINKS)) {
      return legacy; // The root can survive a crash before creating the source directory.
    }
    requirePrivateDirectory(source);
    return writerRecordInDirectory(source, legacy);
  }

  private Path writerAdoptedPath(long blockId) throws IOException {
    return sourceWriterRecord(blockId,
        path(blockId).resolveSibling("blk_" + blockId + ".writer-adopted"));
  }

  public boolean hasWriterAdoptedState(long blockId) throws IOException {
    try {
      Files.readAttributes(writerAdoptedPath(blockId),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  public DatacenterAsyncWriterAdoptedState readWriterAdoptedState(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      var value = DatacenterAsyncWriterAdoptedState.fromBytes(readBounded(
          writerAdoptedPath(blockId), DatacenterAsyncWriterAdoptedState.MAX_BYTES));
      // The original intent is an immutable floor, not a second mutable current-plan index.
      readWriterAdoptionFloor(blockId).requireSuccessor(value.getPlan());
      if (!Arrays.equals(value.getPlan().getMarker().getSource().toBytes(),
          readBounded(path(blockId), DatacenterAsyncReplicaState.MAX_BYTES))) {
        throw new IOException("Adopted STATE lost original lineage or latest pinned plan");
      }
      return value;
    }
  }

  private boolean isSelectedWriterSource(ExtendedBlock source) throws IOException {
    var selected = readWriterTransition(source.getBlockId()).getSource().getBlock();
    return selected.getGenerationStamp() == source.getGenerationStamp();
  }

  private Path repeatedAdoptionRecord(ExtendedBlock source, boolean completed) throws IOException {
    Path history = writerPrepareHistory(source.getBlockId(), source.getGenerationStamp());
    requirePrivateDirectory(requireParent(requireParent(history)));
    requirePrivateDirectory(requireParent(history));
    return history.resolveSibling("blk_" + source.getBlockId()
        + (completed ? ".writer-adopted" : ".writer-adoption"));
  }

  public DatacenterAsyncWriterAdoptedState readWriterAdoptedState(ExtendedBlock source)
      throws IOException {
    long id = source.getBlockId();
    synchronized (stripe(path(id))) {
      if (isSelectedWriterSource(source)) {
        return readWriterAdoptedState(id);
      }
      var state = DatacenterAsyncWriterAdoptedState.fromBytes(readBounded(
          repeatedAdoptionRecord(source, true), DatacenterAsyncWriterAdoptedState.MAX_BYTES));
      readRepeatedAdoptionFloor(source).requireSuccessor(state.getPlan());
      requireRepeatedAdoptionSource(source, state.getPlan().getMarker());
      return state;
    }
  }

  public boolean hasWriterAdoptedState(ExtendedBlock source) throws IOException {
    synchronized (stripe(path(source.getBlockId()))) {
      return isSelectedWriterSource(source) ? hasWriterAdoptedState(source.getBlockId())
          : !Files.notExists(repeatedAdoptionRecord(source, true), LinkOption.NOFOLLOW_LINKS);
    }
  }

  public DatacenterAsyncWriterAdoptionPlan readWriterAdoptionPlan(ExtendedBlock source)
      throws IOException {
    synchronized (stripe(path(source.getBlockId()))) {
      return isSelectedWriterSource(source) ? readWriterAdoptionPlan(source.getBlockId())
          : readRepeatedAdoptionFloor(source);
    }
  }

  private DatacenterAsyncWriterAdoptionPlan readRepeatedAdoptionFloor(ExtendedBlock source)
      throws IOException {
    var plan = DatacenterAsyncWriterAdoptionPlan.fromBytes(readBounded(
        repeatedAdoptionRecord(source, false), DatacenterAsyncWriterAdoptionPlan.MAX_BYTES));
    requireRepeatedAdoptionSource(source, plan.getMarker());
    return plan;
  }

  private void requireRepeatedAdoptionSource(ExtendedBlock source,
      DatacenterAsyncWriterTransition marker) throws IOException {
    var intent = marker.getDecision().getHead().getSource().getPipelineIntent();
    if (!marker.getSource().isResumedWriter()
        || !Arrays.equals(readWriterTransition(source).toBytes(), marker.toBytes())
        || !Arrays.equals(readResumedWriterForFreeze(intent).toBytes(),
            marker.getSource().toBytes())) {
      throw new IOException("Repeated adoption lost its exact PREPARE or resumed STATE");
    }
  }

  public void requireAdoptionBeyondPublication(ExtendedBlock source, long revision)
      throws IOException {
    synchronized (stripe(path(source.getBlockId()))) {
      if (isSelectedWriterSource(source)) {
        requireAdoptionBeyondPublication(source.getBlockId(), revision);
      } else {
        requireRepeatedAdoptionSource(source, readWriterTransition(source));
      }
    }
  }

  /** The durable publication barrier permits only a strictly later adopted revision. */
  public void requireAdoptionBeyondPublication(long block, long revision) throws IOException {
    synchronized (stripe(path(block))) {
      if (!hasWriterPublicationIntent(block)) {
        return;
      }
      var publication = readWriterPublicationIntent(block);
      var target = publication.getMigration().getTarget();
      if (revision <= target.getRevision()) {
        throw new IOException("Publication intent denies adoption at or below its revision");
      }
      if (target.getDecision().isReplacement() && !Files.notExists(
          generationWriterRecord(block, writerStamp(publication), legacyWriterProgressPath(block)),
          LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Replacement adoption cannot reopen an admitted writer");
      }
    }
  }

  /** Native caller has verified and forced the physical pair under pool/epoch ownership. */
  public byte[] commitWriterAdoption(DatacenterAsyncWriterAdoptedState value,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant)
      throws IOException {
    grant.requireWriterAdoption(command);
    value.getPlan().requireCommand(command);
    long block = value.getBlock().getBlockId();
    synchronized (stripe(path(block))) {
      var marker = value.getPlan().getMarker();
      var source = marker.getSource().getBlock();
      if (marker.getSource().isResumedWriter()) {
        requireRepeatedAdoptionSource(source, marker);
        if (hasWriterAdoptedState(source)) {
          readWriterAdoptedState(source).requireSuccessor(value);
        } else if (!Arrays.equals(value.getPlan().toBytes(),
            readRepeatedAdoptionFloor(source).toBytes())) {
          throw new IOException("Initial repeated adoption differs from its durable intent");
        }
        grant.requireWriterAdoption(command);
        writeAtomic(repeatedAdoptionRecord(source, true), value.toBytes());
        grant.requireWriterAdoption(command);
        return DatacenterAsyncWriterInspection.hash(value.toBytes());
      }
      requireOwner(value.getPlan().getMarker().getSource(), block);
      requireAdoptionBeyondPublication(block, command.getRevision());
      if (hasRetirement(block)
          || Files.exists(pendingPath(block), LinkOption.NOFOLLOW_LINKS)
          || !Arrays.equals(value.getPlan().getMarker().getSource().toBytes(),
              readBounded(path(block), DatacenterAsyncReplicaState.MAX_BYTES))) {
        throw new IOException("Adoption completion lost pinned target or original STATE");
      }
      if (hasWriterAdoptedState(block)) {
        readWriterAdoptedState(block).requireSuccessor(value);
      } else if (!Arrays.equals(value.getPlan().toBytes(),
          readWriterAdoptionFloor(block).toBytes())) {
        throw new IOException("Initial adoption differs from its durable intent floor");
      }
      grant.requireWriterAdoption(command);
      writeAtomic(writerAdoptedPath(block), value.toBytes());
      grant.requireWriterAdoption(command);
      return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .hash(value.toBytes()); // Local fact only, never a MAC receipt or a WRITE grant.
    }
  }

  private Path writerAdoptionPath(long blockId) throws IOException {
    return sourceWriterRecord(blockId, legacyWriterAdoptionPath(blockId));
  }

  private Path legacyWriterAdoptionPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".writer-adoption");
  }

  public boolean hasWriterAdoptionPlan(long blockId) throws IOException {
    try {
      Files.readAttributes(writerAdoptionPath(blockId),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  /** Effective plan: a present adopted record is authoritative or fails closed, never fallback. */
  public DatacenterAsyncWriterAdoptionPlan readWriterAdoptionPlan(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      return hasWriterAdoptedState(blockId) ? readWriterAdoptedState(blockId).getPlan()
          : readWriterAdoptionFloor(blockId);
    }
  }

  /** Retained original intent, not current mutation authority once an adopted record exists. */
  public DatacenterAsyncWriterAdoptionPlan readWriterAdoptionFloor(long blockId)
      throws IOException {
    synchronized (stripe(path(blockId))) {
      var plan = DatacenterAsyncWriterAdoptionPlan.fromBytes(readBounded(
          writerAdoptionPath(blockId), DatacenterAsyncWriterAdoptionPlan.MAX_BYTES));
      requireOwner(plan.getMarker().getSource(), blockId);
      if (!Arrays.equals(readWriterTransition(blockId).toBytes(), plan.getMarker().toBytes())) {
        throw new IOException("Adoption plan lost its original PREPARED marker");
      }
      return plan;
    }
  }

  public DatacenterAsyncReplicaState readWriterAdoptionSource(ExtendedBlock source)
      throws IOException {
    synchronized (stripe(path(source.getBlockId()))) {
      return isSelectedWriterSource(source) ? readWriterAdoptionSource(source.getBlockId())
          : readRepeatedAdoptionFloor(source).getMarker().getSource();
    }
  }

  /** Original STATE is still required until the physical transition is implemented. */
  public DatacenterAsyncReplicaState readWriterAdoptionSource(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      if (hasWriterAdoptedState(blockId)) {
        throw new IOException("Adopted STATE requires adopted-status reconciliation");
      }
      var plan = readWriterAdoptionPlan(blockId);
      var source = plan.getMarker().getSource();
      if (!Arrays.equals(readBounded(path(blockId), DatacenterAsyncReplicaState.MAX_BYTES),
          source.toBytes())) {
        throw new IOException("Adoption original STATE changed or was lost");
      }
      return source;
    }
  }

  /** Native caller owns epoch lease, pool WRITE lock, volume pin and physical cut validation. */
  public byte[] beginWriterAdoption(DatacenterAsyncWriterAdoptionPlan plan,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant)
      throws IOException {
    grant.requireWriterAdoption(command);
    plan.requireCommand(command);
    long block = plan.getMarker().getSource().getBlock().getBlockId();
    requireOwner(plan.getMarker().getSource(), block);
    synchronized (stripe(path(block))) {
      var marker = plan.getMarker();
      if (marker.getSource().isResumedWriter()) {
        var source = marker.getSource().getBlock();
        requireRepeatedAdoptionSource(source, marker);
        Path record = repeatedAdoptionRecord(source, false);
        if (!Files.notExists(record, LinkOption.NOFOLLOW_LINKS)) {
          readRepeatedAdoptionFloor(source).requireSuccessor(plan);
        }
        grant.requireWriterAdoption(command);
        writeAtomic(record, plan.toBytes());
        grant.requireWriterAdoption(command);
        return DatacenterAsyncWriterInspection.hash(plan.toBytes());
      }
      if (hasWriterAdoptedState(block) || hasRetirement(block)
          || Files.exists(pendingPath(block), LinkOption.NOFOLLOW_LINKS)
          || !Arrays.equals(readWriterTransition(block).toBytes(), plan.getMarker().toBytes())
          || !Arrays.equals(readBounded(path(block), DatacenterAsyncReplicaState.MAX_BYTES),
              plan.getMarker().getSource().toBytes())) {
        throw new IOException("Adoption plan conflicts with publication or changed original state");
      }
      if (hasWriterAdoptionPlan(block)) {
        readWriterAdoptionPlan(block).requireSuccessor(plan);
      }
      grant.requireWriterAdoption(command);
      if (Files.notExists(legacyWriterAdoptionPath(block), LinkOption.NOFOLLOW_LINKS)) {
        Path root = writerSourceDirectory(block);
        privateDirectory(root);
        privateDirectory(generationInstallPath(root,
            plan.getMarker().getSource().getBlock().getGenerationStamp()));
      }
      writeAtomic(writerAdoptionPath(block), plan.toBytes());
      grant.requireWriterAdoption(command);
      return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
          .hash(plan.toBytes()); // Durable intent only. No DATA or native STATE was changed.
    }
  }

  private Path writerPrepareHistory(long block, long stamp) throws IOException {
    return generationInstallPath(writerSourceDirectory(block), stamp)
        .resolve(writerTransitionPath(block).getFileName());
  }

  public Path writerImportedSourceDirectory(ExtendedBlock source) throws IOException {
    Path retained = requireParent(writerPrepareHistory(source.getBlockId(),
        source.getGenerationStamp()));
    requirePrivateDirectory(requireParent(retained));
    requirePrivateDirectory(retained);
    return retained;
  }

  private void requireNoSuccessorPrepare(long block, long stamp) throws IOException {
    if (!Files.notExists(writerPrepareHistory(block, stamp), LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Writer resume is fenced by a successor PREPARE");
    }
  }

  private void recordWriterPrepareHistory(DatacenterAsyncWriterTransition marker)
      throws IOException {
    var source = marker.getSource().getBlock();
    Path history = writerPrepareHistory(source.getBlockId(), source.getGenerationStamp());
    privateDirectory(requireParent(requireParent(history)));
    privateDirectory(requireParent(history));
    byte[] bytes = marker.toBytes();
    if (Files.notExists(history, LinkOption.NOFOLLOW_LINKS)) {
      writeAtomic(history, bytes);
    } else if (Arrays.equals(bytes,
        readBounded(history, DatacenterAsyncWriterTransition.MAX_BYTES))) {
      // Complete a rename whose directory sync may have failed.
      forceDirectory(requireParent(history));
    } else {
      throw new IOException("Writer PREPARE cannot replace source-generation history");
    }
  }

  private void prepareResumedWriter(DatacenterAsyncWriterTransition marker) throws IOException {
    var intent = marker.getDecision().getHead().getSource().getPipelineIntent();
    long block = intent.getCapacity().getBlockId();
    synchronized (stripe(path(block))) {
      var current = readResumedWriterForFreeze(intent);
      if (!Arrays.equals(current.toBytes(), marker.getSource().toBytes())) {
        throw new IOException("Resumed writer STATE changed before PREPARE");
      }
      // Keep the installed generation's selector until the new pair can be adopted.
      recordWriterPrepareHistory(marker);
    }
  }

  /** Typed scope prerequisite; native caller still owns physical IO, pin, lock and epoch. */
  public byte[] prepareWriterTransition(DatacenterAsyncWriterTransition marker,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant)
      throws IOException {
    grant.requireWriterTransition(command, null);
    if (!Arrays.equals(marker.getDecision().toBytes(), command.getDecision())) {
      throw new IOException("Writer transition marker belongs to another decision");
    }
    if (marker.getSource().isResumedWriter()) {
      prepareResumedWriter(marker);
    } else {
      beginWriterTransition(marker);
    }
    grant.requireWriterTransition(command, null);
    return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
        .hash(marker.toBytes());
  }

  /**
   * Internal PREPARED primitive only. Caller owes native WRITE lock, drained writer,
   * current epoch/activation ownership and dedicated authenticated successor authority.
   * Force before any pair/STATE change. Typed prepare caller owns native lock and IO.
   */
  void beginWriterTransition(DatacenterAsyncWriterTransition value) throws IOException {
    long blockId = value.getSource().getBlock().getBlockId();
    requireOwner(value.getSource(), blockId);
    synchronized (stripe(path(blockId))) {
      if (value.getSource().isResumedWriter() || hasWriterAdoptedState(blockId)
          || hasRetirement(blockId)
          || Files.exists(pendingPath(blockId), LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Writer transition conflicts with retirement/copy publication");
      }
      if (hasWriterTransition(blockId) && !Arrays.equals(readWriterTransition(blockId).toBytes(),
          value.toBytes())) {
        throw new IOException("A different writer transition already owns this block");
      }
      if (!Arrays.equals(readBounded(path(blockId), DatacenterAsyncReplicaState.MAX_BYTES),
          value.getSource().toBytes())) {
        throw new IOException("Writer transition original STATE changed or was lost");
      }
      writeAtomic(writerTransitionPath(blockId), value.toBytes());
      // An uncertain history write can be retried from the durable original selector.
      recordWriterPrepareHistory(value);
    }
  }

  private Path retirementPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".retirement");
  }

  private Path cancellationPath(long blockId, String operation) throws IOException {
    try {
      if (!UUID.fromString(operation).toString().equals(operation)) {
        throw new IllegalArgumentException("Noncanonical operation");
      }
    } catch (IllegalArgumentException | NullPointerException invalid) {
      throw new IOException("Invalid retirement cancellation operation", invalid);
    }
    return path(blockId).resolveSibling("blk_" + blockId + ".cancelled-" + operation);
  }

  private boolean hasCancellation(long blockId, String operation) throws IOException {
    try {
      Files.readAttributes(cancellationPath(blockId, operation),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  private void requireNotCancelled(long blockId, String operation) throws IOException {
    if (hasCancellation(blockId, operation)) {
      // Corruption or uncertain prior directory sync never revives the denied operation.
      throw new IOException("Retirement operation has a retained cancellation");
    }
  }

  /** Historical denial only; callers must not infer current physical data from this record. */
  DatacenterAsyncRetirementCancellation readRetirementCancellation(long blockId,
      String operation) throws IOException {
    synchronized (stripe(path(blockId))) {
      var record = DatacenterAsyncRetirementCancellation.fromBytes(readBounded(
          cancellationPath(blockId, operation), DatacenterAsyncRetirementCancellation.MAX_BYTES));
      requireOwner(record.getState(), blockId);
      if (!record.getOperationId().equals(operation)) {
        throw new IOException("Cancellation path belongs to another operation");
      }
      return record;
    }
  }

  /**
   * Internal primitive, not an RPC or authorization check. Native cancellation must
   * hold the same pool write lock as quarantine and validate dedicated live authority.
   * A marker winning first makes cancellation impossible; no rollback of quarantine.
   */
  DatacenterAsyncRetirementCancellation cancelRetirementBeforeMarker(
      DatacenterAsyncRetirementCancellation next) throws IOException {
    long blockId = next.getState().getBlock().getBlockId();
    requireOwner(next.getState(), blockId);
    synchronized (stripe(path(blockId))) {
      requireNotRetired(blockId);
      if (hasPendingPublication(blockId)
          || !Arrays.equals(read(blockId).toBytes(), next.getState().toBytes())) {
        throw new IOException("Cancellation conflicts with pending or changed physical state");
      }
      var retained = next;
      if (hasCancellation(blockId, next.getOperationId())) {
        retained = readRetirementCancellation(blockId, next.getOperationId());
        retained.requireSameOperation(next);
      }
      // A retry after an uncertain rename must force the original bytes and directory again.
      writeAtomic(cancellationPath(blockId, next.getOperationId()), retained.toBytes());
      return retained;
    }
  }

  /** Classification only: even a corrupt marker excludes data, without granting any authority. */
  public boolean hasRetirement(long blockId) throws IOException {
    try {
      Files.readAttributes(retirementPath(blockId),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  private void requireNotRetired(long blockId) throws IOException {
    if (hasRetirement(blockId) || hasWriterTransition(blockId)) {
      throw new IOException("Retired/transitioning incarnation requires explicit reconciliation");
    }
  }

  /** Historical exclusion, never evidence of removal, durability elsewhere or fresh authority. */
  public DatacenterAsyncRetirementTombstone readRetirement(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      var record = DatacenterAsyncRetirementTombstone.fromBytes(
          readBounded(retirementPath(blockId), DatacenterAsyncRetirementTombstone.MAX_BYTES));
      requireOwner(record.getState(), blockId);
      return record;
    }
  }

  /**
   * Internal primitive only. The native caller must own current epoch/pool locks,
   * verify a dedicated live retirement grant and the physical pair FIRST.
   * Only the typed prepareRetirement bridge is used by the native mover.
   */
  DatacenterAsyncRetirementTombstone beginRetirement(DatacenterAsyncRetirementTombstone next)
      throws IOException {
    long blockId = next.getState().getBlock().getBlockId();
    requireOwner(next.getState(), blockId);
    synchronized (stripe(path(blockId))) {
      requireNotCancelled(blockId, next.getOperationId());
      var retained = next;
      if (hasRetirement(blockId)) {
        retained = readRetirement(blockId);
        retained.requireSameOperation(next);
      } else {
        if (hasPendingPublication(blockId)
            || !Arrays.equals(read(blockId).toBytes(), next.getState().toBytes())) {
          throw new IOException("Retirement conflicts with pending or changed physical state");
        }
      }
      // Retry must force the retained bytes and directory, including uncertain prior rename.
      // Keep the first admitted digest; fresh grants do not rewrite local operation identity.
      writeAtomic(retirementPath(blockId), retained.toBytes());
      return retained;
    }
  }

  /** Caller owns native epoch/pool locks and has verified exact physical bytes. */
  public DatacenterAsyncRetirementTombstone prepareRetirement(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    long blockId = command.getTarget().getIntent().getCapacity().getBlockId();
    synchronized (stripe(path(blockId))) {
      var state = hasRetirement(blockId) ? readRetirement(blockId).getState() : read(blockId);
      state.requireRetirementCommand(grant, command);
      return beginRetirement(new DatacenterAsyncRetirementTombstone(state,
          command.getTarget().getIntent().getStreamId(), command.getAuthorizationDigest(),
          command.getTargetFingerprint()));
    }
  }

  /** Native caller owns current epoch/pool write locks; completion is operation denial only. */
  public void prepareRetirementCancellation(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    long blockId = command.getTarget().getIntent().getCapacity().getBlockId();
    synchronized (stripe(path(blockId))) {
      var state = read(blockId); // A quarantine marker always refuses cancellation.
      state.requireRetirementCancellation(grant, command);
      cancelRetirementBeforeMarker(new DatacenterAsyncRetirementCancellation(state,
          command.getTarget().getIntent().getStreamId(), command.getAuthorizationDigest(),
          command.getTargetFingerprint()));
    }
  }

  /**
   * Private same-filesystem destination, only AFTER the durable marker barrier.
   * Creating this directory neither moves nor deletes files nor completes retirement.
   */
  public Path retirementDirectory(DatacenterAsyncRetirementTombstone expected) throws IOException {
    long blockId = expected.getState().getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      var retained = readRetirement(blockId);
      retained.requireSameOperation(expected);
      // Force again before returning any path that a future native mover could use.
      writeAtomic(retirementPath(blockId), retained.toBytes());
      Path root = directory.resolve("retired");
      privateDirectory(root);
      Path child = root.resolve("blk_" + blockId + "-" + retained.getOperationId());
      privateDirectory(child);
      return child;
    }
  }

  /** Read-only location lookup. Missing directories are allowed; no force/create/rename. */
  public Path inspectRetirementDirectory(DatacenterAsyncRetirementTombstone expected)
      throws IOException {
    long blockId = expected.getState().getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      var retained = readRetirement(blockId);
      retained.requireSameOperation(expected);
      Path root = directory.resolve("retired");
      Path child = root.resolve("blk_" + blockId + "-" + retained.getOperationId());
      for (Path candidate : new Path[]{root, child}) {
        if (Files.exists(candidate, LinkOption.NOFOLLOW_LINKS)
            && (!Files.isDirectory(candidate, LinkOption.NOFOLLOW_LINKS)
                || !Files.getPosixFilePermissions(candidate, LinkOption.NOFOLLOW_LINKS).equals(
                    PosixFilePermissions.fromString("rwx------")))) {
          throw new IOException("Invalid retirement inspection directory");
        }
      }
      return child;
    }
  }

  private long stagedWriterCutBytes(long block) throws IOException {
    Path stagedData = writerCutDataPath(block);
    Path scratch = stagedData.resolveSibling("." + stagedData.getFileName() + ".tmp");
    if (!hasWriterPublicationIntent(block)) {
      if (Files.exists(legacyWriterCutRecordPath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerCutMetadataPath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(stagedData, LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerInstallPath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyInstalledWriterStatePath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyWriterResumePath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(legacyWriterProgressPath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(writerPlacementPath(block), LinkOption.NOFOLLOW_LINKS)
          || Files.exists(scratch, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Staged writer cut lost its publication intent");
      }
      return 0;
    }
    var intent = readWriterPublicationIntent(block);
    var choice = intent.getMigration().getTarget().getDecision();
    long stamp = writerStamp(intent);
    Path record = generationWriterRecord(block, stamp, legacyWriterCutRecordPath(block));
    boolean committed = !Files.notExists(record, LinkOption.NOFOLLOW_LINKS);
    Path selectedStaging = writerCutStagingPath(block, stamp, false);
    scratch = selectedStaging.resolveSibling("." + selectedStaging.getFileName() + ".tmp");
    long cut = choice.getCut();
    int chunk = choice.getTarget().getPipelineIntent().getChecksum().getBytesPerChecksum();
    Path progressPath = generationWriterRecord(block, stamp, legacyWriterProgressPath(block));
    var progress = Files.notExists(progressPath, LinkOption.NOFOLLOW_LINKS)
        ? null : readWriterProgressRecord(block, progressPath);
    var installedState = generationWriterRecord(block, stamp,
          legacyInstalledWriterStatePath(block));
    boolean growing = progress != null
        && Arrays.equals(progress.origin.toBytes(), intent.toBytes());
    if (growing && (!committed || Files.notExists(installedState, LinkOption.NOFOLLOW_LINKS)
        || !Arrays.equals(readCurrentWriterResumeLineage(block).toBytes(), intent.toBytes()))) {
      throw new IOException("Growing writer lost its installed starting state");
    }
    long minimum = growing ? progress.state.getDurablePrefix() : cut;
    long maximum = growing
        ? (progress.state.isFinalized() ? minimum : progress.state.getMaximumLength()) : cut;
    boolean placement = !Files.notExists(writerPlacementPath(block), LinkOption.NOFOLLOW_LINKS);
    if (placement && (!growing || !progress.state.isFinalized())) {
      throw new IOException("Final placement lacks its terminal state");
    }
    Path meta = placement
        ? placementPiece(progress.state, true) : locateWriterCutPiece(block, stamp, true);
    Path data = placement
        ? placementPiece(progress.state, false) : locateWriterCutPiece(block, stamp, false);
    long metadataBytes = stagedFileLength(meta, writerMetadataLength(maximum, chunk), !growing);
    long dataBytes = stagedFileLength(data, maximum, !growing);
    long total = Math.addExact(metadataBytes, dataBytes);
    if (placement) {
      readWriterPlacement(block, progress.state);
      // Both paths remain quarantined from the inventory-based usage scan.
      total = Math.addExact(total, WRITER_PLACEMENT_SIZE);
    }
    if (committed) {
      byte[] bytes = readBounded(record, WRITER_CUT_RECORD_LENGTH);
      if (bytes.length != WRITER_CUT_RECORD_LENGTH
          || metadataBytes < writerMetadataLength(minimum, chunk)
          || dataBytes < minimum || !Arrays.equals(bytes, writerCutRecord(intent,
              Arrays.copyOfRange(bytes, bytes.length - 64, bytes.length - 32)))) {
        throw new IOException("Invalid committed staged writer cut or missing pair");
      }
      total = Math.addExact(total, bytes.length);
    }
    if (!Files.notExists(installedState, LinkOption.NOFOLLOW_LINKS)) {
      if (!committed) {
        throw new IOException("Installed writer STATE lacks its committed cut");
      }
      byte[] bytes = readBounded(installedState,
          DatacenterAsyncWriterPublicationIntent.MAX_BYTES + INSTALLED_WRITER_OVERHEAD);
      var recorded = decodeInstalledWriter(block, bytes,
          readBounded(record, WRITER_CUT_RECORD_LENGTH));
      if (!growing) {
        requireInstalledWriterPair(block, recorded);
      }
      total = Math.addExact(total, bytes.length);
    }
    Path resumePath = generationWriterRecord(block, stamp, legacyWriterResumePath(block));
    if (!Files.notExists(resumePath, LinkOption.NOFOLLOW_LINKS)) {
      if (Files.notExists(installedState, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Writer resume state lacks its installed state");
      }
      total = Math.addExact(total,
          Integer.BYTES + readWriterResumeRecord(block, resumePath).toBytes().length);
    }
    if (progress != null) {
      total = Math.addExact(total, progress.bytes);
    }
    return Math.addExact(total, stagedFileLength(scratch, cut, false));
  }

  private static long writerMetadataLength(long data, int chunk) {
    long chunks = data == 0 ? 0 : (data - 1) / chunk + 1;
    return BlockMetadataHeader.getHeaderSize() + Integer.BYTES * chunks;
  }

  private static long stagedFileLength(Path file, long length, boolean exact) throws IOException {
    try {
      var attrs = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes.class,
          LinkOption.NOFOLLOW_LINKS);
      if (!attrs.isRegularFile() || attrs.size() > length || (exact && attrs.size() != length)) {
        throw new IOException("Invalid staged writer cut file");
      }
      return attrs.size();
    } catch (java.nio.file.NoSuchFileException absent) {
      return 0;
    }
  }

  /** Read-only logical PREPARED pair usage; native pool lock covers sampling/publication. */
  public long writerTransitionReplicaBytes(Path rbwDirectory) throws IOException {
    return writerTransitionReplicaBytes(rbwDirectory, null);
  }

  public long writerTransitionReplicaBytes(Path rbwDirectory, Path finalizedDirectory)
      throws IOException {
    // A surviving intent alone must not silently drop its withdrawn DATA from usage.
    try (var plans = Files.newDirectoryStream(directory, "blk_*.writer-*")) {
      for (Path plan : plans) {
        String name = requireFileName(plan);
        if (name.endsWith(".writer-transition")) {
          continue;
        }
        if (!name.endsWith(".writer-source") && !name.endsWith(".writer-adoption")
            && !name.endsWith(".writer-adopted")
            && !name.endsWith(".writer-publication") && !name.endsWith(".writer-publications")
            && !name.endsWith(".writer-cut-meta")
            && !name.endsWith(".writer-cut-data") && !name.endsWith(".writer-cut-state")
            && !name.endsWith(".writer-install") && !name.endsWith(".writer-installed-state")
            && !name.endsWith(".writer-resume-state") && !name.endsWith(".writer-progress")
            && !name.endsWith(".writer-final-placement")) {
          throw new IOException("Unknown retained writer lifecycle record");
        }
        Path original = plan.resolveSibling(name.substring(0,
            name.lastIndexOf(".writer-")) + ".writer-transition");
        if (!Files.isRegularFile(original, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Adoption usage lost its original PREPARED marker");
        }
      }
    }
    long bytes = 0;
    try (var markers = Files.newDirectoryStream(directory, "blk_*.writer-transition")) {
      for (Path marker : markers) {
        String name = requireFileName(marker);
        long id;
        try {
          id = Long.parseLong(name.substring(4, name.indexOf('.')));
        } catch (NumberFormatException invalid) {
          throw new IOException("Invalid writer-transition marker filename", invalid);
        }
        if (!writerTransitionPath(id).equals(marker)) {
          throw new IOException("Writer-transition usage marker filename is not canonical");
        }
        var state = readWriterTransition(id).getSource();
        var block = state.getBlock();
        Path sourceDirectory = rbwDirectory;
        Path retainedDirectory = null;
        if (state.isImportedPrefix()) {
          if (finalizedDirectory == null) {
            throw new IOException("Replacement usage requires its finalized directory");
          }
          retainedDirectory = writerImportedSourceDirectory(block);
          sourceDirectory = DatanodeUtil.idToBlockDir(finalizedDirectory.toFile(), id).toPath();
          if (!Files.notExists(retainedDirectory.resolve(block.getBlockName()),
              LinkOption.NOFOLLOW_LINKS)) {
            sourceDirectory = retainedDirectory;
          }
        }
        bytes = Math.addExact(bytes, stagedWriterCutBytes(id));
        for (Path piece : new Path[]{sourceDirectory.resolve(block.getBlockName()),
            sourceDirectory.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
                block.getGenerationStamp()))}) {
          // Metadata can have moved ahead of DATA during an interrupted adoption.
          Path retained = retainedDirectory == null ? piece
              : retainedDirectory.resolve(piece.getFileName());
          Path counted = Files.notExists(retained, LinkOption.NOFOLLOW_LINKS) ? piece : retained;
          var attributes = Files.readAttributes(counted,
              java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
          if (!attributes.isRegularFile()) {
            throw new IOException("Writer-transition usage refuses non-regular pair pieces");
          }
          bytes = Math.addExact(bytes, attributes.size());
        }
        if (hasWriterAdoptionPlan(block.getBlockId())) {
          var plan = readWriterAdoptionPlan(block.getBlockId());
          Path adoptedMeta = sourceDirectory.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
              plan.getTarget().getTarget().getAllocatedBlock().getGenerationStamp()));
          boolean committed = hasWriterAdoptedState(block.getBlockId());
          if (committed) {
            readWriterAdoptedState(block.getBlockId());
          }
          try {
            var attributes = Files.readAttributes(adoptedMeta,
                java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attributes.isRegularFile()) {
              throw new IOException("Adopted usage refuses non-regular checksum metadata");
            }
            bytes = Math.addExact(bytes, attributes.size());
          } catch (java.nio.file.NoSuchFileException absent) {
            if (committed) {
              throw new IOException("Adopted usage lost committed checksum metadata", absent);
            }
          }
        } else if (hasWriterAdoptedState(block.getBlockId())) {
          throw new IOException("Adopted usage lost its pinned plan");
        }
      }
    } catch (ArithmeticException overflow) {
      throw new IOException("Writer-transition usage length overflow", overflow);
    }
    return bytes;
  }

  /**
   * Logical retained pair bytes only, NOT health/authority or allocated filesystem bytes.
   * Native caller must hold the pool read lock across inventory sampling and publication.
   * Includes still-native pieces after a marker-first interruption, without hashing DATA.
   */
  public long retiredReplicaBytes(Path finalizedDirectory) throws IOException {
    long bytes = 0;
    try (var markers = Files.newDirectoryStream(directory, "blk_*.retirement")) {
      for (Path marker : markers) {
        var record = DatacenterAsyncRetirementTombstone.fromBytes(readBounded(marker,
            DatacenterAsyncRetirementTombstone.MAX_BYTES));
        var block = record.getState().getBlock();
        requireOwner(record.getState(), block.getBlockId());
        if (!requireFileName(marker).equals("blk_" + block.getBlockId() + ".retirement")) {
          throw new IOException("Retired usage marker path/identity mismatch");
        }
        Path privatePair = inspectRetirementDirectory(record);
        Path original = DatanodeUtil.idToBlockDir(finalizedDirectory.toFile(), block.getBlockId())
            .toPath();
        for (Path piece : new Path[]{privatePair.resolve("data"), privatePair.resolve("meta"),
            original.resolve(block.getBlockName()), original.resolve(DatanodeUtil.getMetaName(
                block.getBlockName(), block.getGenerationStamp()))}) {
          try {
            var attributes = Files.readAttributes(piece,
                java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attributes.isRegularFile()) {
              throw new IOException("Retired usage refuses non-regular pair entries");
            }
            bytes = Math.addExact(bytes, attributes.size());
          } catch (java.nio.file.NoSuchFileException absent) {
            // A valid tombstone classifies both a partial move and a partial purge.
          }
        }
      }
    } catch (ArithmeticException overflow) {
      throw new IOException("Retired usage length overflow", overflow);
    }
    return bytes;
  }

  @FunctionalInterface
  public interface ReclamationGuard {
    void check() throws IOException;
  }

  /** Validates dedicated live scope; a stored FINISH digest is not itself authority. */
  public DatacenterAsyncRetirementReclamation retirementReclamation(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command)
      throws IOException {
    long blockId = command.getTarget().getIntent().getCapacity().getBlockId();
    synchronized (stripe(path(blockId))) {
      var marker = readRetirement(blockId);
      marker.getState().requireRetirementReclamation(grant, command);
      if (!marker.getOperationId().equals(command.getTarget().getIntent().getStreamId())
          || Arrays.equals(command.getAuthorizationDigest(), new byte[32])) {
        throw new IOException("Reclamation changes operation or lacks FINISH binding");
      }
      if (!hasReclamation(blockId)) {
        return null;
      }
      var plan = readReclamation(blockId);
      if (!Arrays.equals(plan.getFinishDigest(), command.getAuthorizationDigest())) {
        throw new IOException("Reclamation FINISH binding changed");
      }
      return plan;
    }
  }

  /** Native caller already verified the initial full CRC/SHA pair and owns pool/epoch leases. */
  public void reclaimRetirement(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      ReclamationGuard guard) throws IOException {
    long blockId = command.getTarget().getIntent().getCapacity().getBlockId();
    synchronized (stripe(path(blockId))) {
      guard.check();
      var plan = retirementReclamation(grant, command);
      if (plan == null) {
        var marker = readRetirement(blockId);
        Path meta = inspectRetirementDirectory(marker).resolve("meta");
        var attributes = Files.readAttributes(meta,
            java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile()) {
          throw new IOException("Reclamation requires regular private metadata");
        }
        plan = new DatacenterAsyncRetirementReclamation(marker, command.getAuthorizationDigest(),
            attributes.size(), reclamationMetaHash(meta, guard), false);
      }
      guard.check();
      reclaimRetirement(plan, guard);
    }
  }

  private byte[] reclamationMetaHash(Path meta, ReclamationGuard guard) throws IOException {
    try {
      var digest = java.security.MessageDigest.getInstance("SHA-256");
      try (var channel = FileChannel.open(meta, StandardOpenOption.READ,
          LinkOption.NOFOLLOW_LINKS)) {
        var buffer = ByteBuffer.allocate(64 * 1024);
        int count;
        while ((count = channel.read(buffer)) >= 0) {
          DatacenterAsyncRetirementResources.charge(count);
          guard.check();
          buffer.flip();
          digest.update(buffer);
          buffer.clear();
        }
      }
      guard.check();
      return digest.digest();
    } catch (java.security.NoSuchAlgorithmException unavailable) {
      throw new IOException("SHA-256 unavailable", unavailable);
    }
  }

  private Path reclamationPath(long blockId) throws IOException {
    return path(blockId).resolveSibling("blk_" + blockId + ".reclamation");
  }

  private boolean hasReclamation(long blockId) throws IOException {
    try {
      Files.readAttributes(reclamationPath(blockId),
          java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return true;
    } catch (java.nio.file.NoSuchFileException absent) {
      return false;
    }
  }

  /** Journal history only; absence/corruption is never permission to purge unknown files. */
  DatacenterAsyncRetirementReclamation readReclamation(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      var record = DatacenterAsyncRetirementReclamation.fromBytes(readBounded(
          reclamationPath(blockId), DatacenterAsyncRetirementReclamation.MAX_BYTES));
      requireReclamationOwner(record, blockId);
      return record;
    }
  }

  private void requireReclamationOwner(DatacenterAsyncRetirementReclamation value, long blockId)
      throws IOException {
    requireOwner(value.getRetirement().getState(), blockId);
    if (!Arrays.equals(readRetirement(blockId).toBytes(), value.getRetirement().toBytes())) {
      throw new IOException("Reclamation changes the frozen local tombstone");
    }
  }

  /**
   * Internal primitive only, with NO production caller. A future native caller MUST
   * validate dedicated live purge authority, committed FINISH, exact physical pair,
   * native pool/epoch ownership and accounting before calling this method.
   */
  DatacenterAsyncRetirementReclamation prepareReclamation(
      DatacenterAsyncRetirementReclamation expected, ReclamationGuard guard) throws IOException {
    long blockId = expected.getRetirement().getState().getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      guard.check();
      requireReclamationOwner(expected, blockId);
      boolean exists = hasReclamation(blockId);
      var retained = exists ? readReclamation(blockId) : expected;
      retained.requireSamePlan(expected);
      if (!exists && expected.isComplete()) {
        throw new IOException("Completed reclamation cannot bootstrap a missing plan");
      }
      Path destination = inspectRetirementDirectory(retained.getRetirement());
      validateReclamationPieces(retained, destination, exists, guard);
      guard.check();
      // A retry re-forces both exclusion and the journal, including an uncertain rename.
      writeAtomic(retirementPath(blockId), retained.getRetirement().toBytes());
      writeAtomic(reclamationPath(blockId), retained.toBytes());
      guard.check();
      return retained;
    }
  }

  /** Deletes ONLY the two admitted private entries; the permanent exclusion is retained. */
  DatacenterAsyncRetirementReclamation reclaimRetirement(
      DatacenterAsyncRetirementReclamation expected, ReclamationGuard guard) throws IOException {
    long blockId = expected.getRetirement().getState().getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      var retained = prepareReclamation(expected, guard);
      Path destination = inspectRetirementDirectory(retained.getRetirement());
      Path journal = reclamationPath(blockId);
      if (!retained.isComplete()) {
        guard.check();
        hook.at(journal, "beforeReclamationDataDelete");
        guard.check();
        Files.deleteIfExists(destination.resolve("data"));
        hook.at(journal, "afterReclamationDataDelete");
        guard.check();
        Files.deleteIfExists(destination.resolve("meta"));
        hook.at(journal, "afterReclamationMetaDelete");
        guard.check();
      }
      // Even an already COMPLETE retry must re-sync the empty pair directory before success.
      forceDirectory(destination);
      hook.at(journal, "afterReclamationDirectorySync");
      guard.check();
      var completed = retained.completed();
      hook.at(journal, "beforeReclamationComplete");
      guard.check();
      writeAtomic(journal, completed.toBytes());
      hook.at(journal, "afterReclamationComplete");
      guard.check();
      return completed;
    }
  }

  private void validateReclamationPieces(DatacenterAsyncRetirementReclamation value, Path dir,
      boolean allowMissing, ReclamationGuard guard) throws IOException {
    if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Reclamation requires the retained private directory");
    }
    try (var entries = Files.newDirectoryStream(dir)) {
      for (Path entry : entries) {
        guard.check();
        String name = requireFileName(entry);
        if (!name.equals("data") && !name.equals("meta")) {
          throw new IOException("Unknown private reclamation entry");
        }
      }
    }
    if (value.isComplete()) {
      for (String name : new String[]{"data", "meta"}) {
        try {
          Files.readAttributes(dir.resolve(name), java.nio.file.attribute.BasicFileAttributes.class,
              LinkOption.NOFOLLOW_LINKS);
          throw new IOException("Completed reclamation has an unexpected resurrected piece");
        } catch (java.nio.file.NoSuchFileException absent) {
          // Only the durable completed record makes this an idempotent retry.
        }
      }
    } else {
      verifyReclamationPiece(dir.resolve("data"), value.getDataLength(),
          value.getRetirement().getState().getVisibleHash(), allowMissing, guard);
      verifyReclamationPiece(dir.resolve("meta"), value.getMetaLength(), value.getMetaHash(),
          allowMissing, guard);
    }
  }

  private void verifyReclamationPiece(Path piece, long length, byte[] hash, boolean allowMissing,
      ReclamationGuard guard) throws IOException {
    guard.check();
    java.nio.file.attribute.BasicFileAttributes attributes;
    try {
      attributes = Files.readAttributes(piece, java.nio.file.attribute.BasicFileAttributes.class,
          LinkOption.NOFOLLOW_LINKS);
    } catch (java.nio.file.NoSuchFileException absent) {
      if (allowMissing) {
        return;
      }
      throw new IOException("Missing private pair before a durable reclamation plan", absent);
    }
    if (!attributes.isRegularFile() || attributes.size() != length) {
      throw new IOException("Reclamation refuses a changed or non-regular private piece");
    }
    try {
      if (((Number) Files.getAttribute(piece, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
          .longValue() != 1) {
        throw new IOException("Reclamation refuses multiply linked private files");
      }
      var digest = java.security.MessageDigest.getInstance("SHA-256");
      try (var channel = FileChannel.open(piece, StandardOpenOption.READ,
          LinkOption.NOFOLLOW_LINKS)) {
        var buffer = ByteBuffer.allocate(64 * 1024);
        long total = 0;
        int count;
        while ((count = channel.read(buffer)) >= 0) {
          DatacenterAsyncRetirementResources.charge(count);
          guard.check();
          total = Math.addExact(total, count);
          if (total > length) {
            throw new IOException("Reclamation piece grew during validation");
          }
          buffer.flip();
          digest.update(buffer);
          buffer.clear();
        }
        if (total != length || !java.security.MessageDigest.isEqual(hash, digest.digest())) {
          throw new IOException("Reclamation private piece hash/length mismatch");
        }
      }
    } catch (java.security.NoSuchAlgorithmException | UnsupportedOperationException invalid) {
      throw new IOException("Reclamation requires SHA-256 and native link-count support", invalid);
    }
    guard.check();
  }

  private static void privateDirectory(Path path) throws IOException {
    if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
      Files.createDirectory(path, PosixFilePermissions.asFileAttribute(
          PosixFilePermissions.fromString("rwx------")));
    }
    requirePrivateDirectory(path);
    forceDirectory(path);
    forceDirectory(requireParent(path));
  }

  private static void requirePrivateDirectory(Path path) throws IOException {
    if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
        || !Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).equals(
            PosixFilePermissions.fromString("rwx------"))) {
      throw new IOException("Pair directory is not private native storage");
    }
  }

  /** Durable intent precedes pair changes; caller owns the native epoch and pool lock. */
  public void beginPrefixPublication(DatacenterAsyncReplicaState next) throws IOException {
    long blockId = next.getBlock().getBlockId();
    requireOwner(next, blockId);
    synchronized (stripe(path(blockId))) {
      requireNotRetired(blockId);
      requireNotReleased(blockId);
      if (!next.isImportedCopy() || hasPendingPublication(blockId)) {
        throw new IOException("Prefix publication needs a reconciled read-only copy");
      }
      if (hasState(blockId)) {
        read(blockId).requireSuccessor(next);
      } else if (next.getRevision() != 1) {
        throw new IOException("Initial prefix publication needs its first local revision");
      }
      writeAtomic(pendingPath(blockId), next.toBytes());
      write(next);
    }
  }

  /** Historical transaction floor only; never live authority or proof of native bytes. */
  public DatacenterAsyncReplicaState pendingPrefixPublication(long blockId) throws IOException {
    synchronized (stripe(path(blockId))) {
      requireNotRetired(blockId);
      var pending = DatacenterAsyncReplicaState.fromBytes(readBounded(pendingPath(blockId),
          DatacenterAsyncReplicaState.MAX_BYTES));
      requireOwner(pending, blockId);
      if (!pending.isImportedCopy()) {
        throw new IOException("Pending publication is not a read-only imported-copy transaction");
      }
      if (hasState(blockId)) {
        var current = read(blockId);
        if (!Arrays.equals(current.toBytes(), pending.toBytes())) {
          current.requireSuccessor(pending);
        }
      } else if (pending.getRevision() != 1) {
        throw new IOException("Pending publication lost its predecessor label");
      }
      return pending;
    }
  }

  /** Fresh native authority and verified candidate bytes must cover the entire pending floor. */
  public void resumePrefixPublication(DatacenterAsyncReplicaState expected,
      DatacenterAsyncReplicaState next) throws IOException {
    long blockId = expected.getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      if (!Arrays.equals(expected.toBytes(), pendingPrefixPublication(blockId).toBytes())) {
        throw new IOException("Pending prefix transaction changed before recovery");
      }
      boolean same = Arrays.equals(expected.toBytes(), next.toBytes());
      if (!same) {
        expected.requireSuccessor(next);
      }
      // Recover a crash AFTER marker sync but BEFORE its label write first.
      write(expected);
      if (!same) {
        writeAtomic(pendingPath(blockId), next.toBytes());
        write(next);
      }
    }
  }

  /** Caller has synced the exact new native pair; uncertain removal never permits publication. */
  public void completePrefixPublication(DatacenterAsyncReplicaState next) throws IOException {
    long blockId = next.getBlock().getBlockId();
    synchronized (stripe(path(blockId))) {
      requireNotRetired(blockId);
      byte[] expected = next.toBytes();
      if (!Arrays.equals(expected, read(blockId).toBytes())
          || !Arrays.equals(expected, readBounded(pendingPath(blockId),
              DatacenterAsyncReplicaState.MAX_BYTES))) {
        throw new IOException("Native publication marker/label changed before completion");
      }
      Files.delete(pendingPath(blockId));
      forceDirectory(directory);
    }
  }

  private byte[] identity() throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435331);
      out.writeInt(1);
      out.writeUTF(pool);
      out.writeUTF(owner.getDatanodeUuid());
      out.writeUTF(owner.getStorageId());
      out.writeUTF(generation);
    }
    byte[] body = bytes.toByteArray();
    bytes.write(DatacenterAsyncReplicaState.hash(body));
    return bytes.toByteArray();
  }

  private static byte[] readBounded(Path path, int maximum) throws IOException {
    if (!Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).equals(
        PosixFilePermissions.fromString("rw-------"))) {
      throw new IOException("Protected state file permissions are not private");
    }
    try (FileChannel file = FileChannel.open(path, StandardOpenOption.READ,
        LinkOption.NOFOLLOW_LINKS)) {
      long length = file.size();
      if (length <= 0 || length > maximum) {
        throw new IOException("Missing/oversized protected state file");
      }
      ByteBuffer data = ByteBuffer.allocate((int) length);
      while (data.hasRemaining()) {
        if (file.read(data) < 0) {
          throw new IOException("Truncated protected state file");
        }
      }
      if (file.read(ByteBuffer.allocate(1)) != -1) {
        throw new IOException("Protected state file changed during read");
      }
      return data.array();
    }
  }

  private static void writeAtomic(Path target, byte[] bytes) throws IOException {
    Path temporary = Files.createTempFile(requireParent(target), ".pending-state-", ".tmp",
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    try {
      try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.WRITE,
          LinkOption.NOFOLLOW_LINKS)) {
        ByteBuffer content = ByteBuffer.wrap(bytes);
        while (content.hasRemaining()) {
          file.write(content);
        }
        hook.at(target, "beforeFileSync");
        file.force(true);
        hook.at(target, "afterFileSync");
      }
      Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      hook.at(target, "afterRename");
      forceDirectory(requireParent(target));
      hook.at(target, "afterDirectorySync");
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  private static void forceDirectory(Path path) throws IOException {
    try (FileChannel directory = FileChannel.open(path, StandardOpenOption.READ)) {
      directory.force(true);
    }
  }
}
