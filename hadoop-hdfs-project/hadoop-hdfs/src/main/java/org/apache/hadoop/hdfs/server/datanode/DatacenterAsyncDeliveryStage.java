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

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeReference;

/** Private-volume quarantine only. No ReplicaMap, block report, READ or receipt publication. */
public final class DatacenterAsyncDeliveryStage implements AutoCloseable {
  private final DatacenterAsyncPipelineIntent intent;
  private final VerifiedAsyncProof grant;
  private final FsVolumeReference volume;
  private final Runnable removeOwner;
  private final java.io.Closeable transport;
  private final Path directory;
  private final long reserved;
  private DatacenterAsyncIncomingResources.Reservation incoming;
  private DatacenterAsyncEpochGuard.Lease lease;
  private FileChannel data;
  private FileChannel crc;
  private long received;
  private volatile boolean cancelled;
  private boolean verified;
  private boolean published;
  interface CleanupHook {
    void before(Path path) throws IOException;
  }
  private static volatile CleanupHook cleanupHook = path -> { };
  static CleanupHook setCleanupHookForTests(CleanupHook next) {
    CleanupHook previous = cleanupHook;
    cleanupHook = java.util.Objects.requireNonNull(next);
    return previous;
  }
  private boolean closed;

  @SuppressWarnings("checkstyle:ParameterNumber")
  static DatacenterAsyncDeliveryStage open(DataNode dn, DatacenterAsyncEpochGuard guard,
      String boot, DatacenterAsyncPipelineIntent intent, byte[] encoded,
      FsVolumeReference volume, Runnable removeOwner, java.io.Closeable transport)
      throws IOException {
    String pool = intent.getCapacity().getBlockPoolId();
    var purpose = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .fromBytes(encoded).getClaims().getPurpose();
    if (!purpose.isDeliveryGrant()) {
      throw new IOException("Receiver requires copy-only delivery purpose");
    }
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool, encoded,
        purpose);
    grant.requireDeliveryReceiver(intent, dn.getDatanodeUuid(), volume.getVolume().getStorageID(),
        boot);
    guard.requireOwner(pool, dn.getDatanodeUuid());
    return new DatacenterAsyncDeliveryStage(
        dn, guard, intent, grant, volume, removeOwner, transport);
  }

  private DatacenterAsyncDeliveryStage(DataNode dn, DatacenterAsyncEpochGuard guard,
      DatacenterAsyncPipelineIntent intent, VerifiedAsyncProof grant, FsVolumeReference volume,
      Runnable removeOwner, java.io.Closeable transport) throws IOException {
    this.intent = intent;
    this.grant = grant;
    this.volume = volume;
    this.removeOwner = removeOwner;
    this.transport = transport;
    reserved = DatacenterAsyncIncomingResources.estimate(intent);
    boolean created = false;
    try {
      lease = guard.acquireMutation(grant.getClaims().getEpoch(), () -> {
        cancelled = true;
        if (transport != null) {
          transport.close(); // Wake a receiver blocked in native network IO before epoch drain.
        }
      });
      check();
      Path parent = DatacenterAsyncStorageLayout.deliveryStagingRoot(dn,
          intent.getCapacity().getBlockPoolId(), volume.getVolume());
      directory = parent.resolve(intent.getAttemptId());
      incoming = dn.getDatacenterAsyncIncomingResourceManager().reserve(dn, volume.getVolume(),
          directory, reserved, intent.getCapacity().getNumBytes(), grant.getExpiresAt());
      Files.createDirectory(directory, PosixFilePermissions.asFileAttribute(
          PosixFilePermissions.fromString("rwx------")));
      created = true;
      writePrivate(directory.resolve("intent"), manifest());
      data = channel(directory.resolve("data"));
      crc = channel(directory.resolve("meta"));
      var header = new java.io.ByteArrayOutputStream();
      try (var out = new DataOutputStream(header)) {
        out.writeShort(BlockMetadataHeader.DATACENTER_ASYNC_VERSION);
        intent.getChecksum().writeHeader(out);
      }
      write(crc, header.toByteArray());
      forceDirectory(parent);
      check();
    } catch (IOException failure) {
      try {
        closeChannels();
        if (created) {
          cleanup();
        }
      } catch (IOException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      } finally {
        try {
          if (lease != null) {
            lease.close();
          }
        } finally {
          if (incoming != null) {
            incoming.close();
          }
        }
      }
      throw failure;
    }
  }

  private byte[] manifest() throws IOException {
    var bytes = new java.io.ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(0x44435331);
      byte[] encoded = intent.toBytes();
      out.writeInt(encoded.length);
      out.write(encoded);
      out.write(grant.getClaims().getContentDigest());
    }
    return bytes.toByteArray();
  }

  public synchronized void append(long offset, byte[] bytes, byte[] sums) throws IOException {
    check();
    int chunk = intent.getChecksum().getBytesPerChecksum();
    long total = intent.getCapacity().getNumBytes();
    if (verified || offset != received || bytes == null || sums == null || bytes.length == 0
        || offset % chunk != 0 || bytes.length > total - received
        || (bytes.length % chunk != 0 && bytes.length != total - received)) {
      throw new IOException("Invalid delivery chunk offset/length/boundary");
    }
    byte[] calculated = new byte[((bytes.length - 1) / chunk + 1) * 4];
    intent.getChecksum().calculateChunkedSums(bytes, 0, bytes.length, calculated, 0);
    if (!Arrays.equals(sums, calculated)) {
      throw new IOException("Delivery chunk checksum mismatch");
    }
    incoming.beforeAppend(bytes.length, sums.length);
    check(); // Lease/epoch may have changed while append-rate admission waited.
    write(data, bytes);
    write(crc, sums);
    check();
    incoming.appended(bytes.length, sums.length);
    received += bytes.length;
  }

  public synchronized void finish() throws IOException {
    check();
    grant.requirePipelineIntent(intent);
    if (verified || received != intent.getCapacity().getNumBytes()) {
      throw new IOException("Delivery quarantine is incomplete or already verified");
    }
    data.force(true);
    crc.force(true);
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException(impossible);
    }
    try (var input = new DataInputStream(Files.newInputStream(directory.resolve("data"),
        LinkOption.NOFOLLOW_LINKS));
        var checksums = new DataInputStream(Files.newInputStream(directory.resolve("meta"),
            LinkOption.NOFOLLOW_LINKS))) {
      var header = BlockMetadataHeader.readHeader(checksums);
      if (header.getVersion() != BlockMetadataHeader.DATACENTER_ASYNC_VERSION
          || !Arrays.equals(header.getChecksum().getHeader(), intent.getChecksum().getHeader())) {
        throw new IOException("Delivery metadata header changed during staging");
      }
      byte[] chunk = new byte[intent.getChecksum().getBytesPerChecksum()];
      long remaining = received;
      while (remaining > 0) {
        check();
        int length = (int) Math.min(chunk.length, remaining);
        input.readFully(chunk, 0, length);
        byte[] actual = new byte[4];
        byte[] expected = new byte[4];
        checksums.readFully(expected);
        intent.getChecksum().calculateChunkedSums(chunk, 0, length, actual, 0);
        if (!Arrays.equals(expected, actual)) {
          throw new IOException("Delivery disk checksum mismatch");
        }
        digest.update(chunk, 0, length);
        remaining -= length;
      }
      if (input.read() != -1 || checksums.read() != -1
          || !MessageDigest.isEqual(digest.digest(), grant.getClaims().getContentDigest())) {
        throw new IOException("Delivery disk content differs from signed expected SHA/length");
      }
    }
    check();
    writePrivate(directory.resolve("verified"), grant.getClaims().getContentDigest());
    forceDirectory(directory);
    check();
    verified = true;
  }

  /** Every native publication effect retains the counted current-epoch lease. */
  public synchronized void checkPublication() throws IOException {
    check();
    grant.requirePipelineIntent(intent);
    if (!verified || grant.getClaims().getPurpose() != org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT) {
      throw new IOException("Only an exact verified sealed copy may enter native inventory");
    }
  }

  public synchronized DatacenterAsyncReplicaState publicationState() throws IOException {
    checkPublication();
    var member = intent.getMembers().get(0);
    return DatacenterAsyncReplicaState.importedFinalized(grant,
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
            member.getDatanodeUuid(), member.getStorageId()), intent.getChecksum());
  }

  /** Verified read-only prefix label only; this does NOT publish into native inventory. */
  public synchronized DatacenterAsyncReplicaState prefixPublicationState() throws IOException {
    checkPrefixPublication();
    var member = intent.getMembers().get(0);
    return DatacenterAsyncReplicaState.importedPrefix(grant,
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
            member.getDatanodeUuid(), member.getStorageId()), intent.getChecksum());
  }

  public synchronized void checkPrefixPublication() throws IOException {
    check();
    grant.requirePipelineIntent(intent);
    if (!verified || grant.getClaims().getPurpose() != org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT) {
      throw new IOException("Read-only prefix requires its own exact verified copy grant");
    }
  }

  /** Shared transaction checks preserve distinct prefix14 and sealed11 proof roles. */
  public synchronized void checkCopyPublication() throws IOException {
    if (grant.getClaims().getPurpose() == org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT) {
      checkPrefixPublication();
    } else {
      checkPublication();
    }
  }

  public synchronized DatacenterAsyncReplicaState copyPublicationState() throws IOException {
    checkCopyPublication();
    return grant.getClaims().getPurpose() == org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT
            ? prefixPublicationState() : publicationState();
  }

  public synchronized DatacenterAsyncReplicaState prepareOriginalSealedReplacement(
      DatacenterAsyncReplicaState previous) throws IOException {
    checkPublication(); // Only full sealed grant11, never prefix14 or a packet writer.
    return previous.repairedOriginalSealedCopy(grant, intent);
  }

  public synchronized DatacenterAsyncReplicaState prepareSealedRepair(
      DatacenterAsyncReplicaState previous) throws IOException {
    checkPublication();
    return previous.repairedSealedCopy(grant, intent);
  }

  public synchronized void requireExistingCopy(DatacenterAsyncReplicaState previous)
      throws IOException {
    checkCopyPublication();
    if (previous.isImportedPrefix()) {
      requireExistingPrefix(previous);
    } else {
      previous.requireImportedInspection(grant, intent);
    }
  }

  public synchronized FinalizedReplica prepareCopyNativeSource() throws IOException {
    checkCopyPublication();
    return prepareNativeFiles();
  }

  public synchronized void requireExistingPrefix(DatacenterAsyncReplicaState state)
      throws IOException {
    checkPrefixPublication();
    state.requireImportedPrefixInspection(grant, intent);
  }

  /** Native prefix publication has no finalized receipt and does not close the source writer. */
  public synchronized void publishPrefix(DataNode dn) throws IOException {
    checkPrefixPublication();
    dn.getFSDataset().publishDatacenterAsyncPrefix(this);
    checkPrefixPublication();
    recordPublication();
  }

  synchronized byte[] publishPrefixReceipt(DataNode dn, String observation, long deadline)
      throws IOException {
    publishPrefix(dn);
    checkPrefixPublication();
    var member = intent.getMembers().get(0);
    var claims = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .deliveryPrefixReceipt(intent, grant.getClaims().getContentDigest(),
            new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
                member.getDatanodeUuid(), member.getStorageId(), observation));
    return dn.getBlockPoolTokenSecretManager().get(intent.getCapacity().getBlockPoolId())
        .generateDatacenterAsyncPrefixDeliveryReceipt(claims, grant, deadline);
  }

  public synchronized FinalizedReplica preparePrefixNativeSource() throws IOException {
    checkPrefixPublication();
    return prepareNativeFiles();
  }

  /**
   * Check both identities and actual staged bytes against the previously published prefix.
   * No label is written and no READ/receipt is published by this preparation operation.
   */
  public synchronized DatacenterAsyncReplicaState preparePrefixReplacement(
      DatacenterAsyncReplicaState previous) throws IOException {
    checkPrefixPublication();
    return prepareCopyReplacement(previous);
  }

  public synchronized DatacenterAsyncReplicaState prepareCopyReplacement(
      DatacenterAsyncReplicaState previous) throws IOException {
    checkCopyPublication();
    if (previous == null) {
      throw new IOException("Prefix replacement requires its exact previous local version");
    }
    var member = intent.getMembers().get(0);
    var next = previous.nextImportedCopy(grant,
        new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
            member.getDatanodeUuid(), member.getStorageId()), intent.getChecksum());
    final MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException(unavailable);
    }
    try (var input = new DataInputStream(Files.newInputStream(directory.resolve("data"),
        LinkOption.NOFOLLOW_LINKS))) {
      byte[] buffer = new byte[64 * 1024];
      long left = previous.getVisiblePrefix();
      while (left > 0) {
        checkCopyPublication();
        int count = (int) Math.min(buffer.length, left);
        input.readFully(buffer, 0, count);
        digest.update(buffer, 0, count);
        left -= count;
      }
    }
    if (!MessageDigest.isEqual(digest.digest(), previous.getVisibleHash())) {
      throw new IOException("Staged copy rewrites previously published prefix bytes");
    }
    checkCopyPublication();
    return next;
  }

  public org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi publicationVolume() {
    return volume.getVolume();
  }

  /** Private native-named source, never placed in ReplicaMap before durable label/evidence. */
  public synchronized FinalizedReplica prepareNativeSource() throws IOException {
    checkPublication();
    return prepareNativeFiles();
  }

  private FinalizedReplica prepareNativeFiles() throws IOException {
    var block = intent.getCapacity();
    Path nativeDir = directory.resolve("native");
    Files.createDirectory(nativeDir, PosixFilePermissions.asFileAttribute(
        PosixFilePermissions.fromString("rwx------")));
    Files.copy(directory.resolve("data"), nativeDir.resolve(block.getBlockName()));
    Files.copy(directory.resolve("meta"), nativeDir.resolve(DatanodeUtil.getMetaName(
        block.getBlockName(), block.getGenerationStamp())));
    Files.setPosixFilePermissions(nativeDir.resolve(block.getBlockName()),
        PosixFilePermissions.fromString("rw-------"));
    Files.setPosixFilePermissions(nativeDir.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
        block.getGenerationStamp())), PosixFilePermissions.fromString("rw-------"));
    check();
    grant.requirePipelineIntent(intent);
    return new FinalizedReplica(block.getLocalBlock(), volume.getVolume(), nativeDir.toFile());
  }

  public synchronized void persistPublication(DatacenterAsyncReplicaStateStore store)
      throws IOException {
    checkPublication();
    store.write(publicationState());
    checkPublication();
  }

  synchronized byte[] publishFinalized(DataNode dn, String observation, long deadline)
      throws IOException {
    checkPublication();
    dn.getFSDataset().publishDatacenterAsyncDelivery(this);
    checkPublication();
    recordPublication();
    dn.notifyNamenodeReceivedBlock(intent.getCapacity(), null,
        intent.getMembers().get(0).getStorageId(), false);
    return finalizedReceipt(dn, observation, deadline);
  }

  private void recordPublication() throws IOException {
    DatacenterAsyncStagingPublication.record(directory);
    published = true;
  }

  private synchronized byte[] finalizedReceipt(DataNode dn, String observation, long deadline)
      throws IOException {
    checkPublication();
    var member = intent.getMembers().get(0);
    var claim = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .deliveryFinalizedReceipt(intent, grant.getClaims().getContentDigest(),
            new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target(
                member.getDatanodeUuid(), member.getStorageId(), observation));
    return dn.getBlockPoolTokenSecretManager().get(intent.getCapacity().getBlockPoolId())
        .generateDatacenterAsyncDeliveryReceipt(claim, grant, deadline);
  }

  public synchronized boolean isVerified() {
    return verified;
  }
  public Path getDirectory() {
    return directory;
  }
  private void check() throws IOException {
    if (closed || cancelled || lease == null) {
      throw new IOException("Delivery staging operation is no longer active");
    }
    lease.check();
    if (incoming != null) {
      incoming.check();
    }
  }
  private static FileChannel channel(Path path) throws IOException {
    return FileChannel.open(path, java.util.EnumSet.of(StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE), PosixFilePermissions.asFileAttribute(
            PosixFilePermissions.fromString("rw-------")));
  }
  private static void write(FileChannel channel, byte[] bytes) throws IOException {
    ByteBuffer buffer = ByteBuffer.wrap(bytes);
    while (buffer.hasRemaining()) {
      channel.write(buffer);
    }
  }
  private static void writePrivate(Path path, byte[] bytes) throws IOException {
    try (var output = channel(path)) {
      write(output, bytes);
      output.force(true);
    }
  }
  private static void forceDirectory(Path path) throws IOException {
    try (var channel = FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      channel.force(true);
    }
  }
  private void closeChannels() throws IOException {
    try {
      if (data != null) {
        data.close();
      }
    } finally {
      if (crc != null) {
        crc.close();
      }
    }
  }
  private void cleanup() throws IOException {
    Path parent = requireParent(directory);
    for (String name : new String[]{"verified", "data", "meta", "intent"}) {
      Files.deleteIfExists(directory.resolve(name));
    }
    Files.deleteIfExists(directory);
    forceDirectory(parent);
  }
  /**
   * Release only private duplicate payload after a successful native publication.
   * Caller owns the stage; this primitive supplies no publication/epoch authority.
   * Keep intent/verified facts. Never traverse directories or touch native inventory.
   */
  static void cleanupPublishedPayload(Path directory) throws IOException {
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Published staging directory is unavailable or unsafe");
    }
    Path nativeDir = directory.resolve("native");
    if (Files.exists(nativeDir, LinkOption.NOFOLLOW_LINKS)) {
      if (!Files.isDirectory(nativeDir, LinkOption.NOFOLLOW_LINKS)) {
        throw new IOException("Published staging native path is unsafe");
      }
      try (var entries = Files.newDirectoryStream(nativeDir)) {
        if (entries.iterator().hasNext()) {
          throw new IOException("Published staging still contains native recovery pieces");
        }
      }
    }
    // Preflight both pieces before unlink. A partial previous cleanup is idempotent.
    for (String name : new String[]{"data", "meta"}) {
      Path piece = directory.resolve(name);
      if (Files.exists(piece, LinkOption.NOFOLLOW_LINKS)
          && (!Files.isRegularFile(piece, LinkOption.NOFOLLOW_LINKS)
              || ((Number) Files.getAttribute(piece, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
                  .longValue() != 1)) {
        throw new IOException("Published staging payload is not a private regular file");
      }
    }
    for (String name : new String[]{"data", "meta"}) {
      Files.deleteIfExists(directory.resolve(name));
    }
    Files.deleteIfExists(nativeDir); // Empty only; never recursively delete retained pieces.
    forceDirectory(directory);
  }
  void abortTransport() throws IOException {
    cancelled = true;
    if (transport != null) {
      transport.close();
    }
  }
  @Override
  public synchronized void close() throws IOException {
    if (closed) {
      return;
    }
    closed = true;
    try {
      closeChannels();
      if (!verified) {
        cleanup();
      } else if (published) {
        cleanupHook.before(directory);
        cleanupPublishedPayload(directory);
      }
    } finally {
      try {
        lease.close();
        try {
          volume.close();
        } finally {
          removeOwner.run();
        }
      } finally {
        if (incoming != null) {
          incoming.close();
        }
      }
    }
  }
}
