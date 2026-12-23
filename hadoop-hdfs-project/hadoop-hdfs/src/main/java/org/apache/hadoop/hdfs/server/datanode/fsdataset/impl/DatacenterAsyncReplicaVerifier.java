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
package org.apache.hadoop.hdfs.server.datanode.fsdataset.impl;

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import org.apache.hadoop.fs.ChecksumException;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;

/** Physical bytes/CRC/sync checks only; caller owns native version and authority checks. */
final class DatacenterAsyncReplicaVerifier {
  interface Hook {
    void at(String phase) throws IOException;
  }
  private static volatile Hook hook = phase -> { };

  @org.apache.hadoop.classification.VisibleForTesting
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }

  static void checkDeadline(long deadline) throws IOException {
    if (Time.now() >= deadline || Thread.currentThread().isInterrupted()) {
      throw new IOException("Async replica inspection expired or interrupted");
    }
  }

  static byte[] verify(FinalizedReplica pinned, ExtendedBlock block, boolean sync, long deadline)
      throws IOException {
    return verify(pinned, block, sync, deadline, BlockMetadataHeader.VERSION, null);
  }

  static byte[] verify(FinalizedReplica pinned, ExtendedBlock block, boolean sync, long deadline,
      short expectedMetadataVersion, DataChecksum expectedChecksum) throws IOException {
    return verifyBytes(pinned, block, sync, deadline, expectedMetadataVersion, expectedChecksum,
        null, () -> { });
  }

  static byte[] verifyAdmitted(LocalReplica replica, ExtendedBlock block, boolean sync,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState retained,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    return verifyBytes(replica, block, sync, Long.MAX_VALUE,
        BlockMetadataHeader.DATACENTER_ASYNC_VERSION, retained.getChecksum(), retained, authority);
  }

  static byte[] verifyPrefix(LocalReplica replica, ExtendedBlock physical, long prefix,
      boolean sync, long deadline,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState retained,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    if (prefix < 0 || prefix > physical.getNumBytes()) {
      throw new IOException("Requested prefix is outside flushed physical data");
    }
    return verifyBytes(replica, physical, sync, deadline,
        BlockMetadataHeader.DATACENTER_ASYNC_VERSION, retained.getChecksum(), retained,
        authority, prefix);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static byte[] verifyBytes(LocalReplica pinned, ExtendedBlock block, boolean sync,
      long deadline, short expectedMetadataVersion, DataChecksum expectedChecksum,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState retained,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    return verifyBytes(pinned, block, sync, deadline, expectedMetadataVersion, expectedChecksum,
        retained, authority, block.getNumBytes());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static byte[] verifyBytes(LocalReplica pinned, ExtendedBlock block, boolean sync,
      long deadline, short expectedMetadataVersion, DataChecksum expectedChecksum,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState retained,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority,
      long outputLength)
      throws IOException {
    authority.check();
    final MessageDigest digest;
    final MessageDigest visible;
    final MessageDigest durable;
    try {
      digest = MessageDigest.getInstance("SHA-256");
      visible = MessageDigest.getInstance("SHA-256");
      durable = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException failure) {
      throw new IOException("SHA-256 unavailable", failure);
    }
    try (DataInputStream data = new DataInputStream(new BufferedInputStream(
        org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncRetirementResources
            .track(pinned.getDataInputStream(0))));
        DataInputStream meta = new DataInputStream(new BufferedInputStream(
            org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncRetirementResources
                .track(pinned.getMetadataInputStream(0))))) {
      BlockMetadataHeader header = BlockMetadataHeader.readHeader(meta);
      DataChecksum crc = header.getChecksum();
      if (header.getVersion() != expectedMetadataVersion || crc == null
          || (expectedChecksum != null
              && (expectedChecksum.getChecksumType() != crc.getChecksumType()
                  || expectedChecksum.getBytesPerChecksum() != crc.getBytesPerChecksum()))
          || (crc.getChecksumType() != DataChecksum.Type.CRC32
              && crc.getChecksumType() != DataChecksum.Type.CRC32C)
          || crc.getBytesPerChecksum() <= 0 || crc.getChecksumSize() != 4) {
        throw new IOException("Unsupported/corrupt async replica checksum header");
      }
      byte[] buffer = new byte[64 * 1024];
      long position = 0;
      while (position < block.getNumBytes()) {
        crc.reset();
        long chunk = Math.min((long) crc.getBytesPerChecksum(), block.getNumBytes() - position);
        long left = chunk;
        while (left > 0) {
          checkDeadline(deadline);
          authority.check();
          long partOffset = position + chunk - left;
          int count = (int) Math.min(left, buffer.length);
          data.readFully(buffer, 0, count);
          crc.update(buffer, 0, count);
          if (partOffset < outputLength) {
            digest.update(buffer, 0, (int) Math.min(count, outputLength - partOffset));
          }
          if (retained != null) {
            if (partOffset < retained.getVisiblePrefix()) {
              visible.update(buffer, 0, (int) Math.min(count,
                  retained.getVisiblePrefix() - partOffset));
            }
            if (partOffset < retained.getDurablePrefix()) {
              durable.update(buffer, 0, (int) Math.min(count,
                  retained.getDurablePrefix() - partOffset));
            }
          }
          left -= count;
        }
        if (meta.readInt() != (int) crc.getValue()) {
          throw new ChecksumException("Async finalized replica CRC mismatch", position);
        }
        position += chunk;
      }
      if (data.read() != -1 || meta.read() != -1) {
        throw new IOException("Async replica has trailing data/checksum bytes");
      }
    }
    if (retained != null && (retained.getVisiblePrefix() > block.getNumBytes()
        || !MessageDigest.isEqual(visible.digest(), retained.getVisibleHash())
        || !MessageDigest.isEqual(durable.digest(), retained.getDurableHash()))) {
      throw new IOException("Admitted writer changed an already retained local prefix");
    }
    hook.at("afterHash");
    authority.check();
    checkDeadline(deadline);
    if (sync) {
      hook.at("beforeFileSync");
      syncFile(pinned, new File(pinned.getBlockURI()));
      syncFile(pinned, new File(pinned.getMetadataURI()));
      hook.at("afterFileSync");
      authority.check();
      checkDeadline(deadline);
    }
    return digest.digest();
  }

  static void verifyWriterPlacement(FsVolumeImpl volume,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState sealed, Path destination,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var block = sealed.getBlock();
    var replica = new org.apache.hadoop.hdfs.server.datanode.FinalizedReplica(
        block.getLocalBlock(), volume, destination.toFile());
    verifyAdmitted(replica, block, true, sealed, guard);
    syncLocation(replica, block.getBlockPoolId());
  }

  private static void syncFile(LocalReplica replica, File file) throws IOException {
    // No CREATE or TRUNCATE: disappearing files cannot silently become empty evidence.
    try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE)) {
      replica.getFileIoProvider().sync(replica.getVolume(), channel);
    }
  }

  static void syncLocation(LocalReplica current, String pool) throws IOException {
    FsVolumeImpl volume = (FsVolumeImpl) current.getVolume();
    Path base = new File(volume.getBaseURI()).toPath().toAbsolutePath().normalize();
    Path directory = new File(current.getBlockURI()).getParentFile().toPath()
        .toAbsolutePath().normalize();
    if (!directory.startsWith(base)) {
      throw new IOException("Async replica directory is outside its native volume");
    }
    current.getFileIoProvider().dirSyncStrict(volume, volume.getRbwDir(pool));
    for (Path dir = directory; ; dir = requireParent(dir)) {
      current.getFileIoProvider().dirSyncStrict(volume, dir.toFile());
      if (dir.equals(base)) {
        break;
      }
    }
    hook.at("afterDirectorySync");
  }

  private DatacenterAsyncReplicaVerifier() {
  }
}
