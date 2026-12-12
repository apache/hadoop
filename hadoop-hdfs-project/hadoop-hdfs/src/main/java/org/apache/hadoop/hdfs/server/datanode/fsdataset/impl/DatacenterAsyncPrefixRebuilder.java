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

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard;
import org.apache.hadoop.util.DataChecksum;

/** Rebuild checksums without truncating or replacing raw data,including unconfirmed tail. */
final class DatacenterAsyncPrefixRebuilder {
  interface Hook {
    void at(String phase) throws IOException;
  }
  private static volatile Hook hook = phase -> { };
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }
  private DatacenterAsyncPrefixRebuilder() {
  }

  static ProtectedPrefixEvidence rebuild(LocalReplica source, ExtendedBlock requested,
      DatacenterAsyncReplicaState known, boolean sync, long deadline, Guard authority)
      throws IOException {
    check(authority, deadline);
    ExtendedBlock recorded = known.getBlock();
    if (!recorded.getBlockPoolId().equals(requested.getBlockPoolId())
        || recorded.getBlockId() != requested.getBlockId()
        || recorded.getGenerationStamp() != requested.getGenerationStamp()
        || source.getBlockId() != recorded.getBlockId()
        || source.getGenerationStamp() != recorded.getGenerationStamp()) {
      throw new IOException("Protected repair block/version mismatch");
    }
    Path data = source.getBlockFile().toPath();
    Path metadata = source.getMetaFile().toPath();
    BasicFileAttributes before = Files.readAttributes(data, BasicFileAttributes.class,
        LinkOption.NOFOLLOW_LINKS);
    if (!before.isRegularFile() || Files.isSymbolicLink(metadata)
        || requested.getNumBytes() <= 0 || requested.getNumBytes() > known.getVisiblePrefix()
        || before.size() < known.getVisiblePrefix()
        || before.size() > known.getMaximumLength()
        || (known.isFinalized() && before.size() != known.getVisiblePrefix())) {
      throw new IOException("Protected raw data does not cover the retained prefix/version");
    }
    Path temporary = Files.createTempFile(requireParent(metadata), ".async-prefix-repair-", ".tmp",
        PosixFilePermissions.asFileAttribute(Files.exists(metadata, LinkOption.NOFOLLOW_LINKS)
            ? Files.getPosixFilePermissions(metadata)
            : PosixFilePermissions.fromString("rw-------")));
    DataChecksum crc = known.getChecksum();
    Map<Long, MessageDigest> hashes = new LinkedHashMap<>();
    try {
      for (long bound : new long[]{known.getVisiblePrefix(), known.getDurablePrefix(),
          requested.getNumBytes()}) {
        hashes.put(bound, MessageDigest.getInstance("SHA-256"));
      }
    } catch (NoSuchAlgorithmException impossible) {
      Files.deleteIfExists(temporary);
      throw new IOException("SHA-256 unavailable", impossible);
    }
    byte[] visibleChecksum = null;
    Map<Long, byte[]> digests = new LinkedHashMap<>();
    try {
      try (FileChannel input = FileChannel.open(data, StandardOpenOption.READ,
          LinkOption.NOFOLLOW_LINKS);
          FileChannel output = FileChannel.open(temporary, StandardOpenOption.WRITE,
              LinkOption.NOFOLLOW_LINKS);
          DataOutputStream checksums = new DataOutputStream(new BufferedOutputStream(
              Channels.newOutputStream(output)))) {
        checksums.writeShort(BlockMetadataHeader.DATACENTER_ASYNC_VERSION);
        known.getChecksum().writeHeader(checksums);
        byte[] bytes = new byte[64 * 1024];
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        long position = 0;
        int chunkBytes = 0;
        while (true) {
          check(authority, deadline);
          buffer.clear();
          int count = input.read(buffer);
          if (count < 0) {
            break;
          }
          for (Map.Entry<Long, MessageDigest> hash : hashes.entrySet()) {
            if (position < hash.getKey()) {
              hash.getValue().update(bytes, 0, (int) Math.min(count, hash.getKey() - position));
            }
          }
          int offset = 0;
          while (offset < count) {
            int length = Math.min(count - offset, crc.getBytesPerChecksum() - chunkBytes);
            if (position < known.getVisiblePrefix()) {
              length = (int) Math.min(length, known.getVisiblePrefix() - position);
            }
            crc.update(bytes, offset, length);
            offset += length;
            chunkBytes += length;
            position += length;
            if (position == known.getVisiblePrefix()) {
              visibleChecksum = new byte[4];
              crc.writeValue(visibleChecksum, 0, false);
            }
            if (chunkBytes == crc.getBytesPerChecksum()) {
              crc.writeValue(checksums, true);
              chunkBytes = 0;
            }
          }
        }
        if (position != before.size() || visibleChecksum == null) {
          throw new IOException("Protected source length changed during checksum reconstruction");
        }
        if (chunkBytes != 0) {
          crc.writeValue(checksums, true);
        }
        for (Map.Entry<Long, MessageDigest> hash : hashes.entrySet()) {
          digests.put(hash.getKey(), hash.getValue().digest());
        }
        if (!MessageDigest.isEqual(known.getVisibleHash(),
            digests.get(known.getVisiblePrefix())) || !MessageDigest.isEqual(known.getDurableHash(),
                digests.get(known.getDurablePrefix()))) {
          throw new IOException("Protected data hash changed; refusing metadata repair");
        }
        BasicFileAttributes after = Files.readAttributes(data, BasicFileAttributes.class,
            LinkOption.NOFOLLOW_LINKS);
        if (after.size() != before.size() || !Objects.equals(after.fileKey(), before.fileKey())) {
          throw new IOException("Protected raw data identity changed during recovery");
        }
        check(authority, deadline);
        checksums.flush();
        output.force(true);
      }
      hook.at("afterTemporaryChecksumSync");
      check(authority, deadline);
      if (sync) {
        try (FileChannel input = FileChannel.open(data, StandardOpenOption.WRITE,
            LinkOption.NOFOLLOW_LINKS)) {
          input.force(true); // No CREATE/TRUNCATE option:never rewrite raw bytes.
        }
      }
      check(authority, deadline);
      Files.move(temporary, metadata, StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      hook.at("afterChecksumRename");
      check(authority, deadline);
      DatacenterAsyncReplicaVerifier.syncLocation(source, requested.getBlockPoolId());
      check(authority, deadline);
      return new ProtectedPrefixEvidence(requested, known, before.size(),
          digests.get(requested.getNumBytes()), visibleChecksum, sync);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  private static void check(Guard authority, long deadline) throws IOException {
    authority.check();
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
  }
}
