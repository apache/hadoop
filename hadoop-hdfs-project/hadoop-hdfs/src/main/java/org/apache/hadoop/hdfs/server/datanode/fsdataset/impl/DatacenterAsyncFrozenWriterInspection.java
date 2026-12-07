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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.util.Objects;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard;

/** Read-only physical primitive. Caller owns native locks, pin, barrier and fresh authority. */
final class DatacenterAsyncFrozenWriterInspection {
  private DatacenterAsyncFrozenWriterInspection() { }

  static byte[] inspect(LocalReplica source, DatacenterAsyncWriterRecovery head,
      DatacenterAsyncReplicaState known, long cut, long deadline, Guard authority)
      throws IOException {
    authority.check();
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    var intent = head.getSource().getPipelineIntent();
    known.requireFrozenWriterIntent(intent);
    var block = intent.getCapacity();
    if (source.getBlockId() != block.getBlockId()
        || source.getGenerationStamp() != block.getGenerationStamp()
        || !source.getStorageUuid().equals(known.getStorageId())
        || cut < head.getAcknowledged() || cut < known.getVisiblePrefix()
        || cut > head.getSent()) {
      throw new IOException("Frozen writer cut changes identity or violates acknowledged bounds");
    }
    Path data = source.getBlockFile().toPath();
    Path meta = source.getMetaFile().toPath();
    var before = attributes(data);
    var sums = attributes(meta);
    if (before.size() < cut || before.size() > head.getSent()
        || before.size() > known.getMaximumLength()) {
      throw new IOException("Frozen physical bytes do not cover the declared recovery cut");
    }
    var physical = new ExtendedBlock(block);
    physical.setNumBytes(before.size());
    // Full CRC check includes the unconfirmed tail: corruption there conservatively refuses.
    byte[] digest = DatacenterAsyncReplicaVerifier.verifyPrefix(source, physical, cut, false,
        deadline, known, authority);
    var prefix = head.getPrefix();
    if (prefix != null) {
      var record = prefix.toProto();
      checkCut(source, physical, record.getVisibleLength(), record.getVisibleDigest().toByteArray(),
          known, cut, deadline, authority);
      checkCut(source, physical, record.getDurableLength(), record.getDurableDigest().toByteArray(),
          known, cut, deadline, authority);
    }
    authority.check();
    DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    requireUnchanged(before, attributes(data));
    requireUnchanged(sums, attributes(meta));
    return digest; // No fsync, truncate, STATE write, inventory publication, or receipt.
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static void checkCut(LocalReplica source, ExtendedBlock physical, long floor,
      byte[] expected, DatacenterAsyncReplicaState known, long cut, long deadline, Guard authority)
      throws IOException {
    if (floor > cut) {
      throw new IOException("Recovery cut regresses the committed namespace prefix");
    }
    if (floor > 0 && !MessageDigest.isEqual(expected, DatacenterAsyncReplicaVerifier.verifyPrefix(
        source, physical, floor, false, deadline, known, authority))) {
      throw new IOException("Frozen DATA differs from the committed namespace prefix");
    }
  }

  private static BasicFileAttributes attributes(Path path) throws IOException {
    var value = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!value.isRegularFile() || value.fileKey() == null
        || ((Number) Files.getAttribute(path, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
            .longValue() != 1) {
      throw new IOException("Frozen inspection requires an owned regular non-hardlinked pair");
    }
    return value;
  }

  private static void requireUnchanged(BasicFileAttributes before, BasicFileAttributes after)
      throws IOException {
    if (before.size() != after.size() || !Objects.equals(before.fileKey(), after.fileKey())
        || !before.lastModifiedTime().equals(after.lastModifiedTime())) {
      throw new IOException("Frozen physical pair changed during inspection");
    }
  }
}
