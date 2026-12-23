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

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.DatanodeUtil;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence;
import org.apache.hadoop.util.DataChecksum;

/** Exact prefix in private files with its OWN last-chunk CRC, never a hardlink to live RBW. */
final class DatacenterAsyncPrefixSnapshot {
  private DatacenterAsyncPrefixSnapshot() { }

  static FinalizedReplica copy(LocalReplica source, ExtendedBlock prefix, DataChecksum checksum,
      byte[] expected, Path directory, long deadline, ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    Path bytes = directory.resolve(prefix.getBlockName());
    Path meta = directory.resolve(DatanodeUtil.getMetaName(prefix.getBlockName(),
        prefix.getGenerationStamp()));
    var mode = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
    Files.createFile(bytes, mode);
    Files.createFile(meta, mode);
    try (var input = new DataInputStream(source.getDataInputStream(0));
        var data = new BufferedOutputStream(Files.newOutputStream(bytes, StandardOpenOption.WRITE));
        var sums = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(meta,
            StandardOpenOption.WRITE)))) {
      sums.writeShort(BlockMetadataHeader.DATACENTER_ASYNC_VERSION);
      checksum.writeHeader(sums);
      byte[] chunk = new byte[checksum.getBytesPerChecksum()];
      long left = prefix.getNumBytes();
      while (left > 0) {
        authority.check();
        DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
        int count = (int) Math.min(left, chunk.length);
        input.readFully(chunk, 0, count);
        data.write(chunk, 0, count);
        checksum.reset();
        checksum.update(chunk, 0, count);
        sums.writeInt((int) checksum.getValue());
        left -= count;
      }
    }
    authority.check();
    var result = new FinalizedReplica(prefix.getLocalBlock(), source.getVolume(),
        directory.toFile());
    byte[] actual = DatacenterAsyncReplicaVerifier.verify(result, prefix, false, deadline,
        BlockMetadataHeader.DATACENTER_ASYNC_VERSION, checksum);
    if (!MessageDigest.isEqual(expected, actual)) {
      throw new IOException("Captured prefix changed expected confirmed content");
    }
    authority.check();
    return result;
  }
}
