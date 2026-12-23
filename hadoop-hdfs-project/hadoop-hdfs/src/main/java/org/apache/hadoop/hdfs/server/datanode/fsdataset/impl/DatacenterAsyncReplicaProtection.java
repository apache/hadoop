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

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.ReplicaInfo;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncStorageLayout;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.LengthInputStream;

/** Conservative local classification only; never a native mutation permission. */
final class DatacenterAsyncReplicaProtection {
  private DatacenterAsyncReplicaProtection() {
  }

  static boolean metadataIsProtected(File metadata) throws IOException {
    if (metadata == null || !metadata.isFile() || metadata.length() < 2) {
      return false;
    }
    try (DataInputStream input = new DataInputStream(Files.newInputStream(metadata.toPath(),
        LinkOption.NOFOLLOW_LINKS))) {
      return input.readShort() == BlockMetadataHeader.DATACENTER_ASYNC_VERSION;
    }
  }

  static boolean isProtected(String pool, ReplicaInfo replica) throws IOException {
    if (!(replica instanceof LocalReplica)) {
      return false;
    }
    if (replica.getVolume() != null && replica.getVolume().getBaseURI() != null
        && "file".equals(replica.getVolume().getBaseURI().getScheme())) {
      Path state = new File(replica.getVolume().getBaseURI()).toPath().resolve("current")
          .resolve(pool).resolve("current").resolve(DatacenterAsyncStorageLayout.ROOT)
          .resolve("replicas").resolve("blk_" + replica.getBlockId() + ".state");
      try {
        Files.readAttributes(state, java.nio.file.attribute.BasicFileAttributes.class,
            LinkOption.NOFOLLOW_LINKS);
        return true;
      } catch (java.nio.file.NoSuchFileException absent) {
        // A missing label cannot erase the independent metadata-header signal.
      }
    }
    if (!replica.metadataExists() || replica.getMetadataLength() < 2) {
      return false;
    }
    try (LengthInputStream stream = replica.getMetadataInputStream(0);
        DataInputStream input = new DataInputStream(stream)) {
      return input.readShort() == BlockMetadataHeader.DATACENTER_ASYNC_VERSION;
    }
  }

  static void requireLegacyMutable(String pool, ReplicaInfo replica, String operation)
      throws IOException {
    if (isProtected(pool, replica)) {
      throw new IOException("Protected async replica requires an aware mutation protocol: "
          + operation);
    }
  }
}
