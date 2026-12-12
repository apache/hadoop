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

package org.apache.hadoop.hdfs.server.namenode;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardOpenOption;

import org.apache.hadoop.hdfs.server.blockmanagement.BlockIdManager;
import org.apache.hadoop.hdfs.server.common.Storage.StorageDirectory;
import org.apache.hadoop.hdfs.server.namenode.NNStorage.NameNodeDirType;
import org.apache.hadoop.hdfs.util.AtomicFileOutputStream;

/**
 * Saves allocator high water marks before rollback can discard their journal
 * records. A restarted NameNode imports the reservation after namespace replay.
 */
record RollbackBlockIdReservation(long checkpointTxId, long contiguous,
    long striped, long legacyGeneration, long generation) {
  private static final String FILE = "rollingRollbackBlockIds";
  private static final int VERSION = 1;

  static RollbackBlockIdReservation read(NNStorage storage) throws IOException {
    RollbackBlockIdReservation result = null;
    var dirs = storage.dirIterator(NameNodeDirType.IMAGE);
    while (dirs.hasNext()) {
      File file = reservationFile(dirs.next());
      try (DataInputStream in = new DataInputStream(Files.newInputStream(file.toPath()))) {
        if (in.readInt() != VERSION || in.readInt() != storage.getNamespaceID()) {
          throw new IOException("Invalid allocator reservation for this namespace: " + file);
        }
        var entry = new RollbackBlockIdReservation(
            in.readLong(), in.readLong(), in.readLong(), in.readLong(), in.readLong());
        if (in.read() != -1) {
          throw new IOException("Trailing data in allocator reservation: " + file);
        }
        result = result == null ? entry : result.merge(entry);
      } catch (NoSuchFileException absent) {
        // NameNodes without a rolling rollback have no reservation.
      }
    }
    return result;
  }

  private RollbackBlockIdReservation merge(RollbackBlockIdReservation other) {
    return new RollbackBlockIdReservation(Math.max(checkpointTxId, other.checkpointTxId),
        Math.max(contiguous, other.contiguous), Math.max(striped, other.striped),
        Math.max(legacyGeneration, other.legacyGeneration), Math.max(generation, other.generation));
  }

  static void save(NNStorage storage, long checkpointTxId, BlockIdManager ids)
      throws IOException {
    var dirs = storage.dirIterator(NameNodeDirType.IMAGE);
    if (!dirs.hasNext()) {
      throw new IOException("No image directory for the rollback allocator reservation");
    }
    while (dirs.hasNext()) {
      File file = reservationFile(dirs.next());
      AtomicFileOutputStream atomic = new AtomicFileOutputStream(file);
      DataOutputStream out = new DataOutputStream(atomic);
      try {
        out.writeInt(VERSION);
        out.writeInt(storage.getNamespaceID());
        out.writeLong(checkpointTxId);
        out.writeLong(ids.getLastAllocatedContiguousBlockId());
        out.writeLong(ids.getLastAllocatedStripedBlockId());
        out.writeLong(ids.getLegacyGenerationStamp());
        out.writeLong(ids.getGenerationStamp());
        out.close();
      } catch (IOException | RuntimeException failure) {
        atomic.abort();
        throw failure;
      }
      try (FileChannel dir = FileChannel.open(
          file.getParentFile().toPath(), StandardOpenOption.READ)) {
        dir.force(true);
      }
    }
  }

  private static File reservationFile(StorageDirectory sd) {
    return new File(sd.getCurrentDir(), FILE);
  }

  void apply(BlockIdManager ids) {
    ids.setLastAllocatedContiguousBlockId(
        Math.max(contiguous, ids.getLastAllocatedContiguousBlockId()));
    ids.setLastAllocatedStripedBlockId(Math.max(striped, ids.getLastAllocatedStripedBlockId()));
    ids.setLegacyGenerationStamp(Math.max(legacyGeneration, ids.getLegacyGenerationStamp()));
    ids.setGenerationStampIfGreater(generation);
  }
}
