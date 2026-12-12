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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncDeliveryStage;
import org.apache.hadoop.hdfs.server.datanode.DatanodeUtil;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.ReplicaInfo;

/** Pool-lock-owned native prefix publication. A retained marker always means unavailable. */
final class DatacenterAsyncPrefixPublisher {
  interface Hook {
    void at(String phase) throws IOException;
  }
  private static volatile Hook hook = phase -> { };
  static Hook setHookForTests(Hook next) {
    Hook previous = hook;
    hook = java.util.Objects.requireNonNull(next);
    return previous;
  }

  private DatacenterAsyncPrefixPublisher() { }

  static void publish(DataNode dn, ReplicaMap map, DatacenterAsyncDeliveryStage stage)
      throws IOException {
    var first = stage.copyPublicationState();
    var block = first.getBlock();
    String pool = block.getBlockPoolId();
    var volume = (FsVolumeImpl) stage.publicationVolume();
    if (!first.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !first.getStorageId().equals(volume.getStorageID()) || volume.isTransientStorage()) {
      throw new IOException("Prefix publication changes native owner or persistent storage");
    }
    var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
    if (store == null) {
      throw new IOException("Prefix publication needs activated native state");
    }
    var pending = store.hasPendingPublication(block.getBlockId())
        ? store.pendingPrefixPublication(block.getBlockId()) : null;
    ReplicaInfo old = map.get(pool, block.getBlockId());
    var next = first;
    boolean classifiedRepair = false;
    if (pending != null) {
      if (old != null) {
        throw new IOException("Pending prefix must be withdrawn before recovery");
      }
      if (pending.getVisiblePrefix() == block.getNumBytes()
          && pending.isImportedPrefix() == first.isImportedPrefix()) {
        stage.requireExistingCopy(pending);
        next = pending; // Same exact content: keep the historical label, use fresh live authority.
      } else {
        next = stage.prepareCopyReplacement(pending);
      }
    } else if (old == null) {
      if (store.hasState(block.getBlockId())
          && (store.read(block.getBlockId()).isOriginalSealedWriter()
              || (store.read(block.getBlockId()).isImportedCopy()
                  && !store.read(block.getBlockId()).isImportedPrefix()))) {
        next = stage.prepareSealedRepair(store.read(block.getBlockId()));
        classifiedRepair = true;
      } else if (store.hasState(block.getBlockId())
          || volume.getBlockPoolSlice(pool).protectedPendingLocation(block.getBlockId()) != null) {
        throw new IOException("Retained prefix label/files require aware recovery");
      }
    } else {
      if (!(old instanceof FinalizedReplica) || old.getVolume() != volume) {
        throw new IOException("Prefix cannot replace a native writer or another volume");
      }
      var previous = store.read(block.getBlockId());
      if (old.getGenerationStamp() != block.getGenerationStamp()
          || old.getNumBytes() != previous.getVisiblePrefix()) {
        throw new IOException("Copy cannot replace a different native version");
      }
      if (previous.isOriginalSealedWriter()
          || (previous.isImportedCopy() && !previous.isImportedPrefix()
              && (!old.blockDataExists() || !old.metadataExists()))) {
        next = stage.prepareSealedRepair(previous);
        classifiedRepair = true;
      } else {
        if (!previous.isImportedCopy()) {
          throw new IOException("Copy cannot replace an unclassified native writer");
        }
        byte[] oldHash = DatacenterAsyncReplicaVerifier.verifyAdmitted((LocalReplica) old,
            previous.getBlock(), false, previous, stage::checkCopyPublication);
        if (!MessageDigest.isEqual(oldHash, previous.getVisibleHash())) {
          throw new IOException("Previous native prefix has changed physical content");
        }
        if (old.getNumBytes() == block.getNumBytes()
            && previous.isImportedPrefix() == first.isImportedPrefix()) {
          stage.requireExistingCopy(previous);
          return; // Exact physical retry: preserve files, revision and accounting.
        }
        next = stage.prepareCopyReplacement(previous);
      }
    }
    File destination = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool), block.getBlockId());
    File data = new File(destination, block.getBlockName());
    File meta = new File(destination, DatanodeUtil.getMetaName(block.getBlockName(),
        block.getGenerationStamp()));
    if (old == null && pending == null && !classifiedRepair
        && (data.exists() || meta.exists())) {
      throw new IOException("Prefix refuses to overwrite unclassified native files");
    }
    var source = stage.prepareCopyNativeSource();
    byte[] actual = DatacenterAsyncReplicaVerifier.verifyAdmitted(source, block, true, next,
        stage::checkCopyPublication);
    if (!MessageDigest.isEqual(actual, next.getVisibleHash())) {
      throw new IOException("Native prefix source differs from signed candidate");
    }
    Files.createDirectories(destination.toPath());
    stage.checkCopyPublication();
    long physicalBefore = data.length() + meta.length();
    // Native inventory count follows the map; physical pair bytes include quarantined files.
    map.remove(pool, block.getBlockId());
    volume.getBlockPoolSlice(pool).protectedWithdraw(block.getBlockId());
    if (old != null) {
      volume.getBlockPoolSlice(pool).decrNumBlocks();
    }
    try {
      if (pending == null) {
        store.beginPrefixPublication(next);
      } else {
        store.resumePrefixPublication(pending, next);
      }
      stage.checkCopyPublication();
      Files.move(source.getBlockFile().toPath(), data.toPath(),
          StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      hook.at("afterDataMove");
      stage.checkCopyPublication();
      Files.move(source.getMetaFile().toPath(), meta.toPath(),
          StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      var published = new FinalizedReplica(block.getLocalBlock(), volume, destination);
      DatacenterAsyncReplicaVerifier.syncLocation(published, pool);
      stage.checkCopyPublication();
      store.completePrefixPublication(next);
      stage.checkCopyPublication();
      map.add(pool, published);
      volume.getBlockPoolSlice(pool).protectedPublished(published);
      volume.getBlockPoolSlice(pool).protectedPublicationRecovered(block.getBlockId());
      volume.getBlockPoolSlice(pool).incrNumBlocks();
    } finally {
      // Also charge a data-only move after failure. This is not a persistent backlog ledger.
      long delta = data.length() + meta.length() - physicalBefore;
      if (delta != 0) {
        volume.incDfsUsed(pool, delta);
      }
    }
  }
}
