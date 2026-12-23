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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus.Phase;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState;
import org.apache.hadoop.hdfs.server.datanode.DatanodeUtil;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard;

/** Native pool-lock-owned, permanent exclusion and private pair move. No unlink or release. */
final class DatacenterAsyncRetirementMover {
  interface Hook {
    void at(String phase) throws IOException;
  }
  private static volatile Hook hook = phase -> { };

  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }

  private DatacenterAsyncRetirementMover() { }

  static void quarantine(DataNode dn, ReplicaMap map, DatacenterAsyncRetirementCommand command,
      VerifiedAsyncProof grant, long deadline, Guard authority) throws IOException {
    var intent = command.getTarget().getIntent();
    var block = intent.getCapacity();
    String pool = block.getBlockPoolId();
    var member = intent.getMembers().get(0);
    Guard check = () -> {
      authority.check();
      grant.requireRetirementCommand(command);
      DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    };
    check.check();
    try (var references = dn.getFSDataset().getFsVolumeReferences()) {
      FsVolumeImpl volume = null;
      for (var item : references) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, item);
        if (member.getStorageId().equals(item.getStorageID())) {
          volume = (FsVolumeImpl) item;
        } else if (store != null && (store.hasState(block.getBlockId())
            || store.hasPendingPublication(block.getBlockId()))) {
          throw new IOException("Retirement conflicts with state on another native volume");
        }
      }
      if (volume == null || volume.isTransientStorage()
          || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())) {
        throw new IOException("Retirement requires the exact persistent native volume");
      }
      var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null || store.hasPendingPublication(block.getBlockId())) {
        throw new IOException("Retirement refuses unknown or pending publication state");
      }
      var owned = map.get(pool, block.getBlockId());
      if (owned != null && (!(owned instanceof FinalizedReplica) || owned.getVolume() != volume
          || owned.getGenerationStamp() != block.getGenerationStamp()
          || owned.getNumBytes() != block.getNumBytes())) {
        throw new IOException("Retirement refuses another native physical incarnation");
      }
      File sourceDirectory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool),
          block.getBlockId());
      Path sourceData = sourceDirectory.toPath().resolve(block.getBlockName());
      Path sourceMeta = sourceDirectory.toPath().resolve(DatanodeUtil.getMetaName(
          block.getBlockName(), block.getGenerationStamp()));
      var retired = store.hasRetirement(block.getBlockId())
          ? store.readRetirement(block.getBlockId()) : null;
      DatacenterAsyncReplicaState state;
      Path destination = null;
      if (retired == null) {
        if (owned == null) {
          throw new IOException("Initial retirement needs the exact published native replica");
        }
        state = store.read(block.getBlockId());
      } else {
        state = retired.getState();
        if (!retired.getOperationId().equals(intent.getStreamId())) {
          throw new IOException("Retirement stable operation changed");
        }
      }
      state.requireRetirementCommand(grant, command);
      if (retired != null) {
        destination = store.retirementDirectory(retired);
      }
      Path data = destination == null ? sourceData
          : selectPiece(sourceData, destination.resolve("data"));
      Path meta = destination == null ? sourceMeta
          : selectPiece(sourceMeta, destination.resolve("meta"));
      verify(volume, state, data, meta, check);
      check.check();
      retired = store.prepareRetirement(grant, command);
      hook.at("afterMarker");
      check.check();
      // No ordinary reads/repair can use the pair after this durable marker.
      if (owned != null) {
        map.remove(pool, block.getBlockId());
        volume.getBlockPoolSlice(pool).decrNumBlocks();
      }
      volume.getBlockPoolSlice(pool).protectedWithdraw(block.getBlockId());
      destination = store.retirementDirectory(retired);
      movePiece(sourceData, destination.resolve("data"), check);
      hook.at("afterDataMove");
      movePiece(sourceMeta, destination.resolve("meta"), check);
      hook.at("afterMetaMove");
      verify(volume, state, destination.resolve("data"), destination.resolve("meta"), check);
      check.check();
      // Renames do not free bytes. Keep native disk usage charged; only inventory count changes.
      var pinned = pair(volume, state, destination.resolve("data"), destination.resolve("meta"));
      pinned.getFileIoProvider().dirSyncStrict(volume, sourceDirectory);
      DatacenterAsyncReplicaVerifier.syncLocation(pinned, pool);
      check.check();
      hook.at("afterDirectorySync");
      check.check();
    }
  }

  /** Pool write lock drains quarantine before durable denial. No data-health claim. */
  static void cancel(DataNode dn, ReplicaMap map, DatacenterAsyncRetirementCommand command,
      VerifiedAsyncProof grant, long deadline, Guard authority) throws IOException {
    var intent = command.getTarget().getIntent();
    var block = intent.getCapacity();
    String pool = block.getBlockPoolId();
    var member = intent.getMembers().get(0);
    Guard check = () -> {
      authority.check();
      grant.requireRetirementCancellation(command);
      DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    };
    check.check();
    try (var references = dn.getFSDataset().getFsVolumeReferences()) {
      FsVolumeImpl volume = null;
      for (var item : references) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, item);
        if (member.getStorageId().equals(item.getStorageID())) {
          volume = (FsVolumeImpl) item;
        } else if (store != null && (store.hasState(block.getBlockId())
            || store.hasPendingPublication(block.getBlockId()))) {
          throw new IOException("Cancellation conflicts with state on another native volume");
        }
      }
      if (volume == null || volume.isTransientStorage()
          || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())) {
        throw new IOException("Cancellation requires exact persistent native storage");
      }
      var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
      var owned = map.get(pool, block.getBlockId());
      if (store == null || store.hasRetirement(block.getBlockId())
          || store.hasPendingPublication(block.getBlockId())
          || !(owned instanceof FinalizedReplica) || owned.getVolume() != volume
          || owned.getGenerationStamp() != block.getGenerationStamp()
          || owned.getNumBytes() != block.getNumBytes()) {
        throw new IOException("Cancellation refuses quarantine, pending or unknown native state");
      }
      check.check();
      store.prepareRetirementCancellation(grant, command);
      // Holding this same pool write lock also excludes a previously admitted delayed grant20.
      hook.at("afterCancellationSync");
      check.check();
    }
  }

  /** Dedicated purge capability; initial CRC/SHA verification or journal-backed partial retry. */
  static void reclaim(DataNode dn, ReplicaMap map, DatacenterAsyncRetirementCommand command,
      VerifiedAsyncProof grant, long deadline, Guard authority) throws IOException {
    var intent = command.getTarget().getIntent();
    var block = intent.getCapacity();
    String pool = block.getBlockPoolId();
    var member = intent.getMembers().get(0);
    Guard check = () -> {
      authority.check();
      grant.requireRetirementReclamation(command);
      DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    };
    check.check();
    try (var references = dn.getFSDataset().getFsVolumeReferences()) {
      FsVolumeImpl volume = null;
      for (var item : references) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, item);
        if (member.getStorageId().equals(item.getStorageID())) {
          volume = (FsVolumeImpl) item;
        } else if (store != null && (store.hasState(block.getBlockId())
            || store.hasPendingPublication(block.getBlockId()))) {
          throw new IOException("Reclamation conflicts with another native volume");
        }
      }
      if (volume == null || volume.isTransientStorage()
          || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())) {
        throw new IOException("Reclamation requires exact persistent native storage");
      }
      var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null || !store.hasRetirement(block.getBlockId())
          || store.hasPendingPublication(block.getBlockId())
          || map.get(pool, block.getBlockId()) != null) {
        throw new IOException("Reclamation requires a fully withdrawn retired incarnation");
      }
      Path original = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool), block.getBlockId())
          .toPath();
      for (Path piece : new Path[]{original.resolve(block.getBlockName()), original.resolve(
          DatanodeUtil.getMetaName(block.getBlockName(), block.getGenerationStamp()))}) {
        try {
          Files.readAttributes(piece, java.nio.file.attribute.BasicFileAttributes.class,
              LinkOption.NOFOLLOW_LINKS);
          throw new IOException("Reclamation refuses remaining or duplicate native pieces");
        } catch (java.nio.file.NoSuchFileException absent) {
          // Only the private pair is admitted for this operation.
        }
      }
      var plan = store.retirementReclamation(grant, command);
      if (plan == null) {
        var marker = store.readRetirement(block.getBlockId());
        Path destination = store.inspectRetirementDirectory(marker);
        verify(volume, marker.getState(), destination.resolve("data"), destination.resolve("meta"),
            check);
      }
      check.check();
      store.reclaimRetirement(grant, command, check::check);
      // Recompute logical retained bytes, never apply a retry-sensitive decrement.
      var usage = volume.getBlockPoolSlice(pool).getDfsUsage();
      if (usage instanceof ReplicaCachingGetSpaceUsed) {
        if (!((ReplicaCachingGetSpaceUsed) usage).refreshProtectedUsage()) {
          throw new IOException("Protected reclamation accounting is unavailable");
        }
      }
      // Other backends retain their periodic physical-directory accounting contract.
      check.check();
    }
  }

  /** Pool read lock and current epoch lease held by callers. No sync or mutation. */
  static org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus inspect(
      DataNode dn, ReplicaMap map, DatacenterAsyncRetirementCommand command,
      VerifiedAsyncProof grant, long deadline, Guard authority) throws IOException {
    var scope = command.getTarget();
    var block = scope.getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    var member = scope.getIntent().getMembers().get(0);
    Guard check = () -> {
      authority.check();
      grant.requireRetirementStatus(command);
      DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
    };
    check.check();
    try (var references = dn.getFSDataset().getFsVolumeReferences()) {
      FsVolumeImpl volume = null;
      for (var item : references) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, item);
        if (member.getStorageId().equals(item.getStorageID())) {
          volume = (FsVolumeImpl) item;
        } else if (store != null && (store.hasState(block.getBlockId())
            || store.hasPendingPublication(block.getBlockId()))) {
          throw new IOException("Retirement status conflicts with another native volume");
        }
      }
      if (volume == null || volume.isTransientStorage()
          || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())) {
        throw new IOException("Retirement status requires the exact native storage");
      }
      var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null || store.hasPendingPublication(block.getBlockId())) {
        throw new IOException("Retirement status refuses unknown/pending state");
      }
      var owned = map.get(pool, block.getBlockId());
      if (owned != null && (!(owned instanceof FinalizedReplica) || owned.getVolume() != volume
          || owned.getGenerationStamp() != block.getGenerationStamp()
          || owned.getNumBytes() != block.getNumBytes())) {
        throw new IOException("Retirement status native incarnation changed");
      }
      Path nativeDirectory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool),
          block.getBlockId()).toPath();
      Path data = nativeDirectory.resolve(block.getBlockName());
      Path meta = nativeDirectory.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
          block.getGenerationStamp()));
      var retired = store.hasRetirement(block.getBlockId())
          ? store.readRetirement(block.getBlockId()) : null;
      var state = retired == null ? store.read(block.getBlockId()) : retired.getState();
      state.requireRetirementStatus(grant, command);
      var phase = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus
          .Phase.PUBLISHED;
      byte[] first = new byte[32];
      if (retired != null) {
        if (!retired.getOperationId().equals(scope.getIntent().getStreamId())) {
          throw new IOException("Retirement status stable operation changed");
        }
        Path directory = store.inspectRetirementDirectory(retired);
        data = selectPiece(data, directory.resolve("data"));
        meta = selectPiece(meta, directory.resolve("meta"));
        boolean dataMoved = data.equals(directory.resolve("data"));
        boolean metaMoved = meta.equals(directory.resolve("meta"));
        first = retired.getAuthorizationDigest();
        phase = dataMoved ? (metaMoved ? Phase.QUARANTINED : Phase.DATA_MOVED)
            : (metaMoved ? Phase.META_MOVED : Phase.PREPARED);
      }
      byte[] actual = DatacenterAsyncReplicaVerifier.verifyAdmitted(pair(volume, state, data, meta),
          block, false, state, check);
      if (!MessageDigest.isEqual(actual, scope.getContentDigest())) {
        throw new IOException("Retirement status physical content changed");
      }
      check.check();
      return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus(
          command, phase, owned != null, first);
    }
  }

  private static Path selectPiece(Path source, Path retired) throws IOException {
    boolean original = Files.exists(source, LinkOption.NOFOLLOW_LINKS);
    boolean moved = Files.exists(retired, LinkOption.NOFOLLOW_LINKS);
    if (original == moved) {
      throw new IOException("Retirement piece is missing or conflicts with a retained piece");
    }
    return original ? source : retired;
  }

  private static void movePiece(Path source, Path retired, Guard check) throws IOException {
    check.check();
    if (selectPiece(source, retired).equals(source)) {
      Files.move(source, retired, StandardCopyOption.ATOMIC_MOVE);
    }
    check.check();
  }

  private static FinalizedReplica pair(FsVolumeImpl volume, DatacenterAsyncReplicaState state,
      Path data, Path meta) throws IOException {
    if (!Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS)
        || !Files.isRegularFile(meta, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Retirement requires two regular native files");
    }
    return new FinalizedReplica(state.getBlock().getLocalBlock(), volume,
        requireParent(data).toFile()) {
      @Override
      public File getBlockFile() {
        return data.toFile();
      }
      @Override
      public File getMetaFile() {
        return meta.toFile();
      }
    };
  }

  private static void verify(FsVolumeImpl volume, DatacenterAsyncReplicaState state, Path data,
      Path meta, Guard check) throws IOException {
    byte[] actual = DatacenterAsyncReplicaVerifier.verifyAdmitted(pair(volume, state, data, meta),
        state.getBlock(), true, state, check);
    if (!MessageDigest.isEqual(actual, state.getVisibleHash())) {
      throw new IOException("Retirement physical pair differs from its sealed STATE");
    }
  }
}
