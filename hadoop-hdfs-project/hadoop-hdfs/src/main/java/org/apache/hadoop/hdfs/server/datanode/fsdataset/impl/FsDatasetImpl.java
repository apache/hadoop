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
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

import javax.management.NotCompliantMBeanException;
import javax.management.ObjectName;
import javax.management.StandardMBean;

import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.HardLink;
import org.apache.hadoop.classification.VisibleForTesting;

import org.apache.hadoop.HadoopIllegalArgumentException;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.ExtendedBlockId;
import org.apache.hadoop.hdfs.server.common.AutoCloseDataSetLock;
import org.apache.hadoop.hdfs.server.common.DataNodeLockManager;
import org.apache.hadoop.hdfs.server.common.DataNodeLockManager.LockLevel;
import org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector;
import org.apache.hadoop.hdfs.server.datanode.DataNodeLayoutSubLockStrategy;
import org.apache.hadoop.hdfs.server.datanode.DataSetLockManager;
import org.apache.hadoop.hdfs.server.datanode.DataSetSubLockStrategy;
import org.apache.hadoop.hdfs.server.datanode.FileIoProvider;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.LocalReplica;
import org.apache.hadoop.hdfs.server.datanode.metrics.DataNodeMetrics;
import org.apache.hadoop.util.AutoCloseableLock;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.BlockListAsLongs;
import org.apache.hadoop.hdfs.protocol.BlockLocalPathInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.RecoveryInProgressException;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState;
import org.apache.hadoop.hdfs.server.common.Storage;
import org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.apache.hadoop.hdfs.server.datanode.metrics.DataNodeMetricHelper;
import org.apache.hadoop.hdfs.server.datanode.DataStorage;
import org.apache.hadoop.hdfs.server.datanode.DatanodeUtil;
import org.apache.hadoop.hdfs.server.datanode.Replica;
import org.apache.hadoop.hdfs.server.datanode.ReplicaAlreadyExistsException;
import org.apache.hadoop.hdfs.server.datanode.ReplicaBuilder;
import org.apache.hadoop.hdfs.server.datanode.ReplicaHandler;
import org.apache.hadoop.hdfs.server.datanode.ReplicaInPipeline;
import org.apache.hadoop.hdfs.server.datanode.ReplicaInfo;
import org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten;
import org.apache.hadoop.hdfs.server.datanode.ReplicaNotFoundException;
import org.apache.hadoop.hdfs.server.datanode.StorageLocation;
import org.apache.hadoop.hdfs.server.datanode.UnexpectedReplicaStateException;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeReference;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaEvidence;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi.ScanInfo;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.LengthInputStream;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ReplicaInputStreams;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.ReplicaOutputStreams;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.VolumeChoosingPolicy;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.RamDiskReplicaTracker.RamDiskReplica;
import org.apache.hadoop.hdfs.server.datanode.metrics.FSDatasetMBean;
import org.apache.hadoop.hdfs.server.protocol.BlockRecoveryCommand.RecoveringBlock;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;
import org.apache.hadoop.hdfs.server.protocol.ReplicaRecoveryInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.hdfs.server.protocol.VolumeFailureSummary;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.MultipleIOException;
import org.apache.hadoop.io.nativeio.NativeIO;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.util.MBeans;
import org.apache.hadoop.util.Daemon;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.DiskChecker.DiskErrorException;
import org.apache.hadoop.util.DiskChecker.DiskOutOfSpaceException;
import org.apache.hadoop.util.Lists;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.util.Timer;

import org.apache.hadoop.util.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**************************************************
 * FSDataset manages a set of data blocks.  Each block
 * has a unique name and an extent on disk.
 *
 ***************************************************/
@InterfaceAudience.Private
class FsDatasetImpl implements FsDatasetSpi<FsVolumeImpl> {
  static final Logger LOG = LoggerFactory.getLogger(FsDatasetImpl.class);
  private final static boolean isNativeIOAvailable;
  private Timer timer;
  static {
    isNativeIOAvailable = NativeIO.isAvailable();
    if (Path.WINDOWS && !isNativeIOAvailable) {
      LOG.warn("Data node cannot fully support concurrent reading"
          + " and writing without native code extensions on Windows.");
    }
  }

  @Override // FsDatasetSpi
  public FsVolumeReferences getFsVolumeReferences() {
    return new FsVolumeReferences(volumes.getVolumes());
  }

  @Override
  public DatanodeStorage getStorage(final String storageUuid) {
    return storageMap.get(storageUuid);
  }

  @Override // FsDatasetSpi
  public StorageReport[] getStorageReports(String bpid)
      throws IOException {
    List<StorageReport> reports;
    // Volumes are the references from a copy-on-write snapshot, so the
    // access on the volume metrics doesn't require an additional lock.
    List<FsVolumeImpl> curVolumes = volumes.getVolumes();
    reports = new ArrayList<>(curVolumes.size());
    for (FsVolumeImpl volume : curVolumes) {
      try (FsVolumeReference ref = volume.obtainReference()) {
        StorageReport sr = new StorageReport(volume.toDatanodeStorage(),
            false,
            volume.getCapacity(),
            volume.getDfsUsed(),
            volume.getAvailable(),
            volume.getBlockPoolUsed(bpid),
            volume.getNonDfsUsed(),
            volume.getMount()
        );
        reports.add(sr);
      } catch (ClosedChannelException e) {
        continue;
      }
    }

    return reports.toArray(new StorageReport[reports.size()]);
  }

  /**
   * A pool write lock also excludes concurrent cross-volume replacement between
   * lookup and hardlink capture. It spans only local capture, never client I/O.
   * Existing native append/truncate hardlink breakage protects the retained pair.
   */
  @Override
  public FinalizedReplicaRead pinFinalizedReplicaRead(ExtendedBlock block, long notAfterMs)
      throws IOException {
    if (block == null || block.getBlockPoolId() == null || block.getGenerationStamp() < 0
        || block.getNumBytes() < 0 || Time.now() >= notAfterMs) {
      throw new IOException("Invalid or expired finalized-read request");
    }
    try (AutoCloseableLock lock = lockManager.writeLock(
        LockLevel.BLOCK_POOl, block.getBlockPoolId())) {
      if (Time.now() >= notAfterMs) {
        throw new IOException("Finalized-read deadline expired waiting for dataset lock");
      }
      ReplicaInfo source = getReplicaInfo(block);
      if (!(source instanceof FinalizedReplica) || source.getState() != ReplicaState.FINALIZED
          || source.getGenerationStamp() != block.getGenerationStamp()
          || source.getNumBytes() != block.getNumBytes()
          || source.getBlockDataLength() != block.getNumBytes()
          || !source.metadataExists() || !(source.getVolume() instanceof FsVolumeImpl)) {
        throw new IOException("Finalized-read version/state/files do not match");
      }
      FsVolumeImpl volume = (FsVolumeImpl) source.getVolume();
      FsVolumeReference reference = volume.obtainReference();
      File directory = null;
      boolean success = false;
      try {
        try {
          directory = Files.createTempDirectory(volume.getTmpDir(block.getBlockPoolId()).toPath(),
              ".autonomous-read-", PosixFilePermissions.asFileAttribute(
                  PosixFilePermissions.fromString("rwx------"))).toFile();
        } catch (UnsupportedOperationException unsupported) {
          throw new IOException("Finalized-read capture requires private POSIX directories",
              unsupported);
        }
        FinalizedReplica pinned = new FinalizedReplica(source, volume, directory);
        hardLinkBlockFiles(source, pinned.getMetaFile(), pinned.getBlockFile());
        if (pinned.getBlockDataLength() != block.getNumBytes() || !pinned.metadataExists()
            || Time.now() >= notAfterMs) {
          throw new IOException("Finalized-read capture expired or files changed");
        }
        FinalizedReplicaRead read = new OwnedFinalizedRead(
            block.getBlockPoolId(), pinned, source, directory, reference);
        success = true;
        return read;
      } finally {
        if (!success) {
          try {
            if (directory != null && !FileUtil.fullyDelete(directory)) {
              LOG.warn("Could not remove failed finalized-read capture {}", directory);
            }
          } finally {
            reference.close();
          }
        }
      }
    }
  }

  @Override
  public FinalizedReplicaRead pinDatacenterAsyncImportedPrefixRead(ExtendedBlock block,
      long deadline) throws IOException {
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, block.getBlockPoolId())) {
      var replica = volumeMap.get(block.getBlockPoolId(), block.getBlockId());
      if (replica == null || !isImportedPrefix(block.getBlockPoolId(), replica)) {
        return null;
      }
      if (replica.getGenerationStamp() != block.getGenerationStamp()) {
        throw new IOException("Imported prefix read requires exact generation");
      }
      return pinFinalizedReplicaRead(new ExtendedBlock(block.getBlockPoolId(),
          new Block(replica)), deadline);
    }
  }

  private boolean isImportedPrefix(String pool, ReplicaInfo replica) throws IOException {
    if (!datanode.isDatacenterAsyncStorageActivated(pool)) {
      return false;
    }
    if (!DatacenterAsyncReplicaProtection.isProtected(pool, replica)) {
      return false;
    }
    var store = datanode.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume());
    if (store == null || store.hasPendingPublication(replica.getBlockId())) {
      throw new IOException("Unclassified or pending protected native read");
    }
    return store.read(replica.getBlockId()).isImportedPrefix();
  }

  private void requireUnpinnedReadAllowed(String pool, ReplicaInfo replica) throws IOException {
    if (replica != null && isImportedPrefix(pool, replica)) {
      throw new IOException("Growing imported prefix requires paired version-pinned read");
    }
  }

  @Override
  public void publishDatacenterAsyncPrefix(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncDeliveryStage stage)
      throws IOException {
    String pool = stage.prefixPublicationState().getBlock().getBlockPoolId();
    long blockId = stage.prefixPublicationState().getBlock().getBlockId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      for (var volume : volumes) {
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (volume != stage.publicationVolume() && store != null
            && (store.hasState(blockId) || store.hasPendingPublication(blockId))) {
          throw new IOException("Prefix has retained state on another native volume");
        }
      }
      DatacenterAsyncPrefixPublisher.publish(datanode, volumeMap, stage);
    }
  }

  @Override
  public FinalizedReplicaRead pinDatacenterAsyncPrefixRead(ExtendedBlock prefix,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext writer,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      byte[] expectedHash, long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    if (prefix == null || writer == null || grant == null || expectedHash == null
        || expectedHash.length != 32 || authority == null || prefix.getNumBytes() <= 0) {
      throw new IOException("Confirmed-prefix capture needs native writer/authority/hash");
    }
    // Same lock order as packet/checkpoint/finalization. No network IO under either lock.
    try (var io = writer.lockIoForCapture(deadline);
        AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
            prefix.getBlockPoolId())) {
      authority.check();
      writer.check();
      var intent = writer.getRequest().getIntent();
      grant.requirePipelineIntent(intent);
      var local = writer.checkpointLocalState();
      local.requireSourceInspection(grant);
      ReplicaInfo nativeSource = getReplicaInfo(prefix);
      var cap = intent.getCapacity();
      if (!(nativeSource instanceof LocalReplica) || nativeSource.getState() != ReplicaState.RBW
          || !(nativeSource.getVolume() instanceof FsVolumeImpl)
          || !prefix.getBlockPoolId().equals(cap.getBlockPoolId())
          || prefix.getBlockId() != cap.getBlockId()
          || prefix.getGenerationStamp() != cap.getGenerationStamp()
          || nativeSource.getGenerationStamp() != prefix.getGenerationStamp()
          || !nativeSource.getStorageUuid().equals(writer.getRequest().getWrite().getStorageId())
          || local.isFinalized() || prefix.getNumBytes() > local.getVisiblePrefix()
          || nativeSource.getNumBytes() > cap.getNumBytes()
          || nativeSource.getBlockDataLength() != nativeSource.getNumBytes()) {
        throw new IOException("Confirmed prefix changes native RBW version/storage/visible bound");
      }
      var source = (LocalReplica) nativeSource;
      var physical = new ExtendedBlock(prefix);
      physical.setNumBytes(source.getNumBytes());
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        authority.check();
        writer.check();
        grant.requirePipelineIntent(intent);
      };
      byte[] actual = DatacenterAsyncReplicaVerifier.verifyPrefix(source, physical,
          prefix.getNumBytes(), false, deadline, local, check);
      if (!java.security.MessageDigest.isEqual(actual, expectedHash)) {
        throw new IOException("Native source differs from requested confirmed prefix hash");
      }
      return snapshotWriterPrefix(source, prefix, local.getChecksum(), expectedHash, deadline,
          check);
    }
  }

  private FinalizedReplicaRead snapshotWriterPrefix(LocalReplica source, ExtendedBlock prefix,
      org.apache.hadoop.util.DataChecksum checksum, byte[] expectedHash, long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check)
      throws IOException {
    FsVolumeImpl volume = (FsVolumeImpl) source.getVolume();
    long reserved;
    try {
      reserved = Math.addExact(prefix.getNumBytes(), Math.addExact(4096,
          Math.multiplyExact(4, 1 + (prefix.getNumBytes() - 1)
              / checksum.getBytesPerChecksum())));
    } catch (ArithmeticException overflow) {
      throw new IOException("Prefix capture reservation overflow", overflow);
    }
    if (volume.getAvailable() < reserved) {
      throw new IOException("Insufficient native volume space for prefix capture");
    }
    FsVolumeReference reference = volume.obtainReference();
    File directory = null;
    boolean success = false;
    volume.reserveSpaceForReplica(reserved);
    try {
      directory = Files.createTempDirectory(volume.getTmpDir(prefix.getBlockPoolId()).toPath(),
          ".async-prefix-send-", PosixFilePermissions.asFileAttribute(
              PosixFilePermissions.fromString("rwx------"))).toFile();
      var captured = DatacenterAsyncPrefixSnapshot.copy(source, prefix, checksum,
          expectedHash, directory.toPath(), deadline, check);
      check.check();
      var read = new ReservedPrefixRead(new OwnedFinalizedRead(prefix.getBlockPoolId(), captured,
          source, directory, reference), volume, reserved);
      success = true;
      return read;
    } finally {
      if (!success) {
        try {
          if (directory != null && !FileUtil.fullyDelete(directory)) {
            LOG.warn("Could not remove failed prefix capture {}", directory);
          }
        } finally {
          volume.releaseReservedSpace(reserved);
          reference.close();
        }
      }
    }
  }

  @Override
  public FinalizedReplicaRead pinDatacenterAsyncFrozenPrefix(ExtendedBlock prefix,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      String storage, byte[] digest, long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check)
      throws IOException {
    var capacity = intent.getCapacity();
    String pool = capacity.getBlockPoolId();
    if (!prefix.equals(capacity)
        || prefix.getGenerationStamp() != capacity.getGenerationStamp()
        || prefix.getNumBytes() <= 0 || prefix.getNumBytes() > capacity.getNumBytes()) {
      throw new IOException("Frozen prefix capture changes its block identity or length");
    }
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      check.check();
      var mapped = volumeMap.get(pool, prefix.getBlockId());
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null || !(volume instanceof FsVolumeImpl)) {
          throw new IOException("Frozen prefix capture requires activated native storage");
        }
        boolean resumed = store.hasWriterTransition(prefix.getBlockId());
        var state = readFrozenInspectionState(store, intent, resumed);
        state.requireFrozenWriterIntent(intent);
        state.requireSourceInspection(grant);
        if (state.getDurablePrefix() != prefix.getNumBytes()
            || !java.security.MessageDigest.isEqual(state.getDurableHash(), digest)) {
          throw new IOException("Frozen export requires the exact durable bytes");
        }
        var nativeVolume = (FsVolumeImpl) volume;
        File directory = resumed
            ? requireParent(store.writerCutPiece(prefix.getBlockId(), prefix.getGenerationStamp(),
                false)).toFile()
            : nativeVolume.getRbwDir(pool);
        var source = new ReplicaBeingWritten(prefix.getLocalBlock(), volume, directory, null);
        if (mapped != null && (mapped.getState() != ReplicaState.RBW
            || mapped.getGenerationStamp() != prefix.getGenerationStamp()
            || !mapped.getStorageUuid().equals(storage)
            || !source.getBlockURI().equals(mapped.getBlockURI())
            || !source.getMetadataURI().equals(mapped.getMetadataURI()))) {
          throw new IOException("Frozen export refuses changed native inventory");
        }
        var physical = new ExtendedBlock(prefix);
        physical.setNumBytes(java.nio.file.Files.size(source.getBlockFile().toPath()));
        byte[] actual = DatacenterAsyncReplicaVerifier.verifyPrefix(source, physical,
            prefix.getNumBytes(), false, deadline, state, check);
        if (!java.security.MessageDigest.isEqual(digest, actual)) {
          throw new IOException("Frozen source differs from its durable checkpoint");
        }
        return snapshotWriterPrefix(source, prefix, state.getChecksum(), digest, deadline, check);
      }
    }
    throw new IOException("Frozen prefix capture lost its native storage");
  }

  private static final class ReservedPrefixRead implements FinalizedReplicaRead {
    private final FinalizedReplicaRead captured;
    private final FsVolumeSpi volume;
    private final long reserved;
    private final java.util.concurrent.atomic.AtomicBoolean closed =
        new java.util.concurrent.atomic.AtomicBoolean();
    private ReservedPrefixRead(FinalizedReplicaRead captured, FsVolumeSpi volume, long reserved) {
      this.captured = captured;
      this.volume = volume;
      this.reserved = reserved;
    }
    @Override
    public String getBlockPoolId() {
      return captured.getBlockPoolId();
    }
    @Override
    public FinalizedReplica getReplica() throws IOException {
      return captured.getReplica();
    }
    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        try {
          captured.close();
        } finally {
          volume.releaseReservedSpace(reserved);
        }
      }
    }
  }

  private static final class OwnedFinalizedRead implements FinalizedReplicaRead {
    private final String blockPoolId;
    private final FinalizedReplica replica;
    private final ReplicaInfo source;
    private final File directory;
    private FsVolumeReference reference;
    private boolean closed;

    private OwnedFinalizedRead(String blockPoolId, FinalizedReplica replica, ReplicaInfo source,
        File directory, FsVolumeReference reference) {
      this.blockPoolId = blockPoolId;
      this.replica = replica;
      this.source = source;
      this.directory = directory;
      this.reference = reference;
    }

    @Override
    public String getBlockPoolId() {
      return blockPoolId;
    }

    @Override
    public synchronized FinalizedReplica getReplica() throws IOException {
      if (closed) {
        throw new IOException("Finalized-read capture is closed");
      }
      return replica;
    }

    @Override
    public synchronized void close() throws IOException {
      closed = true;
      try {
        if (!FileUtil.fullyDelete(directory)) {
          throw new IOException("Could not remove finalized-read capture");
        }
      } finally {
        if (reference != null) {
          FsVolumeReference owned = reference;
          reference = null;
          owned.close();
        }
      }
    }
  }

  @Override
  public void checkLegacyReplicaMutationAllowed(ExtendedBlock block, String operation)
      throws IOException {
    ReplicaInfo replica = volumeMap.get(block.getBlockPoolId(), block.getBlockId());
    if (replica != null) {
      DatacenterAsyncReplicaProtection.requireLegacyMutable(block.getBlockPoolId(), replica,
          operation);
    }
    if (datanode.isDatacenterAsyncStorageActivated(block.getBlockPoolId())) {
      try (FsVolumeReferences references = getFsVolumeReferences()) {
        for (FsVolumeSpi volume : references) {
          org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store =
              datanode.openDatacenterAsyncReplicaStateStore(block.getBlockPoolId(), volume);
          if (store != null && store.hasState(block.getBlockId())) {
            throw new IOException("Protected async block cannot use legacy mutation: " + operation);
          }
        }
      }
    }
  }

  @Override
  public boolean supportsDatacenterAsyncStorageFormat() {
    return true;
  }

  @Override
  public void pinDatacenterAsyncResumedWriter(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context,
      String boot, byte[] frozenIntent) throws IOException {
    var block = context.getCapacity();
    String pool = block.getBlockPoolId();
    long id = block.getBlockId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var references = getFsVolumeReferences()) {
      context.check();
      var prepared = preparedAsyncWriter(pool, id);
      if (!fsRunning || prepared == null || volumeMap.get(pool, id) != prepared.replica()) {
        throw new IOException("Recovered packet admission requires the activated RBW");
      }
      for (var volume : references) {
        if (volume == prepared.replica().getVolume()
            && volume.getStorageID().equals(context.getRequest().getWrite().getStorageId())) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          if (store == null) {
            throw new IOException("Recovered packet admission requires activated storage");
          }
          var resumed = store.readCurrentWriterResume(id);
          var head = resumed.getMigration().getTarget().getDecision().getHead();
          var source = head.getSource().getPipelineIntent();
          if (frozenIntent != null && !java.util.Arrays.equals(frozenIntent, source.toBytes())) {
            throw new IOException("Recovered packet admission changes the locally frozen source");
          }
          var installed = store.readWriterAdoptedState(head.getSource().getAllocatedBlock());
          var replica = DatacenterAsyncWriterAdopter.checkPreparedReplica(prepared,
              (FsVolumeImpl) volume, store, installed, context::check);
          byte[] binding = org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterInspection.hash(resumed.toBytes());
          if (!java.util.Arrays.equals(prepared.binding(), binding)
              || replica.getBytesAcked() != context.getRequest().getResumeOffset()) {
            throw new IOException("Recovered packet admission changes the installed cut");
          }
          context.confirmResumeState(store, boot, binding);
          context.attachLocalState(store, volume.obtainReference());
          context.bindResumedReplica(replica);
          return;
        }
      }
    }
    throw new IOException("Recovered packet admission lost its prepared storage");
  }

  @Override
  public ReplicaHandler openDatacenterAsyncResumedRbw(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context)
      throws IOException {
    var block = context.getCapacity();
    String pool = block.getBlockPoolId();
    long id = block.getBlockId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      context.check();
      var prepared = preparedAsyncWriter(pool, id);
      if (!fsRunning || prepared == null || volumeMap.get(pool, id) != prepared.replica()) {
        throw new IOException("Recovered writer lost its admitted RBW");
      }
      var replica = prepared.replica();
      var volume = replica.getVolume();
      long cut = context.getRequest().getResumeOffset();
      if (!context.getRequest().isResume()
          || replica.getGenerationStamp() != block.getGenerationStamp()
          || replica.getNumBytes() != cut || replica.getBytesOnDisk() != cut
          || replica.getBytesAcked() != cut
          || !replica.getStorageUuid().equals(context.getRequest().getWrite().getStorageId())) {
        throw new IOException("Recovered writer changed its admitted GS or cut");
      }
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null || store.readWriterProgress(id).getRevision() != 1) {
        throw new IOException("Recovered writer no longer has initial progress");
      }
      var resumed = store.readCurrentWriterResume(id);
      var source = resumed.getMigration().getTarget().getDecision().getHead().getSource();
      var state = store.readWriterAdoptedState(source.getAllocatedBlock());
      DatacenterAsyncWriterAdopter.checkPreparedReplica(prepared, (FsVolumeImpl) volume,
          store, state, context::check);
      FsVolumeReference reference = volume.obtainReference();
      try {
        context.claimResumedStreams(replica);
        return new ReplicaHandler(replica, reference);
      } catch (IOException failure) {
        try {
          reference.close();
        } catch (IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
        throw failure;
      }
    }
  }

  @Override
  public ReplicaHandler createDatacenterAsyncRbw(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context)
      throws IOException {
    if (context == null) {
      throw new IOException("Missing native async writer context");
    }
    context.check();
    ExtendedBlock capacity = context.getCapacity();
    String pool = capacity.getBlockPoolId();
    String storage = context.getRequest().getWrite().getStorageId();
    StorageType type = org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convertStorageType(
        context.getRequest().getWrite().getStorageType());
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        FsVolumeReferences references = getFsVolumeReferences()) {
      if (volumeMap.get(pool, capacity.getBlockId()) != null) {
        throw new IOException("Async fresh admission cannot reopen an existing replica");
      }
      for (FsVolumeSpi volume : references) {
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if ((store != null && store.hasState(capacity.getBlockId()))
            || ((FsVolumeImpl) volume).getBlockPoolSlice(pool)
                .protectedPendingLocation(capacity.getBlockId()) != null) {
          throw new IOException("Async fresh admission cannot replace retained local state/tail");
        }
      }
      FsVolumeReference reference = volumes.getExactAsyncVolume(type, storage,
          capacity.getNumBytes());
      try {
        FsVolumeImpl volume = (FsVolumeImpl) reference.getVolume();
        if (!storage.equals(volume.getStorageID()) || volume.isTransientStorage()
            || volume.getStorageType() == StorageType.PROVIDED) {
          throw new IOException("Async writer requires exact persistent native storage");
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null) {
          throw new IOException("Async writer storage was not durably activated");
        }
        context.attachLocalState(store, volume.obtainReference());
        context.check();
        context.persistInitialState(); // Durable protection BEFORE raw creation/packet ACK.
        context.check();
        ReplicaInPipeline replica = volume.createRbw(capacity);
        context.check();
        volumeMap.add(pool, replica.getReplicaInfo());
        ReplicaHandler handler = new ReplicaHandler(replica, reference);
        reference = null;
        return handler;
      } finally {
        if (reference != null) {
          reference.close();
        }
      }
    }
  }

  @Override
  public byte[] checkpointDatacenterAsyncPrefix(ExtendedBlock prefix,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      boolean sync, long deadline, String boundary) throws IOException {
    try (var io = context.lockIo();
        AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
            prefix.getBlockPoolId())) {
      context.check();
      var capacity = context.getCapacity();
      ReplicaInfo replica = getReplicaInfo(prefix);
      if (!capacity.getBlockPoolId().equals(prefix.getBlockPoolId())
          || capacity.getBlockId() != prefix.getBlockId()
          || capacity.getGenerationStamp() != prefix.getGenerationStamp()
          || replica.getState() != ReplicaState.RBW || !(replica instanceof LocalReplica)
          || replica.getGenerationStamp() != prefix.getGenerationStamp()
          || !replica.getStorageUuid().equals(context.getRequest().getWrite().getStorageId())
          || replica.getNumBytes() > capacity.getNumBytes()
          || prefix.getNumBytes() <= 0 || prefix.getNumBytes() > replica.getNumBytes()) {
        throw new IOException("Native prefix checkpoint changes live writer version/storage");
      }
      var before = context.checkpointLocalState();
      var physical = new ExtendedBlock(prefix);
      physical.setNumBytes(replica.getNumBytes());
      boolean force = sync || context.requiresSync() || grant.getClaims().getSync();
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard check = () -> {
        context.check();
        DatacenterAsyncReplicaVerifier.checkDeadline(deadline);
        grant.requirePipelineIntent(context.getRequest().getIntent());
        if (context.getRequest().isResume() && grant.getClaims().getPurpose()
            != org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
                .Purpose.BOUND_SOURCE_INSPECTION_GRANT) {
          throw new IOException("Recovered checkpoint requires a source inspection grant");
        }
      };
      check.check();
      byte[] digest = DatacenterAsyncReplicaVerifier.verifyPrefix((LocalReplica) replica, physical,
          prefix.getNumBytes(), force, deadline, before, check);
      if (force) {
        DatacenterAsyncReplicaVerifier.syncLocation((LocalReplica) replica,
            prefix.getBlockPoolId());
      }
      check.check();
      context.confirmInspectedPrefix(grant, prefix.getNumBytes(), digest, force, boundary);
      check.check();
      return digest;
    }
  }

  @Override
  public void sealDatacenterAsyncResumedRbw(ExtendedBlock block,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context)
      throws IOException {
    try (var io = context.lockIo();
        var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, block.getBlockPoolId())) {
      if (!context.getRequest().isResume()) {
        throw new IOException("Successor seal requires recovered writer authority");
      }
      var replica = (LocalReplica) requireAsyncFinalizationReplica(block, context);
      var prepared = preparedAsyncWriter(block.getBlockPoolId(), block.getBlockId());
      if (prepared == null || replica != prepared.replica()) {
        throw new IOException("Successor seal requires the admitted recovered RBW");
      }
      var before = context.checkpointLocalState();
      byte[] digest = DatacenterAsyncReplicaVerifier.verifyAdmitted(replica, block, true,
          before, context::check);
      DatacenterAsyncReplicaVerifier.syncLocation(replica, block.getBlockPoolId());
      context.confirmResumedSeal(block.getNumBytes(), digest);
    }
  }

  @Override
  public void placeDatacenterAsyncSealedWriter(ExtendedBlock block,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context)
      throws IOException {
    String pool = block.getBlockPoolId();
    try (var io = context.lockIo();
        var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      if (!context.getRequest().isResume()) {
        throw new IOException("Final placement requires a recovered writer");
      }
      long id = block.getBlockId();
      var replica = getReplicaInfo(block);
      var state = context.checkpointLocalState();
      var sealed = state.getBlock();
      if (!state.isFinalized() || !sealed.equals(block)
          || sealed.getGenerationStamp() != block.getGenerationStamp()
          || sealed.getNumBytes() != block.getNumBytes()
          || !state.getStorageId().equals(replica.getStorageUuid())) {
        throw new IOException("Final placement requires the exact admitted sealed block");
      }
      var volume = (FsVolumeImpl) replica.getVolume();
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null) {
        throw new IOException("Final placement requires the original activated volume");
      }
      var directory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool), id);
      if (replica.getState() == ReplicaState.FINALIZED) {
        var retained = store.readPlacedWriter(id);
        var expectedPath = new File(directory, block.getBlockName()).toURI();
        if (!java.util.Arrays.equals(retained.toBytes(), state.toBytes())
            || replica.getGenerationStamp() != block.getGenerationStamp()
            || replica.getNumBytes() != block.getNumBytes()
            || !expectedPath.equals(replica.getBlockURI())) {
          throw new IOException("Final placement retry changes the committed result");
        }
        return;
      }
      var prepared = preparedAsyncWriter(pool, id);
      if (prepared == null
          || requireAsyncFinalizationReplica(block, context) != prepared.replica()) {
        throw new IOException("Final placement requires the admitted sealed RBW");
      }
      store.placeSealedWriter(id, false, context::check,
          (sealedState, destination) -> DatacenterAsyncReplicaVerifier.verifyWriterPlacement(
              volume, sealedState, destination, context::check));
      context.check();
      store.readPlacedWriter(id);
      var finalized = new FinalizedReplica(block.getLocalBlock(), volume, directory);
      volumeMap.add(pool, finalized);
      var slice = volume.getBlockPoolSlice(pool);
      slice.protectedPublished(finalized);
      slice.protectedPublicationRecovered(id);
      removePreparedAsyncWriter(pool, id);
    }
  }

  @Override
  public void finalizeDatacenterAsyncBlock(ExtendedBlock block,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context,
      boolean sync) throws IOException {
    if (context.getRequest().isResume()) {
      sealDatacenterAsyncResumedRbw(block, context);
      placeDatacenterAsyncSealedWriter(block, context);
      return;
    }
    try (var io = context.lockIo();
        AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
            block.getBlockPoolId())) {
      context.check();
      ReplicaInfo replica = requireAsyncFinalizationReplica(block, context);
      var before = context.currentLocalState();
      boolean actualSync = sync || context.requiresSync();
      byte[] hash = DatacenterAsyncReplicaVerifier.verifyAdmitted((LocalReplica) replica,
          block, actualSync, before, context::check);
      context.check();
      LocalReplica finalized = (LocalReplica) finalizeReplica(block.getBlockPoolId(), replica);
      context.check();
      DatacenterAsyncReplicaVerifier.syncLocation(finalized, block.getBlockPoolId());
      context.check();
      context.confirmFinalized(block.getNumBytes(), hash, actualSync);
    }
  }

  private ReplicaInfo requireAsyncFinalizationReplica(ExtendedBlock block,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPacketWriteContext context)
      throws IOException {
    var expected = context.getCapacity();
    ReplicaInfo replica = getReplicaInfo(block);
    if (!expected.getBlockPoolId().equals(block.getBlockPoolId())
        || expected.getBlockId() != block.getBlockId()
        || expected.getGenerationStamp() != block.getGenerationStamp()
        || block.getNumBytes() <= 0 || block.getNumBytes() > expected.getNumBytes()
        || replica.getState() != ReplicaState.RBW || !(replica instanceof LocalReplica)
        || replica.getGenerationStamp() != block.getGenerationStamp()
        || replica.getNumBytes() != block.getNumBytes()
        || !replica.getStorageUuid().equals(context.getRequest().getWrite().getStorageId())) {
      throw new IOException("Native async finalization changes admitted storage/version/length");
    }
    return replica;
  }

  @Override
  public org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementStatus
      inspectDatacenterAsyncRetirementStatus(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    String pool = command.getTarget().getIntent().getCapacity().getBlockPoolId();
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool)) {
      return DatacenterAsyncRetirementMover.inspect(datanode, volumeMap, command, grant,
          deadline, guard);
    }
  }

  @Override
  public void quarantineDatacenterAsyncRetirement(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    String pool = command.getTarget().getIntent().getCapacity().getBlockPoolId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      DatacenterAsyncRetirementMover.quarantine(datanode, volumeMap, command, grant,
          deadline, guard);
    }
  }

  @Override
  public void cancelDatacenterAsyncRetirement(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    String pool = command.getTarget().getIntent().getCapacity().getBlockPoolId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      DatacenterAsyncRetirementMover.cancel(datanode, volumeMap, command, grant,
          deadline, guard);
    }
  }

  @Override
  public void prepareDatacenterAsyncBlockRelease(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var claims = grant.getClaims();
    var block = claims.getBlock();
    String pool = block.getBlockPoolId();
    String storage = claims.getTargets().get(0).getStorageId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      guard.check();
      var replica = volumeMap.get(pool, block.getBlockId());
      if (!(replica instanceof FinalizedReplica) || !storage.equals(replica.getStorageUuid())
          || replica.getGenerationStamp() != block.getGenerationStamp()
          || replica.getNumBytes() != block.getNumBytes()) {
        throw new IOException("Block release requires the exact native finalized replica");
      }
      var volume = (FsVolumeImpl) replica.getVolume();
      try (var reference = volume.obtainReference()) {
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null || volume.isTransientStorage()
            || volume.getStorageType() == StorageType.PROVIDED
            || store.hasPendingPublication(block.getBlockId())) {
          throw new IOException("Block release requires persistent published protected state");
        }
        var directory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool),
            block.getBlockId()).toPath();
        var data = directory.resolve(block.getBlockName());
        var meta = directory.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
            block.getGenerationStamp()));
        var noFollow = java.nio.file.LinkOption.NOFOLLOW_LINKS;
        var attributes = Files.readAttributes(data,
            java.nio.file.attribute.BasicFileAttributes.class, noFollow);
        if (!data.toUri().equals(replica.getBlockURI())
            || !meta.toUri().equals(replica.getMetadataURI())
            || !attributes.isRegularFile() || !Files.isRegularFile(meta, noFollow)
            || attributes.size() != block.getNumBytes()) {
          throw new IOException("Block release requires the exact native DATA/META pair");
        }
        store.prepareBlockRelease(grant, guard::check);
      }
    }
  }

  @Override
  public void purgeDatacenterAsyncBlockRelease(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var claims = grant.getClaims();
    var block = claims.getBlock();
    String pool = block.getBlockPoolId();
    String storage = claims.getTargets().get(0).getStorageId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      for (var item : volumes) {
        if (storage.equals(item.getStorageID())) {
          purgeReleasedBlockOnVolume(grant, guard, block, (FsVolumeImpl) item);
          return;
        }
      }
      throw new IOException("Block release storage is no longer available");
    }
  }

  private void purgeReleasedBlockOnVolume(
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard,
      ExtendedBlock block, FsVolumeImpl volume) throws IOException {
    String pool = block.getBlockPoolId();
    long id = block.getBlockId();
    var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
    if (store == null || volume.isTransientStorage()
        || volume.getStorageType() == StorageType.PROVIDED) {
      throw new IOException("Block release requires persistent protected storage");
    }
    var directory = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool), id).toPath();
    var data = directory.resolve(block.getBlockName());
    var meta = directory.resolve(DatanodeUtil.getMetaName(block.getBlockName(),
        block.getGenerationStamp()));
    var replica = volumeMap.get(pool, id);
    var noFollow = java.nio.file.LinkOption.NOFOLLOW_LINKS;
    if (replica == null && (store.hasAbsentBlockRelease(id) || !store.hasState(id))
        && Files.notExists(data, noFollow) && Files.notExists(meta, noFollow)) {
      store.recordAbsentBlockRelease(grant, guard::check);
      return;
    }
    if (replica == null ? !store.hasArmedBlockRelease(id)
        : !(replica instanceof FinalizedReplica) || replica.getVolume() != volume
            || replica.getGenerationStamp() != block.getGenerationStamp()
            || replica.getNumBytes() != block.getNumBytes()
            || !data.toUri().equals(replica.getBlockURI())
            || !meta.toUri().equals(replica.getMetadataURI())) {
      throw new IOException("Block release conflicts with local replica ownership");
    }
    if (!store.hasArmedBlockRelease(id)) {
      store.prepareBlockRelease(grant, guard::check);
    }
    var slice = volume.getBlockPoolSlice(pool);
    store.purgeBlockRelease(grant, data, meta, () -> {
      volumeMap.remove(pool, id);
      slice.protectedWithdraw(id);
      datanode.getShortCircuitRegistry().processBlockInvalidation(
          ExtendedBlockId.fromExtendedBlock(block));
      cacheManager.uncacheBlock(pool, id);
    }, guard::check);
    var usage = slice.getDfsUsage();
    if (usage instanceof ReplicaCachingGetSpaceUsed
        && !((ReplicaCachingGetSpaceUsed) usage).refreshProtectedUsage()) {
      throw new IOException("Protected block release accounting is unavailable");
    }
  }

  @Override
  public void reclaimDatacenterAsyncRetirement(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    String pool = command.getTarget().getIntent().getCapacity().getBlockPoolId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool)) {
      DatacenterAsyncRetirementMover.reclaim(datanode, volumeMap, command, grant,
          deadline, guard);
    }
  }

  @Override
  public byte[] inspectDatacenterAsyncWriterAdoption(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var block = command.getScope().getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      var mapped = volumeMap.get(pool, block.getBlockId());
      var prepared = preparedAsyncWriter(pool, block.getBlockId());
      if (mapped != null && (prepared == null || mapped != prepared.replica())) {
        throw new IOException("Adopted-status refuses unrelated native inventory");
      }
      for (var volume : volumes) {
        if (volume.getStorageID().equals(command.getScope().getReceiver().getStorageId())) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          if (store == null) {
            throw new IOException("Adopted-status requires original activated storage");
          }
          return DatacenterAsyncWriterAdopter.status((FsVolumeImpl) volume, store, command,
              deadline, guard);
        }
      }
    }
    throw new IOException("Adopted-status storage disappeared");
  }

  @Override
  public byte[] beginDatacenterAsyncWriterPublication(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var block = command.getScope().getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      long id = block.getBlockId();
      var mapped = volumeMap.get(pool, id);
      var current = preparedAsyncWriter(pool, id);
      if (mapped != null && (current == null || mapped != current.replica())) {
        throw new IOException("Writer preparation refuses unrelated native inventory");
      }
      for (var volume : volumes) {
        if (volume.getStorageID().equals(command.getScope().getReceiver().getStorageId())) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          if (store == null) {
            throw new IOException("Physical adoption requires original activated storage");
          }
          var nativeVolume = (FsVolumeImpl) volume;
          if (mapped != null) {
            DatacenterAsyncWriterAdopter.checkPreparedActivation(current, nativeVolume, store,
                command, guard);
            return signPreparedAsyncWriter(command, current, grant, deadline, guard);
          }
          removePreparedAsyncWriter(pool, id);
          var prepared = DatacenterAsyncWriterAdopter.beginPublication(nativeVolume,
              store, command, grant, deadline, guard);
          guard.check();
          preparedAsyncWriters.compute(pool, (ignored, writers) -> {
            if (!fsRunning) {
              return writers;
            }
            var entries = writers == null
                ? new ConcurrentHashMap<Long, DatacenterAsyncWriterAdopter.PreparedWriter>()
                : writers;
            entries.put(id, prepared);
            return entries;
          });
          if (!fsRunning) {
            throw new IOException("Dataset stopped while registering a prepared writer");
          }
          try {
            return signPreparedAsyncWriter(command, prepared, grant, deadline, guard);
          } catch (IOException failure) {
            removePreparedAsyncWriter(pool, id);
            throw failure;
          }
        }
      }
    }
    throw new IOException("Physical adoption storage disappeared");
  }

  private byte[] signPreparedAsyncWriter(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      DatacenterAsyncWriterAdopter.PreparedWriter prepared,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    guard.check();
    var claims = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .writerReady(command, prepared.binding());
    String pool = claims.getBlock().getBlockPoolId();
    byte[] receipt = datanode.getBlockPoolTokenSecretManager().get(pool)
        .generateDatacenterAsyncWriterReadyReceipt(claims, grant, deadline);
    guard.check();
    return receipt;
  }

  @Override
  public void activateDatacenterAsyncWriter(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    finishDatacenterAsyncWriterPublication(command, grant, guard, false);
  }

  @Override
  public void persistDatacenterAsyncWriterResume(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    finishDatacenterAsyncWriterPublication(command, grant, guard, true);
  }

  private void finishDatacenterAsyncWriterPublication(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard,
      boolean resume)
      throws IOException {
    var scope = command.getScope();
    var block = scope.getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    long id = block.getBlockId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var references = getFsVolumeReferences()) {
      guard.check();
      var prepared = preparedAsyncWriter(pool, id);
      if (!fsRunning || prepared == null) {
        throw new IOException("Writer activation requires a locally prepared RBW");
      }
      var mapped = volumeMap.get(pool, id);
      if (resume && mapped != prepared.replica()) {
        throw new IOException("Writer resume requires the activated RBW");
      }
      if (mapped != null && mapped != prepared.replica()) {
        throw new IOException("Writer activation refuses to replace native inventory");
      }
      for (var volume : references) {
        if (volume == prepared.replica().getVolume()
            && volume.getStorageID().equals(scope.getReceiver().getStorageId())) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          if (store == null) {
            throw new IOException("Writer activation requires original activated storage");
          }
          var nativeVolume = (FsVolumeImpl) volume;
          if (!resume) {
            grant.requireWriterActivation(command, prepared.binding());
          }
          var replica = DatacenterAsyncWriterAdopter.checkPreparedActivation(prepared,
              nativeVolume, store, command, guard);
          guard.check();
          if (resume) {
            store.commitWriterResume(id, scope.getBoot(), grant);
            guard.check();
          } else if (mapped == null) {
            volumeMap.add(pool, replica);
            nativeVolume.getBlockPoolSlice(pool).incrNumBlocks();
          }
          return;
        }
      }
      throw new IOException("Prepared writer storage disappeared");
    }
  }

  private DatacenterAsyncWriterAdopter.PreparedWriter preparedAsyncWriter(String pool, long id) {
    var writers = preparedAsyncWriters.get(pool);
    return writers == null ? null : writers.get(id);
  }

  private void removePreparedAsyncWriter(String pool, long block) {
    preparedAsyncWriters.computeIfPresent(pool, (ignored, writers) -> {
      writers.remove(block);
      return writers.isEmpty() ? null : writers;
    });
  }

  @VisibleForTesting
  ReplicaBeingWritten getPreparedAsyncWriterForTesting(String pool, long block) {
    var writers = preparedAsyncWriters.get(pool);
    var entry = writers == null ? null : writers.get(block);
    return entry == null ? null : new ReplicaBeingWritten(entry.replica());
  }

  @Override
  public byte[] commitDatacenterAsyncWriterAdoption(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var block = command.getScope().getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      long id = block.getBlockId();
      var mapped = volumeMap.get(pool, id);
      var prepared = preparedAsyncWriter(pool, id);
      if (mapped != null && (prepared == null || mapped != prepared.replica())) {
        throw new IOException("Physical adoption refuses unrelated native inventory");
      }
      for (var volume : volumes) {
        if (volume.getStorageID().equals(command.getScope().getReceiver().getStorageId())) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          if (store == null) {
            throw new IOException("Physical adoption requires original activated storage");
          }
          store.requireAdoptionBeyondPublication(block, command.getRevision());
          guard.check();
          if (mapped != null) {
            if (mapped.getVolume() != volume) {
              throw new IOException("Physical adoption changes the activated writer volume");
            }
            volumeMap.remove(pool, id);
            ((FsVolumeImpl) volume).getBlockPoolSlice(pool).decrNumBlocks();
          }
          removePreparedAsyncWriter(pool, id);
          return DatacenterAsyncWriterAdopter.commit((FsVolumeImpl) volume, store, command, grant,
              deadline, guard);
        }
      }
    }
    throw new IOException("Physical adoption storage disappeared");
  }

  @Override
  public byte[] beginDatacenterAsyncWriterAdoption(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var target = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget
        .fromBytes(command.getTarget());
    var block = command.getScope().getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    String storage = command.getScope().getReceiver().getStorageId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      var mapped = volumeMap.get(pool, block.getBlockId());
      var prepared = preparedAsyncWriter(pool, block.getBlockId());
      if (mapped != null && (!target.getDecision().isReplacement() || prepared == null
          || mapped != prepared.replica() || !storage.equals(mapped.getStorageUuid()))) {
        throw new IOException("Adoption requires PREPARED inventory withdrawal");
      }
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null) {
          throw new IOException("Adoption requires original activated storage");
        }
        if (store.hasWriterAdoptedState(block)) {
          store.requireAdoptionBeyondPublication(block, command.getRevision());
          var adopted = store.readWriterAdoptedState(block).getPlan();
          var plan = new org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptionPlan(
              target, adopted.getMarker());
          plan.requireCommand(command);
          adopted.requireSuccessor(plan);
          guard.check();
          return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
              .hash(plan.toBytes()); // Commit must still verify the physical pair.
        }
        if (mapped != null) {
          throw new IOException("Replacement inventory has no retained adopted state");
        }
        var marker = store.readWriterTransition(block);
        var plan = new org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterAdoptionPlan(
            target, marker);
        plan.requireCommand(command);
        var source = marker.getSource();
        if (source.isImportedPrefix() && store.hasWriterAdoptionPlan(block.getBlockId())) {
          // A retry can see the pair between the two renames. The commit revalidates it.
          var pinned = store.readWriterAdoptionPlan(block);
          pinned.requireSuccessor(plan);
          guard.check();
          return store.beginWriterAdoption(plan, command, grant);
        }
        var nativeVolume = (FsVolumeImpl) volume;
        File finalized = org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.idToBlockDir(
            nativeVolume.getFinalizedDir(pool), block.getBlockId());
        if (!source.isImportedPrefix() && (new File(finalized, block.getBlockName()).exists()
            || new File(finalized, org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
                block.getBlockName(), block.getGenerationStamp())).exists())) {
          throw new IOException("Adoption refuses duplicate finalized source pair");
        }
        var replica = DatacenterAsyncWriterAdopter.sourceReplica(nativeVolume, store, marker);
        byte[] digest = DatacenterAsyncWriterAdopter.verifyAdoptionSource(replica, plan, deadline,
            guard);
        if (!java.util.Arrays.equals(digest, target.getDecision().getContentDigest())) {
          throw new IOException("Adoption physical prefix differs from committed cut");
        }
        guard.check();
        byte[] intent = store.beginWriterAdoption(plan, command, grant);
        guard.check();
        return intent; // Intent forced before any future DATA/meta/STATE mutation.
      }
    }
    throw new IOException("Adoption original storage disappeared");
  }

  @Override
  public byte[] prepareDatacenterAsyncWriterTransition(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var decision = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor
        .fromBytes(command.getDecision());
    var scope = command.getScope();
    var head = decision.getHead();
    if (decision.isReplacement() && java.util.Arrays.equals(scope.getIntent().toBytes(),
        decision.replacementPrefixIntent().toBytes())) {
      return prepareImportedWriterTransition(decision, command, grant, deadline, guard);
    }
    if (!java.util.Arrays.equals(head.getSource().getPipelineIntent().toBytes(),
        scope.getIntent().toBytes()) || !head.getOperationId().equals(scope.getOperationId())
        || !java.util.Arrays.equals(head.digest(), scope.getHeadDigest())) {
      throw new IOException("Writer transition changes its frozen head/intent");
    }
    var block = scope.getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    String storage = scope.getReceiver().getStorageId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      var mapped = volumeMap.get(pool, block.getBlockId());
      if (mapped != null && (mapped.getState() != ReplicaState.RBW
          || mapped.getGenerationStamp() != block.getGenerationStamp()
          || !mapped.getStorageUuid().equals(storage))) {
        throw new IOException("Writer transition refuses changed native inventory");
      }
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null) {
          throw new IOException("Writer transition requires original activated storage");
        }
        boolean transitioning = store.hasWriterTransition(block.getBlockId());
        boolean resumed = transitioning && store.readWriterTransition(block.getBlockId())
            .getSource().getBlock().getGenerationStamp() != block.getGenerationStamp();
        var known = resumed ? store.readResumedWriterForFreeze(scope.getIntent())
            : transitioning ? store.readWriterTransitionSource(block.getBlockId())
                : store.read(block.getBlockId());
        var marker = new org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterTransition(
            decision, known);
        if (transitioning && !resumed && !java.util.Arrays.equals(marker.toBytes(),
                store.readWriterTransition(block).toBytes())) {
          throw new IOException("A different writer decision owns the prepared marker");
        }
        var nativeVolume = (FsVolumeImpl) volume;
        File finalized = org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.idToBlockDir(
            nativeVolume.getFinalizedDir(pool), block.getBlockId());
        if (new File(finalized, block.getBlockName()).exists()
            || new File(finalized, org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
                block.getBlockName(), block.getGenerationStamp())).exists()) {
          throw new IOException("Writer transition refuses a duplicate finalized pair");
        }
        File sourceDir = resumed
            ? requireParent(store.writerCutPiece(block.getBlockId(), block.getGenerationStamp(),
                false)).toFile()
            : nativeVolume.getRbwDir(pool);
        var source = new org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten(
            block.getLocalBlock(), volume, sourceDir, null);
        if (mapped != null && (!source.getBlockURI().equals(mapped.getBlockURI())
            || !source.getMetadataURI().equals(mapped.getMetadataURI()))) {
          throw new IOException("Writer transition source files differ from native inventory");
        }
        byte[] digest = DatacenterAsyncFrozenWriterInspection.inspect(source, head, known,
            decision.getCut(), deadline, guard);
        if (!java.util.Arrays.equals(digest, decision.getContentDigest())) {
          throw new IOException("Writer transition physical cut differs from committed decision");
        }
        guard.check();
        byte[] fingerprint = store.prepareWriterTransition(marker, command, grant);
        guard.check(); // Marker must precede inventory withdrawal and any future pair mutation.
        if (mapped != null) {
          volumeMap.remove(pool, block.getBlockId());
          nativeVolume.getBlockPoolSlice(pool).decrNumBlocks();
        }
        nativeVolume.getBlockPoolSlice(pool).protectedWithdraw(block.getBlockId());
        guard.check();
        return fingerprint;
      }
    }
    throw new IOException("Writer transition original storage disappeared");
  }

  private byte[] prepareImportedWriterTransition(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand command,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var block = command.getScope().getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    long id = block.getBlockId();
    String storage = command.getScope().getReceiver().getStorageId();
    try (var lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      var mapped = volumeMap.get(pool, id);
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null || !(volume instanceof FsVolumeImpl)) {
          throw new IOException("Replacement PREPARE requires activated native storage");
        }
        boolean prepared = store.hasWriterTransition(id);
        var known = prepared ? store.readWriterTransitionSource(id) : store.read(id);
        var marker = new org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncWriterTransition(
            decision, known);
        var nativeVolume = (FsVolumeImpl) volume;
        var directory = org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.idToBlockDir(
            nativeVolume.getFinalizedDir(pool), id);
        var source = new FinalizedReplica(block.getLocalBlock(), volume, directory);
        if (mapped != null && (mapped.getState() != ReplicaState.FINALIZED
            || mapped.getGenerationStamp() != block.getGenerationStamp()
            || mapped.getVolume() != volume
            || !source.getBlockURI().equals(mapped.getBlockURI())
            || !source.getMetadataURI().equals(mapped.getMetadataURI()))) {
          throw new IOException("Replacement PREPARE found unrelated native inventory");
        }
        byte[] digest;
        if (prepared && store.hasWriterAdoptionPlan(id)) {
          if (mapped != null) {
            throw new IOException("Imported adoption requires withdrawn inventory");
          }
          digest = DatacenterAsyncWriterAdopter.verifyImportedPreparedPair(nativeVolume, store,
              block, deadline, guard);
        } else {
          digest = DatacenterAsyncReplicaVerifier.verify(source, block, false, deadline,
              org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.DATACENTER_ASYNC_VERSION,
              known.getChecksum());
        }
        if (!java.util.Arrays.equals(digest, decision.getContentDigest())) {
          throw new IOException("Replacement PREPARE found changed prefix bytes");
        }
        guard.check();
        byte[] result = store.prepareWriterTransition(marker, command, grant);
        guard.check();
        if (mapped != null) {
          volumeMap.remove(pool, id);
          nativeVolume.getBlockPoolSlice(pool).decrNumBlocks();
        }
        nativeVolume.getBlockPoolSlice(pool).protectedWithdraw(id);
        return result;
      }
    }
    throw new IOException("Replacement PREPARE lost its selected storage");
  }

  @Override
  public org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.Result
      inspectDatacenterAsyncFrozenWriter(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection command,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var barrier = command.getBarrier();
    var head = org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery
        .fromBytes(command.getHead());
    if (!java.util.Arrays.equals(head.getSource().getPipelineIntent().toBytes(),
        barrier.getIntent().toBytes()) || !head.getOperationId().equals(barrier.getOperationId())
        || !java.util.Arrays.equals(head.digest(), barrier.getHeadDigest())) {
      throw new IOException("Writer inspection head does not match its original intent");
    }
    var block = barrier.getIntent().getCapacity();
    String pool = block.getBlockPoolId();
    String storage = barrier.getReceiver().getStorageId();
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool);
        var volumes = getFsVolumeReferences()) {
      guard.check();
      var mapped = volumeMap.get(pool, block.getBlockId());
      if (mapped != null && (mapped.getState() != ReplicaState.RBW
          || mapped.getGenerationStamp() != block.getGenerationStamp()
          || !mapped.getStorageUuid().equals(storage))) {
        throw new IOException("Writer inspection refuses changed native inventory");
      }
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store == null) {
          throw new IOException("Writer inspection requires activated source storage");
        }
        boolean resumed = store.hasWriterTransition(block.getBlockId());
        var known = readFrozenInspectionState(store, barrier.getIntent(), resumed);
        byte[] state = known.toBytes();
        var nativeVolume = (FsVolumeImpl) volume;
        File finalized = org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.idToBlockDir(
            nativeVolume.getFinalizedDir(pool), block.getBlockId());
        if (new File(finalized, block.getBlockName()).exists()
            || new File(finalized, org.apache.hadoop.hdfs.server.datanode.DatanodeUtil.getMetaName(
                block.getBlockName(), block.getGenerationStamp())).exists()) {
          throw new IOException("Writer inspection refuses a duplicate finalized physical pair");
        }
        var sourceDir = resumed
            ? requireParent(store.writerCutPiece(block.getBlockId(), block.getGenerationStamp(),
                false)).toFile()
            : nativeVolume.getRbwDir(pool);
        var source = new org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten(
            block.getLocalBlock(), volume, sourceDir, null);
        if (mapped != null && (!source.getBlockURI().equals(mapped.getBlockURI())
            || !source.getMetadataURI().equals(mapped.getMetadataURI()))) {
          throw new IOException("Frozen writer files differ from native inventory");
        }
        long physical = java.nio.file.Files.size(source.getBlockFile().toPath());
        byte[] digest = DatacenterAsyncFrozenWriterInspection.inspect(source, head, known,
            command.getCut(), deadline, guard);
        guard.check();
        if (volumeMap.get(pool, block.getBlockId()) != mapped
            || !java.util.Arrays.equals(state,
                readFrozenInspectionState(store, barrier.getIntent(), resumed).toBytes())
            || physical != java.nio.file.Files.size(source.getBlockFile().toPath())) {
          throw new IOException("Frozen writer STATE or physical pair changed during inspection");
        }
        return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection
            .Result(
            command, physical, digest,
            org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterInspection.hash(state),
            new byte[0]);
      }
    }
    throw new IOException("Writer inspection lost its original native storage");
  }

  private static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState
      readFrozenInspectionState(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      boolean resumed) throws IOException {
    if (resumed) {
      return store.readResumedWriterForFreeze(intent);
    }
    long block = intent.getCapacity().getBlockId();
    if (store.hasPendingPublication(block)) {
      throw new IOException("Writer inspection refuses pending publication");
    }
    return store.read(block);
  }

  @Override
  public byte[] inspectDatacenterAsyncRetirement(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection inspection,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard guard)
      throws IOException {
    var intent = inspection.getIntent();
    var block = intent.getCapacity();
    String pool = block.getBlockPoolId();
    String storage = intent.getMembers().get(0).getStorageId();
    ReplicaInfo owned;
    byte[] label;
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool)) {
      guard.check();
      owned = volumeMap.get(pool, block.getBlockId());
      if (owned == null || owned.getState() != ReplicaState.FINALIZED
          || !storage.equals(owned.getStorageUuid())
          || owned.getGenerationStamp() != block.getGenerationStamp()
          || owned.getNumBytes() != block.getNumBytes()) {
        throw new IOException("Retirement inspection requires the exact native finalized replica");
      }
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, owned.getVolume());
      if (store == null || store.hasPendingPublication(block.getBlockId())) {
        throw new IOException("Retirement inspection refuses unknown or pending native state");
      }
      var state = store.read(block.getBlockId());
      state.requireRetirementInspection(grant, inspection);
      label = state.toBytes();
    }
    guard.check();
    var evidence = inspectFinalizedReplica(block, storage, true, deadline);
    guard.check();
    if (!evidence.isSynced() || !java.security.MessageDigest.isEqual(evidence.getContentDigest(),
        inspection.getContentDigest())) {
      throw new IOException("Retirement inspection physical content differs from sealed cut");
    }
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool)) {
      guard.check();
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, owned.getVolume());
      if (volumeMap.get(pool, block.getBlockId()) != owned
          || store.hasPendingPublication(block.getBlockId())
          || !java.util.Arrays.equals(label, store.read(block.getBlockId()).toBytes())) {
        throw new IOException("Retirement physical state changed during inspection");
      }
    }
    return org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection
        .fingerprint(label);
  }

  @Override
  public FinalizedReplicaEvidence inspectExistingDatacenterAsyncDelivery(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof grant,
      long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Guard authority)
      throws IOException {
    var block = intent.getCapacity();
    String pool = block.getBlockPoolId();
    var member = intent.getMembers().get(0);
    ReplicaInfo owned;
    byte[] label;
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool);
        FsVolumeReferences references = getFsVolumeReferences()) {
      authority.check();
      owned = volumeMap.get(pool, block.getBlockId());
      if (owned == null) {
        for (var volume : references) {
          var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
          var nativeVolume = (FsVolumeImpl) volume;
          File directory = DatanodeUtil.idToBlockDir(nativeVolume.getFinalizedDir(pool),
              block.getBlockId());
          if (store != null && store.hasPendingPublication(block.getBlockId())
              && member.getStorageId().equals(volume.getStorageID())) {
            var pending = store.pendingPrefixPublication(block.getBlockId());
            if (pending.isImportedPrefix()) {
              pending.requireCopyReplacement(grant, intent);
            } else {
              pending.requireImportedInspection(grant, intent);
            }
            continue; // Requires verified full transfer; no published-copy receipt is returned.
          }
          if (store != null && store.hasState(block.getBlockId())
              && member.getStorageId().equals(volume.getStorageID())) {
            var retained = store.read(block.getBlockId());
            if (retained.isOriginalSealedWriter()
                || (retained.isImportedCopy() && !retained.isImportedPrefix())) {
              retained.requireSealedCopyRepair(grant, intent);
              continue; // Only a verified full transfer may change the writer to a copy.
            }
          }
          if ((store != null && store.hasState(block.getBlockId()))
              || nativeVolume.getBlockPoolSlice(pool).protectedPendingLocation(block.getBlockId())
                  != null || new File(directory, block.getBlockName()).exists()) {
            throw new IOException("Retained native state requires explicit physical recovery");
          }
        }
        return null;
      }
      if (owned.getState() != ReplicaState.FINALIZED
          || !member.getStorageId().equals(owned.getStorageUuid())) {
        throw new IOException("Existing delivery has a conflicting live native version/storage");
      }
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, owned.getVolume());
      if (store == null) {
        throw new IOException("Existing delivery has no protected native state");
      }
      var state = store.read(block.getBlockId());
      if (state.isOriginalSealedWriter()) {
        state.requireSealedCopyRepair(grant, intent);
        return null; // Reinspect cannot attest the old writer as a copy.
      }
      if (state.isImportedPrefix()) {
        if (grant.getClaims().getPurpose() == org.apache.hadoop.hdfs.security.token.block
            .DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT
            && state.getVisiblePrefix() == block.getNumBytes()) {
          state.requireImportedPrefixInspection(grant, intent);
        } else {
          state.requireCopyReplacement(grant, intent);
          return null; // Classified extension/promotion requires full verified transfer.
        }
      } else {
        state.requireImportedInspection(grant, intent);
        if (!owned.blockDataExists() || !owned.metadataExists()) {
          state.requireSealedCopyRepair(grant, intent);
          return null; // Classified missing sealed pair needs a full verified replacement.
        }
      }
      label = state.toBytes();
    }
    authority.check();
    var evidence = inspectFinalizedReplica(block, member.getStorageId(), true, deadline);
    authority.check();
    if (!java.security.MessageDigest.isEqual(evidence.getContentDigest(),
        grant.getClaims().getContentDigest()) || !evidence.isSynced()) {
      throw new IOException("Existing native copy differs from expected signed content");
    }
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool)) {
      authority.check();
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, owned.getVolume());
      if (volumeMap.get(pool, block.getBlockId()) != owned
          || !java.util.Arrays.equals(label, store.read(block.getBlockId()).toBytes())) {
        throw new IOException("Existing delivery changed during physical inspection");
      }
    }
    return evidence;
  }

  @Override
  public void publishDatacenterAsyncDelivery(
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncDeliveryStage stage)
      throws IOException {
    var state = stage.publicationState();
    ExtendedBlock block = state.getBlock();
    String pool = block.getBlockPoolId();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        FsVolumeReferences references = getFsVolumeReferences()) {
      stage.checkPublication();
      var targetVolume = stage.publicationVolume();
      var targetStore = datanode.openDatacenterAsyncReplicaStateStore(pool, targetVolume);
      if (targetStore != null && targetStore.hasArmedBlockRelease(block.getBlockId())) {
        throw new IOException("Delivery refuses a released native replica");
      }
      if (targetStore != null && (targetStore.hasPendingPublication(block.getBlockId())
          || (volumeMap.get(pool, block.getBlockId()) != null
              && targetStore.hasState(block.getBlockId())
              && targetStore.read(block.getBlockId()).isImportedPrefix())
          || (targetStore.hasState(block.getBlockId())
              && (targetStore.read(block.getBlockId()).isOriginalSealedWriter()
                  || targetStore.read(block.getBlockId()).isImportedCopy())))) {
        for (var candidate : references) {
          var other = datanode.openDatacenterAsyncReplicaStateStore(pool, candidate);
          if (candidate != targetVolume && other != null
              && (other.hasState(block.getBlockId())
                  || other.hasPendingPublication(block.getBlockId()))) {
            throw new IOException("Seal promotion conflicts with retained state on another volume");
          }
        }
        DatacenterAsyncPrefixPublisher.publish(datanode, volumeMap, stage);
        return;
      }
      if (volumeMap.get(pool, block.getBlockId()) != null) {
        throw new IOException("Delivery import cannot replace a live native replica");
      }
      for (FsVolumeSpi candidate : references) {
        var label = datanode.openDatacenterAsyncReplicaStateStore(pool, candidate);
        if ((label != null && label.hasState(block.getBlockId()))
            || ((FsVolumeImpl) candidate).getBlockPoolSlice(pool)
                .protectedPendingLocation(block.getBlockId()) != null) {
          throw new IOException("Delivery import requires reconciliation of retained native state");
        }
      }
      FsVolumeImpl volume = (FsVolumeImpl) stage.publicationVolume();
      if (volume.isTransientStorage() || volume.getStorageType() == StorageType.PROVIDED
          || !volume.getStorageID().equals(state.getStorageId())) {
        throw new IOException("Delivery requires exact persistent native storage");
      }
      File destination = DatanodeUtil.idToBlockDir(volume.getFinalizedDir(pool),
          block.getBlockId());
      if (new File(destination, block.getBlockName()).exists()
          || new File(destination, DatanodeUtil.getMetaName(block.getBlockName(),
              block.getGenerationStamp())).exists()) {
        throw new IOException("Delivery refuses to replace unclassified native files");
      }
      var source = stage.prepareNativeSource();
      byte[] actual = DatacenterAsyncReplicaVerifier.verifyAdmitted(source, block, true, state,
          stage::checkPublication);
      if (!java.security.MessageDigest.isEqual(actual, state.getVisibleHash())) {
        throw new IOException("Native import differs from the signed sealed cut");
      }
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null) {
        throw new IOException("Delivery volume is not activated");
      }
      stage.persistPublication(store); // Classification survives crash BEFORE native file move.
      stage.checkPublication();
      var replica = (LocalReplica) volume.addFinalizedBlock(pool, block.getLocalBlock(), source, 0);
      DatacenterAsyncReplicaVerifier.syncLocation(replica, pool);
      stage.checkPublication();
      volumeMap.add(pool, replica);
      volume.getBlockPoolSlice(pool).protectedPublished(replica);
      volume.getBlockPoolSlice(pool).incrNumBlocks();
    }
  }

  @Override
  public org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence
      repairProtectedPrefix(ExtendedBlock prefix, String storageId,
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState expected,
      boolean sync, long deadline,
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence.Transaction tx)
      throws IOException {
    if (prefix == null || expected == null || tx == null || storageId == null) {
      throw new IOException("Missing protected repair scope");
    }
    String pool = prefix.getBlockPoolId();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, pool);
        FsVolumeReferences references = getFsVolumeReferences()) {
      tx.check();
      FsVolumeImpl chosen = null;
      for (FsVolumeSpi volume : references) {
        FsVolumeImpl nativeVolume = (FsVolumeImpl) volume;
        if (nativeVolume.getBlockPoolSlice(pool).protectedPendingLocation(prefix.getBlockId())
            != null) {
          if (chosen != null) {
            throw new IOException("Duplicate protected sources require explicit reconciliation");
          }
          chosen = nativeVolume;
        }
      }
      if (chosen == null || !storageId.equals(chosen.getStorageID())
          || chosen.isTransientStorage() || chosen.getStorageType() == StorageType.PROVIDED) {
        throw new IOException("No eligible startup-quarantined source on named storage");
      }
      org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store =
          datanode.openDatacenterAsyncReplicaStateStore(pool, chosen);
      if (store == null || !java.util.Arrays.equals(expected.toBytes(),
          store.read(prefix.getBlockId()).toBytes())) {
        throw new IOException("Protected repair local state changed");
      }
      ReplicaInfo live = volumeMap.get(pool, prefix.getBlockId());
      if (live != null && (live.getVolume() != chosen
          || live.getGenerationStamp() != expected.getBlock().getGenerationStamp()
          || live != chosen.getBlockPoolSlice(pool).protectedPublished(prefix.getBlockId()))) {
        throw new IOException("Protected repair conflicts with a live writer/version");
      }
      LocalReplica source = chosen.getBlockPoolSlice(pool).protectedPendingSource(expected);
      org.apache.hadoop.hdfs.server.datanode.fsdataset.ProtectedPrefixEvidence facts =
          DatacenterAsyncPrefixRebuilder.rebuild(source, prefix, expected, sync, deadline, tx);
      tx.check();
      tx.commit(facts); // Durable label before read publication; does not create writer authority.
      tx.check();
      if (!expected.isFinalized()) {
        ((ReplicaBeingWritten) source).setLastChecksumAndDataLen(expected.getVisiblePrefix(),
            facts.getLastVisibleChecksum());
      }
      volumeMap.add(pool, source);
      chosen.getBlockPoolSlice(pool).protectedPublished(source);
      return facts;
    }
  }

  @Override
  public FinalizedReplicaEvidence inspectFinalizedReplica(ExtendedBlock block, String storageId,
      boolean sync, long notAfterMs) throws IOException {
    if (block == null || block.getBlockId() == 0 || block.getGenerationStamp() <= 0
        || block.getNumBytes() <= 0 || storageId == null || storageId.isEmpty()) {
      throw new IOException("Invalid async finalized-replica scope");
    }
    DatacenterAsyncReplicaVerifier.checkDeadline(notAfterMs);
    try (FinalizedReplicaRead read = pinFinalizedReplicaRead(block, notAfterMs)) {
      if (!(read instanceof OwnedFinalizedRead)) {
        throw new IOException("Unsupported dataset pin for async replica inspection");
      }
      OwnedFinalizedRead owned = (OwnedFinalizedRead) read;
      FinalizedReplica pinned = owned.getReplica();
      if (!storageId.equals(pinned.getStorageUuid()) || pinned.getVolume().isTransientStorage()
          || pinned.getVolume().getStorageType() == StorageType.PROVIDED) {
        throw new IOException("Unsupported or wrong async replica storage");
      }
      short metadataVersion = org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.VERSION;
      byte[] protectedHash = null;
      org.apache.hadoop.util.DataChecksum protectedChecksum = null;
      if (DatacenterAsyncReplicaProtection.isProtected(block.getBlockPoolId(), owned.source)) {
        org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaStateStore store =
            datanode.openDatacenterAsyncReplicaStateStore(block.getBlockPoolId(),
            pinned.getVolume());
        if (store == null) {
          throw new IOException("Protected replica has no activated native metadata store");
        }
        org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState state =
            store.read(block.getBlockId());
        ExtendedBlock recorded = state.getBlock();
        if (!state.isFinalized() || recorded.getGenerationStamp() != block.getGenerationStamp()
            || recorded.getNumBytes() != block.getNumBytes()) {
          throw new IOException("Protected inspection requires exact finalized local state");
        }
        metadataVersion =
            org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader.DATACENTER_ASYNC_VERSION;
        protectedHash = state.getVisibleHash();
        protectedChecksum = state.getChecksum();
      }
      byte[] digest = DatacenterAsyncReplicaVerifier.verify(pinned, block, sync, notAfterMs,
          metadataVersion, protectedChecksum);
      if (protectedHash != null && !java.security.MessageDigest.isEqual(protectedHash, digest)) {
        throw new IOException("Protected replica content differs from its confirmed local hash");
      }
      // Hashing is outside the dataset lock. Recheck the ORIGINAL object, not
      // merely an equal version installed by a concurrent recovery/move.
      try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
          block.getBlockPoolId())) {
        ReplicaInfo current = getReplicaInfo(block);
        if (current != owned.source || current.getState() != ReplicaState.FINALIZED
            || current.getGenerationStamp() != block.getGenerationStamp()
            || current.getNumBytes() != block.getNumBytes()
            || current.getBlockDataLength() != block.getNumBytes()
            || !storageId.equals(current.getStorageUuid()) || !current.metadataExists()) {
          throw new IOException("Async replica changed during physical inspection");
        }
        DatacenterAsyncReplicaVerifier.checkDeadline(notAfterMs);
        if (sync) {
          DatacenterAsyncReplicaVerifier.syncLocation((LocalReplica) current,
              block.getBlockPoolId());
        }
        DatacenterAsyncReplicaVerifier.checkDeadline(notAfterMs);
        return new FinalizedReplicaEvidence(block, storageId, digest, sync);
      }
    }
  }

  @Override
  public FsVolumeImpl getVolume(final ExtendedBlock b) {
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
        b.getBlockPoolId())) {
      final ReplicaInfo r =
          volumeMap.get(b.getBlockPoolId(), b.getLocalBlock());
      return r != null ? (FsVolumeImpl) r.getVolume() : null;
    }
  }

  @Override // FsDatasetSpi
  public Block getStoredBlock(String bpid, long blkid)
      throws IOException {
    ReplicaInfo replicaForLock = volumeMap.get(bpid, blkid);
    if (replicaForLock == null) {
      return null;
    }
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.DIR,
        bpid, replicaForLock.getStorageUuid(),
        datasetSubLockStrategy.blockIdToSubLock(blkid))) {
      ReplicaInfo r = volumeMap.get(bpid, blkid);
      if (r == null) {
        return null;
      }
      return new Block(blkid, r.getBytesOnDisk(), r.getGenerationStamp());
    }
  }

  /** Publish one protected-volume logical usage cut while quarantine/purge cannot move files. */
  boolean refreshDatacenterAsyncReplicaUsage(FsVolumeImpl volume, String pool,
      java.util.function.LongConsumer publish) throws IOException {
    if (!datanode.isDatacenterAsyncStorageActivated(pool)) {
      return false; // Leave the ordinary backend path unchanged.
    }
    try (var lock = lockManager.readLock(LockLevel.BLOCK_POOl, pool)) {
      var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
      if (store == null) {
        return false;
      }
      long bytes = 0;
      for (var item : deepCopyReplica(pool)) {
        var replica = (ReplicaInfo) item;
        if (volume.getStorageID().equals(replica.getVolume().getStorageID())
            && !store.hasRetirement(replica.getBlockId())
            && !store.hasWriterTransition(replica.getBlockId())) {
          bytes = Math.addExact(bytes, replica.getBytesOnDisk());
          bytes = Math.addExact(bytes, replica.getMetadataLength());
        }
      }
      bytes = Math.addExact(bytes,
          store.retiredReplicaBytes(volume.getFinalizedDir(pool).toPath()));
      bytes = Math.addExact(bytes,
          store.writerTransitionReplicaBytes(volume.getRbwDir(pool).toPath(),
              volume.getFinalizedDir(pool).toPath()));
      // The callback is only the backend AtomicLong.set; no dataset reentry or IO here.
      publish.accept(bytes);
      return true;
    } catch (ArithmeticException overflow) {
      throw new IOException("Protected replica usage overflow", overflow);
    }
  }

  @Override
  public Set<? extends Replica> deepCopyReplica(String bpid)
      throws IOException {
    Set<ReplicaInfo> replicas = new HashSet<>();
    volumeMap.replicas(bpid, (iterator) -> {
      while (iterator.hasNext()) {
        ReplicaInfo b = iterator.next();
        replicas.add(b);
      }
    });
    return replicas;
  }

  /**
   * This should be primarily used for testing.
   * @return clone of replica store in datanode memory
   */
  ReplicaInfo fetchReplicaInfo(String bpid, long blockId) {
    ReplicaInfo r = volumeMap.get(bpid, blockId);
    if (r == null) {
      return null;
    }
    switch(r.getState()) {
    case FINALIZED:
    case RBW:
    case RWR:
    case RUR:
    case TEMPORARY:
      return new ReplicaBuilder(r.getState()).from(r).build();
    }
    return null;
  }
  
  @Override // FsDatasetSpi
  public LengthInputStream getMetaDataInputStream(ExtendedBlock b)
      throws IOException {
    ReplicaInfo info = getBlockReplica(b);
    requireUnpinnedReadAllowed(b.getBlockPoolId(), info);
    if (info == null || !info.metadataExists()) {
      return null;
    }
    DataNodeFaultInjector.get().delayGetMetaDataInputStream();
    return info.getMetadataInputStream(0);
  }

  final DataNode datanode;
  private final DataNodeMetrics dataNodeMetrics;
  final DataStorage dataStorage;
  private final FsVolumeList volumes;
  final Map<String, DatanodeStorage> storageMap;
  final FsDatasetAsyncDiskService asyncDiskService;
  final Daemon lazyWriter;
  final FsDatasetCache cacheManager;
  private final Configuration conf;
  private final int volFailuresTolerated;
  private final int volsConfigured;
  private volatile boolean fsRunning;

  // Recovery RBWs stay outside volumeMap until the NameNode authorizes packet WRITE.
  private final Map<String, Map<Long, DatacenterAsyncWriterAdopter.PreparedWriter>>
      preparedAsyncWriters = new ConcurrentHashMap<>();

  final ReplicaMap volumeMap;
  final Map<String, Set<Long>> deletingBlock;
  final RamDiskReplicaTracker ramDiskReplicaTracker;
  final RamDiskAsyncLazyPersistService asyncLazyPersistService;

  private static final int MAX_BLOCK_EVICTIONS_PER_ITERATION = 3;

  private final int smallBufferSize;

  final LocalFileSystem localFS;

  private boolean blockPinningEnabled;
  private final int maxDataLength;

  private final DataSetLockManager lockManager;
  private static String blockPoolId = "";

  // Make limited notify times from DirectoryScanner to NameNode.
  private final long maxDirScannerNotifyCount;
  private long curDirScannerNotifyCount;
  private long lastDirScannerNotifyTime;
  private volatile long lastDirScannerFinishTime;

  private final DataSetSubLockStrategy datasetSubLockStrategy;

  /**
   * An FSDataset has a directory where it loads its data files.
   */
  FsDatasetImpl(DataNode datanode, DataStorage storage, Configuration conf
      ) throws IOException {
    this.fsRunning = true;
    this.datanode = datanode;
    this.dataNodeMetrics = datanode.getMetrics();
    this.dataStorage = storage;
    this.conf = conf;
    this.smallBufferSize = DFSUtilClient.getSmallBufferSize(conf);
    this.lockManager = datanode.getDataSetLockManager();

    // The number of volumes required for operation is the total number
    // of volumes minus the number of failed volumes we can tolerate.
    volFailuresTolerated = datanode.getDnConf().getVolFailuresTolerated();

    Collection<StorageLocation> dataLocations = DataNode.getStorageLocations(conf);
    List<VolumeFailureInfo> volumeFailureInfos = getInitialVolumeFailureInfos(
        dataLocations, storage);

    volsConfigured = datanode.getDnConf().getVolsConfigured();
    int volsFailed = volumeFailureInfos.size();

    if (volFailuresTolerated < DataNode.MAX_VOLUME_FAILURE_TOLERATED_LIMIT
        || volFailuresTolerated >= volsConfigured) {
      throw new HadoopIllegalArgumentException("Invalid value configured for "
          + "dfs.datanode.failed.volumes.tolerated - " + volFailuresTolerated
          + ". Value configured is either less than maxVolumeFailureLimit or greater than "
          + "to the number of configured volumes (" + volsConfigured + ").");
    }
    if (volFailuresTolerated == DataNode.MAX_VOLUME_FAILURE_TOLERATED_LIMIT) {
      if (volsConfigured == volsFailed) {
        throw new DiskErrorException(
            "Too many failed volumes - " + "current valid volumes: "
                + storage.getNumStorageDirs() + ", volumes configured: "
                + volsConfigured + ", volumes failed: " + volsFailed
                + ", volume failures tolerated: " + volFailuresTolerated);
      }
    } else {
      if (volsFailed > volFailuresTolerated) {
        throw new DiskErrorException(
            "Too many failed volumes - " + "current valid volumes: "
                + storage.getNumStorageDirs() + ", volumes configured: "
                + volsConfigured + ", volumes failed: " + volsFailed
                + ", volume failures tolerated: " + volFailuresTolerated);
      }
    }

    storageMap = new ConcurrentHashMap<String, DatanodeStorage>();
    volumeMap = new ReplicaMap(lockManager);
    ramDiskReplicaTracker = RamDiskReplicaTracker.getInstance(conf, this);

    @SuppressWarnings("unchecked")
    final VolumeChoosingPolicy<FsVolumeImpl> blockChooserImpl =
        ReflectionUtils.newInstance(conf.getClass(
            DFSConfigKeys.DFS_DATANODE_FSDATASET_VOLUME_CHOOSING_POLICY_KEY,
            RoundRobinVolumeChoosingPolicy.class,
            VolumeChoosingPolicy.class), conf);
    volumes = new FsVolumeList(volumeFailureInfos, datanode.getBlockScanner(),
        blockChooserImpl, conf, datanode.getDiskMetrics());
    asyncDiskService = new FsDatasetAsyncDiskService(datanode, this);
    asyncLazyPersistService = new RamDiskAsyncLazyPersistService(datanode, conf);
    deletingBlock = new HashMap<String, Set<Long>>();

    for (int idx = 0; idx < storage.getNumStorageDirs(); idx++) {
      addVolume(storage.getStorageDir(idx));
    }
    setupAsyncLazyPersistThreads();

    cacheManager = new FsDatasetCache(this);

    // Start the lazy writer once we have built the replica maps.
    // We need to start the lazy writer even if MaxLockedMemory is set to
    // zero because we may have un-persisted replicas in memory from before
    // the process restart. To minimize the chances of data loss we'll
    // ensure they get written to disk now.
    if (ramDiskReplicaTracker.numReplicasNotPersisted() > 0 ||
        datanode.getDnConf().getMaxLockedMemory() > 0) {
      lazyWriter = new Daemon(new LazyWriter(conf));
      lazyWriter.start();
    } else {
      lazyWriter = null;
    }

    registerMBean(datanode.getDatanodeUuid());

    // Add a Metrics2 Source Interface. This is same
    // data as MXBean. We can remove the registerMbean call
    // in a release where we can break backward compatibility
    MetricsSystem ms = DefaultMetricsSystem.instance();
    ms.register("FSDatasetState", "FSDatasetState", this);

    localFS = FileSystem.getLocal(conf);
    blockPinningEnabled = conf.getBoolean(
      DFSConfigKeys.DFS_DATANODE_BLOCK_PINNING_ENABLED,
      DFSConfigKeys.DFS_DATANODE_BLOCK_PINNING_ENABLED_DEFAULT);
    maxDataLength = conf.getInt(
        CommonConfigurationKeys.IPC_MAXIMUM_DATA_LENGTH,
        CommonConfigurationKeys.IPC_MAXIMUM_DATA_LENGTH_DEFAULT);
    maxDirScannerNotifyCount = conf.getLong(
        DFSConfigKeys.DFS_DATANODE_DIRECTORYSCAN_MAX_NOTIFY_COUNT_KEY,
        DFSConfigKeys.DFS_DATANODE_DIRECTORYSCAN_MAX_NOTIFY_COUNT_DEFAULT);
    lastDirScannerNotifyTime = Time.monotonicNow();
    this.datasetSubLockStrategy = new DataNodeLayoutSubLockStrategy();
  }

  /**
   * Gets initial volume failure information for all volumes that failed
   * immediately at startup.  The method works by determining the set difference
   * between all configured storage locations and the actual storage locations in
   * use after attempting to put all of them into service.
   *
   * @return each storage location that has failed
   */
  private static List<VolumeFailureInfo> getInitialVolumeFailureInfos(
      Collection<StorageLocation> dataLocations, DataStorage storage) {
    Set<StorageLocation> failedLocationSet = new HashSet<>(dataLocations);
    for (Iterator<Storage.StorageDirectory> it = storage.dirIterator();
         it.hasNext(); ) {
      Storage.StorageDirectory sd = it.next();
      failedLocationSet.remove(sd.getStorageLocation());
    }
    List<VolumeFailureInfo> volumeFailureInfos = Lists.newArrayListWithCapacity(
        failedLocationSet.size());
    long failureDate = Time.now();
    for (StorageLocation failedStorageLocation: failedLocationSet) {
      volumeFailureInfos.add(new VolumeFailureInfo(failedStorageLocation,
          failureDate));
    }
    return volumeFailureInfos;
  }

  /**
   * Add the volume lock and all DIR locks of the given volume for a block pool.
   * @return the number of DIR locks added.
   */
  private int addVolumeLocks(String bpid, String storageId) {
    lockManager.addLock(LockLevel.VOLUME, bpid, storageId);
    List<String> subLockNames = datasetSubLockStrategy.getAllSubLockNames();
    for (String dir : subLockNames) {
      lockManager.addLock(LockLevel.DIR, bpid, storageId, dir);
    }
    return subLockNames.size();
  }

  /**
   * Remove all DIR locks and the volume lock of the given volume for a block pool.
   * @return the number of DIR locks removed.
   */
  private int removeVolumeLocks(String bpid, String storageId) {
    List<String> subLockNames = datasetSubLockStrategy.getAllSubLockNames();
    for (String dir : subLockNames) {
      lockManager.removeLock(LockLevel.DIR, bpid, storageId, dir);
    }
    lockManager.removeLock(LockLevel.VOLUME, bpid, storageId);
    return subLockNames.size();
  }

  /**
   * Activate a volume to serve requests.
   * @throws IOException if the storage UUID already exists.
   */
  private synchronized void activateVolume(
      ReplicaMap replicaMap,
      Storage.StorageDirectory sd, StorageType storageType,
      FsVolumeReference ref) throws IOException {
    String storageId = ref.getVolume().getStorageID();
    String[] bpids = volumeMap.getBlockPoolList();
    int numDirLocks = 0;
    for (String bp : bpids) {
      numDirLocks += addVolumeLocks(bp, storageId);
    }
    if (bpids.length > 0) {
      LOG.info("Added volume locks and {} DIR locks for volume {}, block pools: {}",
          numDirLocks, storageId, String.join(",", bpids));
    }
    DatanodeStorage dnStorage = storageMap.get(sd.getStorageUuid());
    if (dnStorage != null) {
      final String errorMsg = String.format(
          "Found duplicated storage UUID: %s in %s.",
          sd.getStorageUuid(), sd.getVersionFile());
      LOG.error(errorMsg);
      throw new IOException(errorMsg);
    }
    // Check if there is same storage type on the mount.
    // Only useful when same disk tiering is turned on.
    FsVolumeImpl volumeImpl = (FsVolumeImpl) ref.getVolume();
    FsVolumeReference checkRef = volumes
        .getMountVolumeMap()
        .getVolumeRefByMountAndStorageType(
            volumeImpl.getMount(), volumeImpl.getStorageType());
    if (checkRef != null) {
      final String errorMsg = String.format(
          "Storage type %s already exists on same mount: %s.",
          volumeImpl.getStorageType(), volumeImpl.getMount());
      checkRef.close();
      LOG.error(errorMsg);
      throw new IOException(errorMsg);
    }
    volumeMap.mergeAll(replicaMap);
    storageMap.put(sd.getStorageUuid(),
        new DatanodeStorage(sd.getStorageUuid(),
            DatanodeStorage.State.NORMAL,
            storageType));
    asyncDiskService.addVolume(volumeImpl);
    volumes.addVolume(ref);
  }

  private void addVolume(Storage.StorageDirectory sd) throws IOException {
    final StorageLocation storageLocation = sd.getStorageLocation();

    // If IOException raises from FsVolumeImpl() or getVolumeMap(), there is
    // nothing needed to be rolled back to make various data structures, e.g.,
    // storageMap and asyncDiskService, consistent.
    FsVolumeImpl fsVolume = new FsVolumeImplBuilder()
                              .setDataset(this)
                              .setStorageID(sd.getStorageUuid())
                              .setStorageDirectory(sd)
                              .setFileIoProvider(datanode.getFileIoProvider())
                              .setConf(this.conf)
                              .build();
    FsVolumeReference ref = fsVolume.obtainReference();
    // no need to acquire lock.
    ReplicaMap tempVolumeMap = new ReplicaMap();
    fsVolume.getVolumeMap(tempVolumeMap, ramDiskReplicaTracker);

    activateVolume(tempVolumeMap, sd, storageLocation.getStorageType(), ref);
    LOG.info("Added volume - " + storageLocation + ", StorageType: " +
        storageLocation.getStorageType());
  }

  @VisibleForTesting
  public FsVolumeImpl createFsVolume(String storageUuid,
      Storage.StorageDirectory sd,
      final StorageLocation location) throws IOException {
    return new FsVolumeImplBuilder()
        .setDataset(this)
        .setStorageID(storageUuid)
        .setStorageDirectory(sd)
        .setFileIoProvider(datanode.getFileIoProvider())
        .setConf(conf)
        .build();
  }

  @Override
  public void addVolume(final StorageLocation location,
      final List<NamespaceInfo> nsInfos)
      throws IOException {
    // Prepare volume in DataStorage
    final DataStorage.VolumeBuilder builder;
    try {
      builder = dataStorage.prepareVolume(datanode, location, nsInfos);
    } catch (IOException e) {
      volumes.addVolumeFailureInfo(new VolumeFailureInfo(location, Time.now()));
      throw e;
    }

    final Storage.StorageDirectory sd = builder.getStorageDirectory();

    StorageType storageType = location.getStorageType();
    final FsVolumeImpl fsVolume =
        createFsVolume(sd.getStorageUuid(), sd, location);
    // no need to add lock
    final ReplicaMap tempVolumeMap = new ReplicaMap();
    ArrayList<IOException> exceptions = Lists.newArrayList();

    for (final NamespaceInfo nsInfo : nsInfos) {
      String bpid = nsInfo.getBlockPoolID();
      try {
        fsVolume.addBlockPool(bpid, this.conf, this.timer);
        fsVolume.getVolumeMap(bpid, tempVolumeMap, ramDiskReplicaTracker);
      } catch (IOException e) {
        LOG.warn("Caught exception when adding " + fsVolume +
            ". Will throw later.", e);
        exceptions.add(e);
      }
    }
    if (!exceptions.isEmpty()) {
      try {
        sd.unlock();
      } catch (IOException e) {
        exceptions.add(e);
      }
      throw MultipleIOException.createIOException(exceptions);
    }

    final FsVolumeReference ref = fsVolume.obtainReference();
    setupAsyncLazyPersistThread(fsVolume);

    builder.build();
    activateVolume(tempVolumeMap, sd, storageType, ref);
    LOG.info("Added volume - " + location + ", StorageType: " + storageType);
  }

  /**
   * Removes a set of volumes from FsDataset.
   * @param storageLocsToRemove a set of
   * {@link StorageLocation}s for each volume.
   * @param clearFailure set true to clear failure information.
   */
  @Override
  public void removeVolumes(
      final Collection<StorageLocation> storageLocsToRemove,
      boolean clearFailure) {
    Collection<StorageLocation> storageLocationsToRemove =
        new ArrayList<>(storageLocsToRemove);
    Map<String, List<ReplicaInfo>> blkToInvalidate = new HashMap<>();
    List<String> storageToRemove = new ArrayList<>();
    // This object lock is protect data structure related volumes like add and
    // remove.This will obtain volumeMap lock again if access replicaInfo.
    synchronized (this) {
      for (int idx = 0; idx < dataStorage.getNumStorageDirs(); idx++) {
        Storage.StorageDirectory sd = dataStorage.getStorageDir(idx);
        final StorageLocation sdLocation = sd.getStorageLocation();
        LOG.info("Checking removing StorageLocation " +
            sdLocation + " with id " + sd.getStorageUuid());
        if (storageLocationsToRemove.contains(sdLocation)) {
          LOG.info("Removing StorageLocation " + sdLocation + " with id " +
              sd.getStorageUuid() + " from FsDataset.");
          // Disable the volume from the service.
          asyncDiskService.removeVolume(sd.getStorageUuid());
          volumes.removeVolume(sdLocation, clearFailure);
          volumes.waitVolumeRemoved(5000, this);
          for (String pool : preparedAsyncWriters.keySet()) {
            preparedAsyncWriters.computeIfPresent(pool, (ignored, writers) -> {
              writers.values().removeIf(writer -> writer.replica().getVolume()
                  .getStorageLocation().equals(sdLocation));
              return writers.isEmpty() ? null : writers;
            });
          }


          // Removed all replica information for the blocks on the volume.
          // Unlike updating the volumeMap in addVolume(), this operation does
          // not scan disks.
          for (String bpid : volumeMap.getBlockPoolList()) {
            List<ReplicaInfo> blocks = blkToInvalidate
                .computeIfAbsent(bpid, (k) -> new ArrayList<>());
            volumeMap.replicas(bpid, (iterator) -> {
              while (iterator.hasNext()) {
                ReplicaInfo block = iterator.next();
                final StorageLocation blockStorageLocation =
                    block.getVolume().getStorageLocation();
                LOG.trace("checking for block " + block.getBlockId() +
                    " with storageLocation " + blockStorageLocation);
                if (blockStorageLocation.equals(sdLocation)) {
                  blocks.add(block);
                  iterator.remove();
                }
              }
            });
          }
          storageToRemove.add(sd.getStorageUuid());
          storageLocationsToRemove.remove(sdLocation);
        }
      }

      // A reconfigure can remove the storage location which is already
      // removed when the failure was detected by DataNode#checkDiskErrorAsync.
      // Now, lets remove this from the failed volume list.
      if (clearFailure) {
        for (StorageLocation storageLocToRemove : storageLocationsToRemove) {
          volumes.removeVolumeFailureInfo(storageLocToRemove);
        }
      }
      setupAsyncLazyPersistThreads();
    }

    // Call this outside the lock.
    for (Map.Entry<String, List<ReplicaInfo>> entry :
        blkToInvalidate.entrySet()) {
      String bpid = entry.getKey();
      List<ReplicaInfo> blocks = entry.getValue();
      for (ReplicaInfo block : blocks) {
        invalidate(bpid, block);
      }
    }

    synchronized (this) {
      for (String storageUuid : storageToRemove) {
        storageMap.remove(storageUuid);
        String[] bpids = volumeMap.getBlockPoolList();
        int numDirLocks = 0;
        for (String bp : bpids) {
          numDirLocks += removeVolumeLocks(bp, storageUuid);
        }
        if (bpids.length > 0) {
          LOG.info("Removed volume locks and {} DIR locks for volume {}, block pools: {}",
              numDirLocks, storageUuid, String.join(",", bpids));
        }
      }
    }
  }

  /**
   * Return the total space used by dfs datanode
   */
  @Override // FSDatasetMBean
  public long getDfsUsed() throws IOException {
    return volumes.getDfsUsed();
  }

  /**
   * Return the total space used by dfs datanode
   */
  @Override // FSDatasetMBean
  public long getBlockPoolUsed(String bpid) throws IOException {
    return volumes.getBlockPoolUsed(bpid);
  }
  
  /**
   * Return true - if there are still valid volumes on the DataNode. 
   */
  @Override // FsDatasetSpi
  public boolean hasEnoughResource() {
    if (volFailuresTolerated == DataNode.MAX_VOLUME_FAILURE_TOLERATED_LIMIT) {
      // If volFailuresTolerated configured maxVolumeFailureLimit then minimum
      // one volume is required.
      return volumes.getVolumes().size() >= 1;
    } else {
      return getNumFailedVolumes() <= volFailuresTolerated;
    }
  }

  /**
   * Return total capacity, used and unused
   */
  @Override // FSDatasetMBean
  public long getCapacity() throws IOException {
    return volumes.getCapacity();
  }

  /**
   * Return how many bytes can still be stored in the FSDataset
   */
  @Override // FSDatasetMBean
  public long getRemaining() throws IOException {
    return volumes.getRemaining();
  }

  /**
   * Return the number of failed volumes in the FSDataset.
   */
  @Override // FSDatasetMBean
  public int getNumFailedVolumes() {
    return volumes.getVolumeFailureInfos().length;
  }

  @Override // FSDatasetMBean
  public String[] getFailedStorageLocations() {
    VolumeFailureInfo[] infos = volumes.getVolumeFailureInfos();
    List<String> failedStorageLocations = Lists.newArrayListWithCapacity(
        infos.length);
    for (VolumeFailureInfo info: infos) {
      failedStorageLocations.add(
          info.getFailedStorageLocation().toString());
    }
    return failedStorageLocations.toArray(
        new String[failedStorageLocations.size()]);
  }

  @Override // FSDatasetMBean
  public long getLastVolumeFailureDate() {
    long lastVolumeFailureDate = 0;
    for (VolumeFailureInfo info: volumes.getVolumeFailureInfos()) {
      long failureDate = info.getFailureDate();
      if (failureDate > lastVolumeFailureDate) {
        lastVolumeFailureDate = failureDate;
      }
    }
    return lastVolumeFailureDate;
  }

  @Override // FSDatasetMBean
  public long getEstimatedCapacityLostTotal() {
    long estimatedCapacityLostTotal = 0;
    for (VolumeFailureInfo info: volumes.getVolumeFailureInfos()) {
      estimatedCapacityLostTotal += info.getEstimatedCapacityLost();
    }
    return estimatedCapacityLostTotal;
  }

  @Override // FsDatasetSpi
  public VolumeFailureSummary getVolumeFailureSummary() {
    VolumeFailureInfo[] infos = volumes.getVolumeFailureInfos();
    if (infos.length == 0) {
      return null;
    }
    List<String> failedStorageLocations = Lists.newArrayListWithCapacity(
        infos.length);
    long lastVolumeFailureDate = 0;
    long estimatedCapacityLostTotal = 0;
    for (VolumeFailureInfo info: infos) {
      failedStorageLocations.add(
          info.getFailedStorageLocation().toString());
      long failureDate = info.getFailureDate();
      if (failureDate > lastVolumeFailureDate) {
        lastVolumeFailureDate = failureDate;
      }
      estimatedCapacityLostTotal += info.getEstimatedCapacityLost();
    }
    return new VolumeFailureSummary(
        failedStorageLocations.toArray(new String[failedStorageLocations.size()]),
        lastVolumeFailureDate, estimatedCapacityLostTotal);
  }

  @Override // FSDatasetMBean
  public long getCacheUsed() {
    return cacheManager.getCacheUsed();
  }

  @Override // FSDatasetMBean
  public long getCacheCapacity() {
    return cacheManager.getCacheCapacity();
  }

  @Override // FSDatasetMBean
  public long getNumBlocksFailedToCache() {
    return cacheManager.getNumBlocksFailedToCache();
  }

  @Override // FSDatasetMBean
  public long getNumBlocksFailedToUncache() {
    return cacheManager.getNumBlocksFailedToUncache();
  }

  /**
   * Get metrics from the metrics source
   *
   * @param collector to contain the resulting metrics snapshot
   * @param all if true, return all metrics even if unchanged.
   */
  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    try {
      DataNodeMetricHelper.getMetrics(collector, this, "FSDatasetState");
    } catch (Exception e) {
        LOG.warn("Exception thrown while metric collection. Exception : "
          + e.getMessage());
    }
  }

  @Override // FSDatasetMBean
  public long getNumBlocksCached() {
    return cacheManager.getNumBlocksCached();
  }

  /**
   * Find the block's on-disk length
   */
  @Override // FsDatasetSpi
  public long getLength(ExtendedBlock b) throws IOException {
    return getBlockReplica(b).getBlockDataLength();
  }

  /**
   * Get File name for a given block.
   */
  private ReplicaInfo getBlockReplica(ExtendedBlock b) throws IOException {
    return getBlockReplica(b.getBlockPoolId(), b.getBlockId());
  }
  
  /**
   * Get File name for a given block.
   */
  ReplicaInfo getBlockReplica(String bpid, long blockId) throws IOException {
    ReplicaInfo r = validateBlockFile(bpid, blockId);
    if (r == null) {
      throw new FileNotFoundException("BlockId " + blockId + " is not valid.");
    }
    return r;
  }

  @Override // FsDatasetSpi
  public InputStream getBlockInputStream(ExtendedBlock b,
      long seekOffset) throws IOException {

    ReplicaInfo info;
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      info = volumeMap.get(b.getBlockPoolId(), b.getLocalBlock());
    }

    if (info != null && info.getVolume().isTransientStorage()) {
      ramDiskReplicaTracker.touch(b.getBlockPoolId(), b.getBlockId());
      datanode.getMetrics().incrRamDiskBlocksReadHits();
    }

    if (info == null) {
      throw new IOException("No data exists for block " + b);
    }
    requireUnpinnedReadAllowed(b.getBlockPoolId(), info);
    return getBlockInputStreamWithCheckingPmemCache(info, b, seekOffset);
  }

  /**
   * Check whether the replica is cached to persistent memory.
   * If so, get DataInputStream of the corresponding cache file on pmem.
   */
  private InputStream getBlockInputStreamWithCheckingPmemCache(
      ReplicaInfo info, ExtendedBlock b, long seekOffset) throws IOException {
    String cachePath = cacheManager.getReplicaCachePath(
        b.getBlockPoolId(), b.getBlockId());
    if (cachePath != null) {
      long addr = cacheManager.getCacheAddress(
          b.getBlockPoolId(), b.getBlockId());
      if (addr != -1) {
        LOG.debug("Get InputStream by cache address.");
        return FsDatasetUtil.getDirectInputStream(
            addr + seekOffset, info.getBlockDataLength() - seekOffset);
      }
      LOG.debug("Get InputStream by cache file path.");
      return FsDatasetUtil.getInputStreamAndSeek(
          new File(cachePath), seekOffset);
    }
    return info.getDataInputStream(seekOffset);
  }

  /**
   * Get the meta info of a block stored in volumeMap. To find a block,
   * block pool Id, block Id and generation stamp must match.
   * @param b extended block
   * @return the meta replica information
   * @throws ReplicaNotFoundException if no entry is in the map or 
   *                        there is a generation stamp mismatch
   */
  ReplicaInfo getReplicaInfo(ExtendedBlock b)
      throws ReplicaNotFoundException {
    ReplicaInfo info = volumeMap.get(b.getBlockPoolId(), b.getLocalBlock());
    if (info == null) {
      if (volumeMap.get(b.getBlockPoolId(), b.getLocalBlock().getBlockId())
          == null) {
        throw new ReplicaNotFoundException(
            ReplicaNotFoundException.NON_EXISTENT_REPLICA + b);
      } else {
        throw new ReplicaNotFoundException(
            ReplicaNotFoundException.UNEXPECTED_GS_REPLICA + b);
      }
    }
    return info;
  }

  /**
   * Get the meta info of a block stored in volumeMap. Block is looked up
   * without matching the generation stamp.
   * @param bpid block pool Id
   * @param blkid block Id
   * @return the meta replica information; null if block was not found
   * @throws ReplicaNotFoundException if no entry is in the map or 
   *                        there is a generation stamp mismatch
   */
  @VisibleForTesting
  ReplicaInfo getReplicaInfo(String bpid, long blkid)
      throws ReplicaNotFoundException {
    ReplicaInfo info = volumeMap.get(bpid, blkid);
    if (info == null) {
      throw new ReplicaNotFoundException(
          ReplicaNotFoundException.NON_EXISTENT_REPLICA + bpid + ":" + blkid);
    }
    return info;
  }

  String getStorageUuidForLock(ExtendedBlock b)
      throws ReplicaNotFoundException {
    return getReplicaInfo(b.getBlockPoolId(), b.getBlockId())
        .getStorageUuid();
  }

  /**
   * Returns handles to the block file and its metadata file
   */
  @Override // FsDatasetSpi
  public ReplicaInputStreams getTmpInputStreams(ExtendedBlock b,
      long blkOffset, long metaOffset) throws IOException {
    try (AutoCloseDataSetLock l = lockManager.readLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      ReplicaInfo info = getReplicaInfo(b);
      FsVolumeReference ref = info.getVolume().obtainReference();
      try {
        InputStream blockInStream = info.getDataInputStream(blkOffset);
        try {
          InputStream metaInStream = info.getMetadataInputStream(metaOffset);
          return new ReplicaInputStreams(
              blockInStream, metaInStream, ref, datanode.getFileIoProvider());
        } catch (IOException e) {
          IOUtils.cleanupWithLogger(null, blockInStream);
          throw e;
        }
      } catch (IOException e) {
        IOUtils.cleanupWithLogger(null, ref);
        throw e;
      }
    }
  }

  static File moveBlockFiles(Block b, ReplicaInfo replicaInfo, File destdir)
      throws IOException {
    final File dstfile = new File(destdir, b.getBlockName());
    final File dstmeta = FsDatasetUtil.getMetaFile(dstfile, b.getGenerationStamp());
    try {
      replicaInfo.renameMeta(DatanodeUtil.fileToURI(dstmeta));
    } catch (IOException e) {
      throw new IOException("Failed to move meta file for " + b
          + " from " + replicaInfo.getMetadataURI() + " to " + dstmeta, e);
    }
    try {
      replicaInfo.renameData(DatanodeUtil.fileToURI(dstfile));
    } catch (IOException e) {
      throw new IOException("Failed to move block file for " + b
          + " from " + replicaInfo.getBlockURI() + " to "
          + dstfile.getAbsolutePath(), e);
    }
    if (LOG.isDebugEnabled()) {
      LOG.debug("addFinalizedBlock: Moved " + replicaInfo.getMetadataURI()
          + " to " + dstmeta + " and " + replicaInfo.getBlockURI()
          + " to " + dstfile);
    }
    return dstfile;
  }

  /**
   * Copy the block and meta files for the given block to the given destination.
   * @return the new meta and block files.
   * @throws IOException
   */
  static File[] copyBlockFiles(long blockId, long genStamp,
      ReplicaInfo srcReplica, File destRoot, boolean calculateChecksum,
      int smallBufferSize, final Configuration conf) throws IOException {
    final File destDir = DatanodeUtil.idToBlockDir(destRoot, blockId);
    // blockName is same as the filename for the block
    final File dstFile = new File(destDir, srcReplica.getBlockName());
    final File dstMeta = FsDatasetUtil.getMetaFile(dstFile, genStamp);
    return copyBlockFiles(srcReplica, dstMeta, dstFile, calculateChecksum,
        smallBufferSize, conf);
  }

  /**
   * Link the block and meta files for the given block to the given destination.
   * @return the new meta and block files.
   * @throws IOException
   */
  static File[] hardLinkBlockFiles(long blockId, long genStamp,
      ReplicaInfo srcReplica, File destRoot) throws IOException {
    final File destDir = DatanodeUtil.idToBlockDir(destRoot, blockId);
    // blockName is same as the filename for the block
    final File dstFile = new File(destDir, srcReplica.getBlockName());
    final File dstMeta = FsDatasetUtil.getMetaFile(dstFile, genStamp);
    return hardLinkBlockFiles(srcReplica, dstMeta, dstFile);
  }

  static File[] copyBlockFiles(ReplicaInfo srcReplica, File dstMeta,
                               File dstFile, boolean calculateChecksum,
                               int smallBufferSize, final Configuration conf)
      throws IOException {

    if (calculateChecksum) {
      computeChecksum(srcReplica, dstMeta, smallBufferSize, conf);
    } else {
      try {
        srcReplica.copyMetadata(DatanodeUtil.fileToURI(dstMeta));
      } catch (IOException e) {
        throw new IOException("Failed to copy " + srcReplica + " metadata to "
            + dstMeta, e);
      }
    }
    try {
      srcReplica.copyBlockdata(DatanodeUtil.fileToURI(dstFile));
    } catch (IOException e) {
      throw new IOException("Failed to copy " + srcReplica + " block file to "
          + dstFile, e);
    }
    if (LOG.isDebugEnabled()) {
      if (calculateChecksum) {
        LOG.debug("Copied " + srcReplica.getMetadataURI() + " meta to "
            + dstMeta + " and calculated checksum");
      } else {
        LOG.debug("Copied " + srcReplica.getBlockURI() + " to " + dstFile);
      }
    }
    return new File[] {dstMeta, dstFile};
  }

  static File[] hardLinkBlockFiles(ReplicaInfo srcReplica, File dstMeta,
      File dstFile)
      throws IOException {
    FsVolumeSpi srcReplicaVolume = srcReplica.getVolume();
    File destParentFile = dstFile.getParentFile();
    // Create parent folder if not exists.
    boolean isDirCreated = srcReplica.getFileIoProvider()
        .mkdirs(srcReplicaVolume, destParentFile);
    LOG.trace("Dir creation of {} on volume {} {}", destParentFile,
        srcReplicaVolume, isDirCreated ? "succeeded" : "failed");
    URI srcReplicaUri = srcReplica.getBlockURI();
    try {
      HardLink.createHardLink(
          new File(srcReplicaUri), dstFile);
    } catch (IOException e) {
      throw new IOException("Failed to hardLink "
          + srcReplica + " block file to "
          + dstFile, e);
    }
    try {
      HardLink.createHardLink(
          new File(srcReplica.getMetadataURI()), dstMeta);
    } catch (IOException e) {
      throw new IOException("Failed to hardLink "
          + srcReplica + " metadata to "
          + dstMeta, e);
    }
    LOG.debug("Linked {} to {} . Dest meta file: {}", srcReplicaUri, dstFile,
        dstMeta);
    return new File[]{dstMeta, dstFile};
  }

  /**
   * Move block files from one storage to another storage.
   * @return Returns the Old replicaInfo
   * @throws IOException
   */
  @Override
  public ReplicaInfo moveBlockAcrossStorage(ExtendedBlock block,
      StorageType targetStorageType, String targetStorageId)
      throws IOException {
    checkLegacyReplicaMutationAllowed(block, "legacy storage move");
    ReplicaInfo replicaInfo = getReplicaInfo(block);
    if (replicaInfo.getState() != ReplicaState.FINALIZED) {
      throw new ReplicaNotFoundException(
          ReplicaNotFoundException.UNFINALIZED_REPLICA + block);
    }
    if (replicaInfo.getNumBytes() != block.getNumBytes()) {
      throw new IOException("Corrupted replica " + replicaInfo
          + " with a length of " + replicaInfo.getNumBytes()
          + " expected length is " + block.getNumBytes());
    }
    if (replicaInfo.getVolume().getStorageType() == targetStorageType) {
      throw new ReplicaAlreadyExistsException("Replica " + replicaInfo
          + " already exists on storage " + targetStorageType);
    }

    if (replicaInfo.isOnTransientStorage()) {
      // Block movement from RAM_DISK will be done by LazyPersist mechanism
      throw new IOException("Replica " + replicaInfo
          + " cannot be moved from storageType : "
          + replicaInfo.getVolume().getStorageType());
    }

    FsVolumeReference volumeRef = null;
    boolean shouldConsiderSameMountVolume =
        shouldConsiderSameMountVolume(replicaInfo.getVolume(),
            targetStorageType, targetStorageId);
    boolean useVolumeOnSameMount = false;

    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
        block.getBlockPoolId())) {
      if (shouldConsiderSameMountVolume) {
        volumeRef = volumes.getVolumeByMount(targetStorageType,
            ((FsVolumeImpl) replicaInfo.getVolume()).getMount(),
            block.getNumBytes());
        if (volumeRef != null) {
          useVolumeOnSameMount = true;
        }
      }
      if (!useVolumeOnSameMount) {
        volumeRef = volumes.getNextVolume(
            targetStorageType,
            targetStorageId,
            block.getNumBytes()
        );
      }
    }
    try {
      LOG.debug("moving block {} from {} to {}", block,
            replicaInfo.getVolume(), volumeRef.getVolume());
      moveBlock(block, replicaInfo, volumeRef, useVolumeOnSameMount);
      datanode.getMetrics().incrReplaceBlockOpOnSameHost();
      if (useVolumeOnSameMount) {
        datanode.getMetrics().incrReplaceBlockOpOnSameMount();
      }
    } finally {
      if (volumeRef != null) {
        volumeRef.close();
      }
    }

    // Replace the old block if any to reschedule the scanning.
    return replicaInfo;
  }

  /**
   * When configuring DISK/ARCHIVE on same volume,
   * check if we should find the counterpart on the same disk mount.
   */
  @VisibleForTesting
  boolean shouldConsiderSameMountVolume(FsVolumeSpi fsVolume,
      StorageType targetStorageType, String targetStorageID) {
    if (targetStorageID != null && !targetStorageID.isEmpty()) {
      return false;
    }
    if (!(fsVolume instanceof FsVolumeImpl)
        || ((FsVolumeImpl) fsVolume).getMount().isEmpty()) {
      return false;
    }
    StorageType sourceStorageType = fsVolume.getStorageType();
    // Source/dest storage types are different
    if (sourceStorageType == targetStorageType) {
      return false;
    }
    // Source/dest storage types are either DISK or ARCHIVE.
    return StorageType.allowSameDiskTiering(sourceStorageType)
        && StorageType.allowSameDiskTiering(targetStorageType);
  }

  /**
   * Moves a block from a given volume to another.
   *
   * @param block       - Extended Block
   * @param replicaInfo - ReplicaInfo
   * @param volumeRef   - Volume Ref - Closed by caller.
   * @param moveBlockToLocalMount   - Whether we use shortcut
   *                               to move block on same mount.
   * @return newReplicaInfo
   * @throws IOException
   */
  @VisibleForTesting
  ReplicaInfo moveBlock(ExtendedBlock block, ReplicaInfo replicaInfo,
      FsVolumeReference volumeRef, boolean moveBlockToLocalMount)
      throws IOException {
    ReplicaInfo newReplicaInfo;
    if (moveBlockToLocalMount) {
      newReplicaInfo = moveReplicaToVolumeOnSameMount(block, replicaInfo,
          volumeRef);
    } else {
      newReplicaInfo = copyReplicaToVolume(block, replicaInfo,
          volumeRef);
    }

    finalizeNewReplica(newReplicaInfo, block);
    removeOldReplica(replicaInfo, newReplicaInfo, block.getBlockPoolId());
    return newReplicaInfo;
  }

  /**
   * Cleanup the replicaInfo object passed.
   *
   * @param bpid           - block pool id
   * @param replicaInfo    - ReplicaInfo
   */
  private void cleanupReplica(String bpid, ReplicaInfo replicaInfo) {
    if (replicaInfo.deleteBlockData() || !replicaInfo.blockDataExists()) {
      FsVolumeImpl volume = (FsVolumeImpl) replicaInfo.getVolume();
      volume.onBlockFileDeletion(bpid, replicaInfo.getBytesOnDisk());
      if (replicaInfo.deleteMetadata() || !replicaInfo.metadataExists()) {
        volume.onMetaFileDeletion(bpid, replicaInfo.getMetadataLength());
      }
    }
  }

  /**
   * Create a new temporary replica of replicaInfo object in specified volume.
   *
   * @param block       - Extended Block
   * @param replicaInfo - ReplicaInfo
   * @param volumeRef   - Volume Ref - Closed by caller.
   * @return newReplicaInfo new replica object created in specified volume.
   * @throws IOException
   */
  @VisibleForTesting
  ReplicaInfo copyReplicaToVolume(ExtendedBlock block, ReplicaInfo replicaInfo,
      FsVolumeReference volumeRef) throws IOException {
    FsVolumeImpl targetVolume = (FsVolumeImpl) volumeRef.getVolume();
    // Copy files to temp dir first
    ReplicaInfo newReplicaInfo = targetVolume.moveBlockToTmpLocation(block,
        replicaInfo, smallBufferSize, conf);
    return newReplicaInfo;
  }

  /**
   * Shortcut to use hardlink to move blocks on same mount.
   * This is useful when moving blocks between storage types on same disk mount.
   * Two cases need to be considered carefully:
   * 1) Datanode restart in the middle should not cause data loss.
   *    We use hardlink to avoid this.
   * 2) Finalized blocks can be reopened to append.
   *    This is already handled by dataset lock and gen stamp.
   *    See HDFS-12942
   *
   * @param block       - Extended Block
   * @param replicaInfo - ReplicaInfo
   * @param volumeRef   - Volume Ref - Closed by caller.
   * @return newReplicaInfo new replica object created in specified volume.
   * @throws IOException
   */
  @VisibleForTesting
  ReplicaInfo moveReplicaToVolumeOnSameMount(ExtendedBlock block,
      ReplicaInfo replicaInfo,
      FsVolumeReference volumeRef) throws IOException {
    FsVolumeImpl targetVolume = (FsVolumeImpl) volumeRef.getVolume();
    // Move files to temp dir first
    ReplicaInfo newReplicaInfo = targetVolume.hardLinkBlockToTmpLocation(block,
        replicaInfo);
    return newReplicaInfo;
  }

  /**
   * Finalizes newReplica by calling finalizeReplica internally.
   *
   * @param newReplicaInfo - ReplicaInfo
   * @param block          - Extended Block
   * @throws IOException
   */
  @VisibleForTesting
  void finalizeNewReplica(ReplicaInfo newReplicaInfo,
      ExtendedBlock block) throws IOException {
    // Finalize the copied files
    try {
      String bpid = block.getBlockPoolId();
      finalizeReplica(bpid, newReplicaInfo);
      FsVolumeImpl volume = (FsVolumeImpl) newReplicaInfo.getVolume();
      volume.incrNumBlocks(bpid);
    } catch (IOException ioe) {
      // Cleanup block data and metadata
      // Decrement of dfsUsed and noOfBlocks for volume not required
      newReplicaInfo.deleteBlockData();
      newReplicaInfo.deleteMetadata();
      throw ioe;
    }
  }

  /**
   * Moves a given block from one volume to another volume. This is used by disk
   * balancer.
   *
   * @param block       - ExtendedBlock
   * @param destination - Destination volume
   * @return Old replica info
   */
  @Override
  public ReplicaInfo moveBlockAcrossVolumes(ExtendedBlock block, FsVolumeSpi
      destination) throws IOException {
    checkLegacyReplicaMutationAllowed(block, "legacy volume move");
    ReplicaInfo replicaInfo = getReplicaInfo(block);
    if (replicaInfo.getState() != ReplicaState.FINALIZED) {
      throw new ReplicaNotFoundException(
          ReplicaNotFoundException.UNFINALIZED_REPLICA + block);
    }

    FsVolumeReference volumeRef = null;

    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
        block.getBlockPoolId())) {
      volumeRef = destination.obtainReference();
    }

    try {
      moveBlock(block, replicaInfo, volumeRef, false);
    } finally {
      if (volumeRef != null) {
        volumeRef.close();
      }
    }
    return replicaInfo;
  }

  @Override
  public DataNodeLockManager<AutoCloseDataSetLock> acquireDatasetLockManager() {
    return lockManager;
  }

  /**
   * Compute and store the checksum for a block file that does not already have
   * its checksum computed.
   *
   * @param srcReplica source {@link ReplicaInfo}, containing only the checksum
   *     header, not a calculated checksum
   * @param dstMeta destination meta file, into which this method will write a
   *     full computed checksum
   * @param smallBufferSize buffer size to use
   * @param conf the {@link Configuration}
   * @throws IOException
   */
  static void computeChecksum(ReplicaInfo srcReplica, File dstMeta,
      int smallBufferSize, final Configuration conf)
      throws IOException {
    final File srcMeta = new File(srcReplica.getMetadataURI());

    DataChecksum checksum;
    try (FileInputStream fis =
             srcReplica.getFileIoProvider().getFileInputStream(
                 srcReplica.getVolume(), srcMeta)) {
      checksum = BlockMetadataHeader.readDataChecksum(
          fis, DFSUtilClient.getIoFileBufferSize(conf), srcMeta);
    }

    final byte[] data = new byte[1 << 16];
    final byte[] crcs = new byte[checksum.getChecksumSize(data.length)];

    DataOutputStream metaOut = null;
    try {
      File parentFile = dstMeta.getParentFile();
      if (parentFile != null) {
        if (!parentFile.mkdirs() && !parentFile.isDirectory()) {
          throw new IOException("Destination '" + parentFile
              + "' directory cannot be created");
        }
      }
      metaOut = new DataOutputStream(new BufferedOutputStream(
          Files.newOutputStream(dstMeta.toPath()), smallBufferSize));
      BlockMetadataHeader.writeHeader(metaOut, checksum);

      int offset = 0;
      try (InputStream dataIn = srcReplica.getDataInputStream(0)) {

        for (int n; (n = dataIn.read(data, offset, data.length - offset)) != -1; ) {
          if (n > 0) {
            n += offset;
            offset = n % checksum.getBytesPerChecksum();
            final int length = n - offset;

            if (length > 0) {
              checksum.calculateChunkedSums(data, 0, length, crcs, 0);
              metaOut.write(crcs, 0, checksum.getChecksumSize(length));

              System.arraycopy(data, length, data, 0, offset);
            }
          }
        }
      }

      // calculate and write the last crc
      checksum.calculateChunkedSums(data, 0, offset, crcs, 0);
      metaOut.write(crcs, 0, 4);
      metaOut.close();
      metaOut = null;
    } finally {
      IOUtils.closeStream(metaOut);
    }
  }


  @Override  // FsDatasetSpi
  public ReplicaHandler append(ExtendedBlock b,
      long newGS, long expectedBlockLen) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy append");
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      // If the block was successfully finalized because all packets
      // were successfully processed at the Datanode but the ack for
      // some of the packets were not received by the client. The client
      // re-opens the connection and retries sending those packets.
      // The other reason is that an "append" is occurring to this block.

      // check the validity of the parameter
      if (newGS < b.getGenerationStamp()) {
        throw new IOException("The new generation stamp " + newGS +
            " should be greater than the replica " + b + "'s generation stamp");
      }
      ReplicaInfo replicaInfo = getReplicaInfo(b);
      LOG.info("Appending to " + replicaInfo);
      if (replicaInfo.getState() != ReplicaState.FINALIZED) {
        throw new ReplicaNotFoundException(
            ReplicaNotFoundException.UNFINALIZED_REPLICA + b);
      }
      if (replicaInfo.getNumBytes() != expectedBlockLen) {
        throw new IOException("Corrupted replica " + replicaInfo +
            " with a length of " + replicaInfo.getNumBytes() +
            " expected length is " + expectedBlockLen);
      }

      FsVolumeReference ref = replicaInfo.getVolume().obtainReference();
      ReplicaInPipeline replica = null;
      try {
        replica = append(b.getBlockPoolId(), replicaInfo, newGS,
            b.getNumBytes());
      } catch (IOException e) {
        IOUtils.cleanupWithLogger(null, ref);
        throw e;
      }
      return new ReplicaHandler(replica, ref);
    }
  }
  
  /** Append to a finalized replica
   * Change a finalized replica to be a RBW replica and 
   * bump its generation stamp to be the newGS
   * 
   * @param bpid block pool Id
   * @param replicaInfo a finalized replica
   * @param newGS new generation stamp
   * @param estimateBlockLen estimate block length
   * @return a RBW replica
   * @throws IOException if moving the replica from finalized directory 
   *         to rbw directory fails
   */
  private ReplicaInPipeline append(String bpid,
      ReplicaInfo replicaInfo, long newGS, long estimateBlockLen)
      throws IOException {
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        bpid, replicaInfo.getStorageUuid(),
        datasetSubLockStrategy.blockIdToSubLock(replicaInfo.getBlockId()))) {
      // If the block is cached, start uncaching it.
      if (replicaInfo.getState() != ReplicaState.FINALIZED) {
        throw new IOException("Only a Finalized replica can be appended to; "
            + "Replica with blk id " + replicaInfo.getBlockId() + " has state "
            + replicaInfo.getState());
      }
      // If the block is cached, start uncaching it.
      cacheManager.uncacheBlock(bpid, replicaInfo.getBlockId());

      // If there are any hardlinks to the block, break them.  This ensures
      // we are not appending to a file that is part of a previous/ directory.
      replicaInfo.breakHardLinksIfNeeded();

      FsVolumeImpl v = (FsVolumeImpl)replicaInfo.getVolume();
      ReplicaInPipeline rip = v.append(bpid, replicaInfo,
          newGS, estimateBlockLen);
      if (rip.getReplicaInfo().getState() != ReplicaState.RBW) {
        throw new IOException("Append on block " + replicaInfo.getBlockId() +
            " returned a replica of state " + rip.getReplicaInfo().getState()
            + "; expected RBW");
      }
      // Replace finalized replica by a RBW replica in replicas map
      volumeMap.add(bpid, rip.getReplicaInfo());
      return rip;
    }
  }

  @SuppressWarnings("serial")
  private static class MustStopExistingWriter extends Exception {
    private final ReplicaInPipeline rip;

    MustStopExistingWriter(ReplicaInPipeline rip) {
      this.rip = rip;
    }

    ReplicaInPipeline getReplicaInPipeline() {
      return rip;
    }
  }

  private ReplicaInfo recoverCheck(ExtendedBlock b, long newGS, 
      long expectedBlockLen) throws IOException, MustStopExistingWriter {
    ReplicaInfo replicaInfo = getReplicaInfo(b.getBlockPoolId(), b.getBlockId());
    
    // check state
    if (replicaInfo.getState() != ReplicaState.FINALIZED &&
        replicaInfo.getState() != ReplicaState.RBW) {
      throw new ReplicaNotFoundException(
          ReplicaNotFoundException.UNFINALIZED_AND_NONRBW_REPLICA + replicaInfo);
    }

    // check generation stamp
    long replicaGenerationStamp = replicaInfo.getGenerationStamp();
    if (replicaGenerationStamp < b.getGenerationStamp() ||
        replicaGenerationStamp > newGS) {
      throw new ReplicaNotFoundException(
          ReplicaNotFoundException.UNEXPECTED_GS_REPLICA + replicaGenerationStamp
          + ". Expected GS range is [" + b.getGenerationStamp() + ", " + 
          newGS + "].");
    }
    
    // stop the previous writer before check a replica's length
    long replicaLen = replicaInfo.getNumBytes();
    if (replicaInfo.getState() == ReplicaState.RBW) {
      ReplicaInPipeline rbw = (ReplicaInPipeline) replicaInfo;
      if (!rbw.attemptToSetWriter(null, Thread.currentThread())) {
        throw new MustStopExistingWriter(rbw);
      }
      // check length: bytesRcvd, bytesOnDisk, and bytesAcked should be the same
      if (replicaLen != rbw.getBytesOnDisk() 
          || replicaLen != rbw.getBytesAcked()) {
        throw new ReplicaAlreadyExistsException("RBW replica " + replicaInfo + 
            "bytesRcvd(" + rbw.getNumBytes() + "), bytesOnDisk(" + 
            rbw.getBytesOnDisk() + "), and bytesAcked(" + rbw.getBytesAcked() +
            ") are not the same.");
      }
    }
    
    // check block length
    if (replicaLen != expectedBlockLen) {
      throw new IOException("Corrupted replica " + replicaInfo + 
          " with a length of " + replicaLen + 
          " expected length is " + expectedBlockLen);
    }
    
    return replicaInfo;
  }

  @Override  // FsDatasetSpi
  public ReplicaHandler recoverAppend(
      ExtendedBlock b, long newGS, long expectedBlockLen) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy append recovery");
    LOG.info("Recover failed append to " + b);

    while (true) {
      try {
        try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
            b.getBlockPoolId(), getStorageUuidForLock(b),
            datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
          ReplicaInfo replicaInfo = recoverCheck(b, newGS, expectedBlockLen);
          FsVolumeReference ref = replicaInfo.getVolume().obtainReference();
          ReplicaInPipeline replica;
          try {
            // change the replica's state/gs etc.
            if (replicaInfo.getState() == ReplicaState.FINALIZED) {
              replica = append(b.getBlockPoolId(), replicaInfo,
                               newGS, b.getNumBytes());
            } else { //RBW
              replicaInfo.bumpReplicaGS(newGS);
              replica = (ReplicaInPipeline) replicaInfo;
            }
          } catch (IOException e) {
            IOUtils.cleanupWithLogger(null, ref);
            throw e;
          }
          return new ReplicaHandler(replica, ref);
        }
      } catch (MustStopExistingWriter e) {
        e.getReplicaInPipeline()
            .stopWriter(datanode.getDnConf().getXceiverStopTimeout());
      }
    }
  }

  @Override // FsDatasetSpi
  public Replica recoverClose(ExtendedBlock b, long newGS,
      long expectedBlockLen) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy close recovery");
    LOG.info("Recover failed close {}, new GS:{}, expectedBlockLen:{}",
        b, newGS, expectedBlockLen);
    while (true) {
      try {
        try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
            b.getBlockPoolId(), getStorageUuidForLock(b),
            datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
          // check replica's state
          ReplicaInfo replicaInfo = recoverCheck(b, newGS, expectedBlockLen);
          // bump the replica's GS
          replicaInfo.bumpReplicaGS(newGS);
          // finalize the replica if RBW
          if (replicaInfo.getState() == ReplicaState.RBW) {
            finalizeReplica(b.getBlockPoolId(), replicaInfo);
          }
          return replicaInfo;
        }
      } catch (MustStopExistingWriter e) {
        e.getReplicaInPipeline()
            .stopWriter(datanode.getDnConf().getXceiverStopTimeout());
      }
    }
  }

  @Override // FsDatasetSpi
  public ReplicaHandler createRbw(
      StorageType storageType, String storageId, ExtendedBlock b,
      boolean allowLazyPersist) throws IOException {
    return createRbw(storageType, storageId, b, allowLazyPersist, 0L);
  }

  @Override // FsDatasetSpi
  public ReplicaHandler createRbw(
      StorageType storageType, String storageId, ExtendedBlock b,
      boolean allowLazyPersist, long newGS) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy RBW create");
    long startTimeMs = Time.monotonicNow();
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
        b.getBlockPoolId())) {
      ReplicaInfo replicaInfo = volumeMap.get(b.getBlockPoolId(),
          b.getBlockId());
      if (replicaInfo != null) {
        // In case of retries with same blockPoolId + blockId as before
        // with updated GS, cleanup the old replica to avoid
        // any multiple copies with same blockPoolId + blockId
        if (newGS != 0L) {
          cleanupReplica(b.getBlockPoolId(), replicaInfo);
        } else {
          throw new ReplicaAlreadyExistsException("Block " + b +
              " already exists in state " + replicaInfo.getState() +
              " and thus cannot be created.");
        }
      }
      // create a new block
      FsVolumeReference ref = null;

      // Use ramdisk only if block size is a multiple of OS page size.
      // This simplifies reservation for partially used replicas
      // significantly.
      if (allowLazyPersist &&
          lazyWriter != null &&
          b.getNumBytes() % cacheManager.getOsPageSize() == 0 &&
          reserveLockedMemory(b.getNumBytes())) {
        try {
          // First try to place the block on a transient volume.
          ref = volumes.getNextTransientVolume(b.getNumBytes());
          datanode.getMetrics().incrRamDiskBlocksWrite();
        } catch (DiskOutOfSpaceException de) {
          // Ignore the exception since we just fall back to persistent storage.
          LOG.warn("Insufficient space for placing the block on a transient "
              + "volume, fall back to persistent storage: "
              + de.getMessage());
        } finally {
          if (ref == null) {
            cacheManager.release(b.getNumBytes());
          }
        }
      }

      if (ref == null) {
        ref = volumes.getNextVolume(storageType, storageId, b.getNumBytes());
      }
      LOG.debug("Creating Rbw, block: {} on volume: {}", b, ref.getVolume());

      FsVolumeImpl v = (FsVolumeImpl) ref.getVolume();
      // create an rbw file to hold block in the designated volume

      if (allowLazyPersist && !v.isTransientStorage()) {
        datanode.getMetrics().incrRamDiskBlocksWriteFallback();
      }

      ReplicaInPipeline newReplicaInfo;
      try (AutoCloseableLock l = lockManager.writeLock(LockLevel.DIR,
          b.getBlockPoolId(), v.getStorageID(),
          datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
        newReplicaInfo = v.createRbw(b);
        if (newReplicaInfo.getReplicaInfo().getState() != ReplicaState.RBW) {
          throw new IOException("CreateRBW returned a replica of state "
              + newReplicaInfo.getReplicaInfo().getState()
              + " for block " + b.getBlockId());
        }
        volumeMap.add(b.getBlockPoolId(), newReplicaInfo.getReplicaInfo());
        return new ReplicaHandler(newReplicaInfo, ref);
      } catch (IOException e) {
        IOUtils.cleanupWithLogger(null, ref);
        throw e;
      }
    } finally {
      if (dataNodeMetrics != null) {
        long createRbwMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addCreateRbwOp(createRbwMs);
      }
    }
  }

  @Override // FsDatasetSpi
  public ReplicaHandler recoverRbw(
      ExtendedBlock b, long newGS, long minBytesRcvd, long maxBytesRcvd)
      throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy RBW recovery");
    LOG.info("Recover RBW replica " + b);
    long startTimeMs = Time.monotonicNow();
    try {
      while (true) {
        try {
          try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
              b.getBlockPoolId(), getStorageUuidForLock(b),
              datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
            ReplicaInfo replicaInfo =
                getReplicaInfo(b.getBlockPoolId(), b.getBlockId());
            // check the replica's state
            if (replicaInfo.getState() != ReplicaState.RBW) {
              throw new ReplicaNotFoundException(
                  ReplicaNotFoundException.NON_RBW_REPLICA + replicaInfo);
            }
            ReplicaInPipeline rbw = (ReplicaInPipeline) replicaInfo;
            if (!rbw.attemptToSetWriter(null, Thread.currentThread())) {
              throw new MustStopExistingWriter(rbw);
            }
            LOG.info("At " + datanode.getDisplayName() + ", Recovering " + rbw);
            return recoverRbwImpl(rbw, b, newGS, minBytesRcvd, maxBytesRcvd);
          }
        } catch (MustStopExistingWriter e) {
          e.getReplicaInPipeline().stopWriter(
              datanode.getDnConf().getXceiverStopTimeout());
        }
      }
    } finally {
      if (dataNodeMetrics != null) {
        long recoverRbwMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addRecoverRbwOp(recoverRbwMs);
      }
    }
  }

  private ReplicaHandler recoverRbwImpl(ReplicaInPipeline rbw,
      ExtendedBlock b, long newGS, long minBytesRcvd, long maxBytesRcvd)
      throws IOException {
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      // check generation stamp
      long replicaGenerationStamp = rbw.getGenerationStamp();
      if (replicaGenerationStamp < b.getGenerationStamp() ||
          replicaGenerationStamp > newGS) {
        throw new ReplicaNotFoundException(
            ReplicaNotFoundException.UNEXPECTED_GS_REPLICA + b +
                ". Expected GS range is [" + b.getGenerationStamp() + ", " +
                newGS + "].");
      }

      // check replica length
      long bytesAcked = rbw.getBytesAcked();
      long numBytes = rbw.getNumBytes();
      if (bytesAcked < minBytesRcvd || numBytes > maxBytesRcvd) {
        throw new ReplicaNotFoundException("Unmatched length replica " +
            rbw + ": BytesAcked = " + bytesAcked +
            " BytesRcvd = " + numBytes + " are not in the range of [" +
            minBytesRcvd + ", " + maxBytesRcvd + "].");
      }

      long bytesOnDisk = rbw.getBytesOnDisk();
      long blockDataLength = rbw.getReplicaInfo().getBlockDataLength();
      if (bytesOnDisk != blockDataLength) {
        LOG.info("Resetting bytesOnDisk to match blockDataLength (={}) for " +
            "replica {}", blockDataLength, rbw);
        bytesOnDisk = blockDataLength;
        rbw.setLastChecksumAndDataLen(bytesOnDisk, null);
      }

      if (bytesOnDisk < bytesAcked) {
        throw new ReplicaNotFoundException("Found fewer bytesOnDisk than " +
            "bytesAcked for replica " + rbw);
      }

      FsVolumeReference ref = rbw.getReplicaInfo()
          .getVolume().obtainReference();
      try {
        // Truncate the potentially corrupt portion.
        // If the source was client and the last node in the pipeline was lost,
        // any corrupt data written after the acked length can go unnoticed.
        if (bytesOnDisk > bytesAcked) {
          rbw.getReplicaInfo().truncateBlock(bytesAcked);
          rbw.setNumBytes(bytesAcked);
          rbw.setLastChecksumAndDataLen(bytesAcked, null);
        }

        // bump the replica's generation stamp to newGS
        rbw.getReplicaInfo().bumpReplicaGS(newGS);
      } catch (IOException e) {
        IOUtils.cleanupWithLogger(null, ref);
        throw e;
      }
      return new ReplicaHandler(rbw, ref);
    }
  }
  
  @Override // FsDatasetSpi
  public ReplicaInPipeline convertTemporaryToRbw(
      final ExtendedBlock b) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy temporary conversion");
    long startTimeMs = Time.monotonicNow();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      final long blockId = b.getBlockId();
      final long expectedGs = b.getGenerationStamp();
      final long visible = b.getNumBytes();
      LOG.info("Convert " + b + " from Temporary to RBW, visible length="
          + visible);

      final ReplicaInfo temp;
      {
        // get replica
        final ReplicaInfo r = volumeMap.get(b.getBlockPoolId(), blockId);
        if (r == null) {
          throw new ReplicaNotFoundException(
              ReplicaNotFoundException.NON_EXISTENT_REPLICA + b);
        }
        // check the replica's state
        if (r.getState() != ReplicaState.TEMPORARY) {
          throw new ReplicaAlreadyExistsException(
              "r.getState() != ReplicaState.TEMPORARY, r=" + r);
        }
        temp = r;
      }
      // check generation stamp
      if (temp.getGenerationStamp() != expectedGs) {
        throw new ReplicaAlreadyExistsException(
            "temp.getGenerationStamp() != expectedGs = " + expectedGs
                + ", temp=" + temp);
      }

      // TODO: check writer?
      // set writer to the current thread
      // temp.setWriter(Thread.currentThread());

      // check length
      final long numBytes = temp.getNumBytes();
      if (numBytes < visible) {
        throw new IOException(numBytes + " = numBytes < visible = "
            + visible + ", temp=" + temp);
      }
      // check volume
      final FsVolumeImpl v = (FsVolumeImpl) temp.getVolume();
      if (v == null) {
        throw new IOException("r.getVolume() = null, temp=" + temp);
      }

      final ReplicaInPipeline rbw = v.convertTemporaryToRbw(b, temp);

      if(rbw.getState() != ReplicaState.RBW) {
        throw new IOException("Expected replica state: " + ReplicaState.RBW
            + " obtained " + rbw.getState() + " for converting block "
            + b);
      }
      // overwrite the RBW in the volume map
      volumeMap.add(b.getBlockPoolId(), rbw.getReplicaInfo());
      return rbw;
    } finally {
      if (dataNodeMetrics != null) {
        long convertTemporaryToRbwMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addConvertTemporaryToRbwOp(convertTemporaryToRbwMs);
      }
    }
  }

  private boolean isReplicaProvided(ReplicaInfo replicaInfo) {
    if (replicaInfo == null) {
      return false;
    }
    return replicaInfo.getVolume().getStorageType() == StorageType.PROVIDED;
  }

  @Override // FsDatasetSpi
  public ReplicaHandler createTemporary(StorageType storageType,
      String storageId, ExtendedBlock b, boolean isTransfer)
      throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy temporary create");
    long startTimeMs = Time.monotonicNow();
    long writerStopTimeoutMs = datanode.getDnConf().getXceiverStopTimeout();
    ReplicaInfo lastFoundReplicaInfo = null;
    boolean isInPipeline = false;
    do {
      try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
          b.getBlockPoolId())) {
        ReplicaInfo currentReplicaInfo =
            volumeMap.get(b.getBlockPoolId(), b.getBlockId());
        if (currentReplicaInfo == lastFoundReplicaInfo) {
          break;
        } else {
          isInPipeline = currentReplicaInfo.getState() == ReplicaState.TEMPORARY
              || currentReplicaInfo.getState() == ReplicaState.RBW;
          /*
           * If the current block is not PROVIDED and old, reject.
           * else If transfer request, then accept it.
           * else if state is not RBW/Temporary, then reject
           * If current block is PROVIDED, ignore the replica.
           */
          if (((currentReplicaInfo.getGenerationStamp() >= b
              .getGenerationStamp()) || (!isTransfer && !isInPipeline))
              && !isReplicaProvided(currentReplicaInfo)) {
            throw new ReplicaAlreadyExistsException("Block " + b
                + " already exists in state " + currentReplicaInfo.getState()
                + " and thus cannot be created.");
          }
          lastFoundReplicaInfo = currentReplicaInfo;
        }
      }
      if (!isInPipeline) {
        continue;
      }
      // Hang too long, just bail out. This is not supposed to happen.
      long writerStopMs = Time.monotonicNow() - startTimeMs;
      if (writerStopMs > writerStopTimeoutMs) {
        LOG.warn("Unable to stop existing writer for block " + b + " after " 
            + writerStopMs + " miniseconds.");
        throw new IOException("Unable to stop existing writer for block " + b
            + " after " + writerStopMs + " miniseconds.");
      }

      // if lastFoundReplicaInfo is PROVIDED and FINALIZED,
      // stopWriter isn't required.
      if (isReplicaProvided(lastFoundReplicaInfo) &&
          lastFoundReplicaInfo.getState() == ReplicaState.FINALIZED) {
        continue;
      }
      // Stop the previous writer
      ((ReplicaInPipeline)lastFoundReplicaInfo).stopWriter(writerStopTimeoutMs);
    } while (true);
    long holdLockTimeMs = Time.monotonicNow() - startTimeMs;
    if (lastFoundReplicaInfo != null
        && !isReplicaProvided(lastFoundReplicaInfo)) {
      // Old blockfile should be deleted synchronously as it might collide
      // with the new block if allocated in same volume.
      // Do the deletion outside of lock as its DISK IO.
      invalidate(b.getBlockPoolId(), new Block[] { lastFoundReplicaInfo },
          false);
    }
    long startHoldLockTimeMs = Time.monotonicNow();
    FsVolumeReference ref = volumes.getNextVolume(storageType, storageId, b
        .getNumBytes());
    FsVolumeImpl v = (FsVolumeImpl) ref.getVolume();
    ReplicaInPipeline newReplicaInfo;
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), v.getStorageID(),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      try {
        newReplicaInfo = v.createTemporary(b);
        LOG.debug("creating temporary for block: {} on volume: {}",
            b, ref.getVolume());
      } catch (IOException e) {
        IOUtils.cleanupWithLogger(null, ref);
        throw e;
      }

      volumeMap.add(b.getBlockPoolId(), newReplicaInfo.getReplicaInfo());
      return new ReplicaHandler(newReplicaInfo, ref);
    } finally {
      if (dataNodeMetrics != null) {
        // Create temporary operation hold write lock twice.
        long createTemporaryOpMs = Time.monotonicNow() - startHoldLockTimeMs
            + holdLockTimeMs;
        dataNodeMetrics.addCreateTemporaryOp(createTemporaryOpMs);
      }
    }
  }

  /**
   * Sets the offset in the meta file so that the
   * last checksum will be overwritten.
   */
  @Override // FsDatasetSpi
  public void adjustCrcChannelPosition(ExtendedBlock b, ReplicaOutputStreams streams, 
      int checksumSize) throws IOException {
    FileOutputStream file = (FileOutputStream)streams.getChecksumOut();
    FileChannel channel = file.getChannel();
    long oldPos = channel.position();
    long newPos = oldPos - checksumSize;
    if (LOG.isDebugEnabled()) {
      LOG.debug("Changing meta file offset of block " + b + " from " +
          oldPos + " to " + newPos);
    }
    channel.position(newPos);
  }

  //
  // REMIND - mjc - eventually we should have a timeout system
  // in place to clean up block files left by abandoned clients.
  // We should have some timer in place, so that if a blockfile
  // is created but non-valid, and has been idle for >48 hours,
  // we can GC it safely.
  //

  /**
   * Complete the block write!
   */
  @Override // FsDatasetSpi
  public void finalizeBlock(ExtendedBlock b, boolean fsyncDir)
      throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy finalize");
    ReplicaInfo replicaInfo = null;
    ReplicaInfo finalizedReplicaInfo = null;
    long startTimeMs = Time.monotonicNow();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      if (Thread.interrupted()) {
        // Don't allow data modifications from interrupted threads
        throw new IOException("Cannot finalize block: " + b + " from Interrupted Thread");
      }
      replicaInfo = getReplicaInfo(b);
      if (replicaInfo.getState() == ReplicaState.FINALIZED) {
        // this is legal, when recovery happens on a file that has
        // been opened for append but never modified
        return;
      }
      finalizedReplicaInfo = finalizeReplica(b.getBlockPoolId(), replicaInfo);
    } finally {
      if (dataNodeMetrics != null) {
        long finalizeBlockMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addFinalizeBlockOp(finalizeBlockMs);
      }
    }
    /*
     * Sync the directory after rename from tmp/rbw to Finalized if
     * configured. Though rename should be atomic operation, sync on both
     * dest and src directories are done because IOUtils.fsync() calls
     * directory's channel sync, not the journal itself.
     */
    if (fsyncDir && finalizedReplicaInfo instanceof FinalizedReplica
        && replicaInfo instanceof LocalReplica) {
      FinalizedReplica finalizedReplica =
          (FinalizedReplica) finalizedReplicaInfo;
      finalizedReplica.fsyncDirectory();
      LocalReplica localReplica = (LocalReplica) replicaInfo;
      localReplica.fsyncDirectory();
    }
  }

  private ReplicaInfo finalizeReplica(String bpid, ReplicaInfo replicaInfo)
      throws IOException {
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        bpid, replicaInfo.getStorageUuid(),
        datasetSubLockStrategy.blockIdToSubLock(replicaInfo.getBlockId()))) {
      // Compare generation stamp of old and new replica before finalizing
      if (volumeMap.get(bpid, replicaInfo.getBlockId()).getGenerationStamp()
          > replicaInfo.getGenerationStamp()) {
        throw new IOException("Generation Stamp should be monotonically "
            + "increased bpid: " + bpid + ", block: " + replicaInfo);
      }

      ReplicaInfo newReplicaInfo = null;
      if (replicaInfo.getState() == ReplicaState.RUR &&
          replicaInfo.getOriginalReplica().getState()
          == ReplicaState.FINALIZED) {
        newReplicaInfo = replicaInfo.getOriginalReplica();
        ((FinalizedReplica)newReplicaInfo).loadLastPartialChunkChecksum();
      } else {
        FsVolumeImpl v = (FsVolumeImpl)replicaInfo.getVolume();
        if (v == null) {
          throw new IOException("No volume for bpid: " + bpid + ", block: " + replicaInfo);
        }

        newReplicaInfo = v.addFinalizedBlock(
            bpid, replicaInfo, replicaInfo, replicaInfo.getBytesReserved());
        if (replicaInfo instanceof ReplicaInPipeline) {
          ((ReplicaInPipeline) replicaInfo).releaseReplicaInfoBytesReserved();
        }
        if (v.isTransientStorage()) {
          releaseLockedMemory(
              replicaInfo.getOriginalBytesReserved()
                  - replicaInfo.getNumBytes(),
              false);
          ramDiskReplicaTracker.addReplica(
              bpid, replicaInfo.getBlockId(), v, replicaInfo.getNumBytes());
          datanode.getMetrics().addRamDiskBytesWrite(replicaInfo.getNumBytes());
        }
      }
      assert newReplicaInfo.getState() == ReplicaState.FINALIZED
          : "Replica should be finalized";

      volumeMap.add(bpid, newReplicaInfo);
      return newReplicaInfo;
    }
  }

  /**
   * Remove the temporary block file (if any)
   */
  @Override // FsDatasetSpi
  public void unfinalizeBlock(ExtendedBlock b) throws IOException {
    checkLegacyReplicaMutationAllowed(b, "legacy unfinalize");
    long startTimeMs = Time.monotonicNow();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR,
        b.getBlockPoolId(), getStorageUuidForLock(b),
        datasetSubLockStrategy.blockIdToSubLock(b.getBlockId()))) {
      ReplicaInfo replicaInfo = volumeMap.get(b.getBlockPoolId(),
          b.getLocalBlock());
      if (replicaInfo != null &&
          replicaInfo.getState() == ReplicaState.TEMPORARY) {
        // remove from volumeMap
        volumeMap.remove(b.getBlockPoolId(), b.getLocalBlock());

        // delete the on-disk temp file
        if (delBlockFromDisk(replicaInfo, b.getBlockPoolId())) {
          LOG.warn("Block " + b + " unfinalized and removed. ");
        }
        if (replicaInfo.getVolume().isTransientStorage()) {
          ramDiskReplicaTracker.discardReplica(b.getBlockPoolId(),
              b.getBlockId(), true);
        }
      }
    } finally {
      if (dataNodeMetrics != null) {
        long unFinalizedBlockMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addUnfinalizeBlockOp(unFinalizedBlockMs);
      }
    }
  }

  /**
   * Remove a block from disk
   * @param info the replica that needs to be deleted
   * @return true if data for the replica are deleted; false otherwise
   */
  private boolean delBlockFromDisk(ReplicaInfo info, String bpid) {
    
    if (!info.deleteBlockData()) {
      LOG.warn("Not able to delete the block data for replica {}, bpid: {}", info, bpid);
      return false;
    } else { // remove the meta file
      if (!info.deleteMetadata()) {
        LOG.warn("Not able to delete the meta data for replica {}, bpid: {}", info, bpid);
        return false;
      }
    }
    return true;
  }

  @Override // FsDatasetSpi
  public List<Long> getCacheReport(String bpid) {
    return cacheManager.getCachedBlocks(bpid);
  }

  @Override
  public Map<DatanodeStorage, BlockListAsLongs> getBlockReports(String bpid) {
    Map<DatanodeStorage, BlockListAsLongs> blockReportsMap =
        new HashMap<DatanodeStorage, BlockListAsLongs>();

    Map<String, BlockListAsLongs.Builder> builders =
        new HashMap<String, BlockListAsLongs.Builder>();

    List<FsVolumeImpl> curVolumes = null;
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, bpid)) {
      curVolumes = volumes.getVolumes();
      for (FsVolumeSpi v : curVolumes) {
        builders.put(v.getStorageID(), BlockListAsLongs.builder(maxDataLength));
      }

      Set<String> missingVolumesReported = new HashSet<>();
      volumeMap.replicas(bpid, (iterator) -> {
        while (iterator.hasNext()) {
          ReplicaInfo b = iterator.next();
          // skip PROVIDED replicas.
          if (b.getVolume().getStorageType() == StorageType.PROVIDED) {
            continue;
          }
          var prepared = preparedAsyncWriter(bpid, b.getBlockId());
          if (prepared != null && b == prepared.replica()) {
            continue; // Keep the transition fenced until the packet writer owns the replica.
          }
          try {
            if (isImportedPrefix(bpid, b)) {
              continue; // Prefix is not a legacy finalized seal or remote-credit evidence.
            }
            if (b.getState() == ReplicaState.FINALIZED
                && datanode.isDatacenterAsyncStorageActivated(bpid)
                && DatacenterAsyncReplicaProtection.isProtected(bpid, b)
                && (!b.blockDataExists() || !b.metadataExists())) {
              continue; // Retain the protected label, but do not report a missing physical pair.
            }
          } catch (IOException unclassified) {
            LOG.warn("Omitting unclassified protected replica {} from block report", b,
                unclassified);
            continue;
          }
          String volStorageID = b.getVolume().getStorageID();
          switch(b.getState()) {
          case FINALIZED:
          case RBW:
          case RWR:
            break;
          case RUR:
            // use the original replica.
            b = b.getOriginalReplica();
            break;
          case TEMPORARY:
            continue;
          default:
            assert false : "Illegal ReplicaInfo state.";
            continue;
          }
          BlockListAsLongs.Builder storageBuilder = builders.get(volStorageID);
          // a storage in the process of failing will not be in the volumes list
          // but will be in the replica map.
          if (storageBuilder != null) {
            storageBuilder.add(b);
          } else {
            if (!missingVolumesReported.contains(volStorageID)) {
              LOG.warn("Storage volume: " + volStorageID + " missing for the"
                  + " replica block: " + b + ". Probably being removed!");
              missingVolumesReported.add(volStorageID);
            }
          }
        }
      });
    }

    for (FsVolumeImpl v : curVolumes) {
      blockReportsMap.put(v.toDatanodeStorage(),
                          builders.get(v.getStorageID()).build());
    }

    return blockReportsMap;
  }

  /**
   * Gets a list of references to the finalized blocks for the given block pool.
   * <p>
   * Callers of this function should call
   * {@link FsDatasetSpi#acquireDatasetLockManager()} ()} to avoid blocks' status being
   * changed during list iteration.
   * </p>
   * @return a list of references to the finalized blocks for the given block
   *         pool.
   */
  @Override
  public List<ReplicaInfo> getFinalizedBlocks(String bpid) {
    ArrayList<ReplicaInfo> finalized = new ArrayList<>();
    volumeMap.replicas(bpid, (iterator) -> {
      while (iterator.hasNext()) {
        ReplicaInfo b = iterator.next();
        if (b.getState() == ReplicaState.FINALIZED) {
          finalized.add(new FinalizedReplica((FinalizedReplica)b));
        }
      }
    });
    return finalized;
  }

  /**
   * Check if a block is valid.
   *
   * @param b           The block to check.
   * @param minLength   The minimum length that the block must have.  May be 0.
   * @param state       If this is null, it is ignored.  If it is non-null, we
   *                        will check that the replica has this state.
   *
   * @throws ReplicaNotFoundException          If the replica is not found 
   *
   * @throws UnexpectedReplicaStateException   If the replica is not in the 
   *                                             expected state.
   * @throws FileNotFoundException             If the block file is not found or there
   *                                              was an error locating it.
   * @throws EOFException                      If the replica length is too short.
   * 
   * @throws IOException                       May be thrown from the methods called. 
   */
  @Override // FsDatasetSpi
  public void checkBlock(ExtendedBlock b, long minLength, ReplicaState state)
      throws ReplicaNotFoundException, UnexpectedReplicaStateException,
      FileNotFoundException, EOFException, IOException {
    final ReplicaInfo replicaInfo = volumeMap.get(b.getBlockPoolId(), 
        b.getLocalBlock());
    if (replicaInfo == null) {
      throw new ReplicaNotFoundException(b);
    }
    if (replicaInfo.getState() != state) {
      throw new UnexpectedReplicaStateException(b,state);
    }
    if (!replicaInfo.blockDataExists()) {
      throw new FileNotFoundException(replicaInfo.getBlockURI().toString());
    }
    long onDiskLength = getLength(b);
    if (onDiskLength < minLength) {
      throw new EOFException(b + "'s on-disk length " + onDiskLength
          + " is shorter than minLength " + minLength);
    }
  }

  /**
   * Check whether the given block is a valid one.
   * valid means finalized
   */
  @Override // FsDatasetSpi
  public boolean isValidBlock(ExtendedBlock b) {
    // If block passed is null, we should return false.
    if (b == null) {
      return false;
    }
    return isValid(b, ReplicaState.FINALIZED);
  }
  
  /**
   * Check whether the given block is a valid RBW.
   */
  @Override // {@link FsDatasetSpi}
  public boolean isValidRbw(final ExtendedBlock b) {
    // If block passed is null, we should return false.
    if (b == null) {
      return false;
    }
    return isValid(b, ReplicaState.RBW);
  }

  /** Does the block exist and have the given state? */
  private boolean isValid(final ExtendedBlock b, final ReplicaState state) {
    try {
      checkBlock(b, 0, state);
    } catch (IOException e) {
      return false;
    }
    return true;
  }

  /**
   * Find the file corresponding to the block and return it if it exists.
   */
  ReplicaInfo validateBlockFile(String bpid, long blockId) {
    //Should we check for metadata file too?
    final ReplicaInfo r;
    r = volumeMap.get(bpid, blockId);
    if (r != null) {
      if (r.blockDataExists()) {
        return r;
      }
      // if file is not null, but doesn't exist - possibly disk failed
      datanode.checkDiskErrorAsync(r.getVolume());
    }

    LOG.debug("blockId={}, replica={}", blockId, r);
    return null;
  }

  /** Check the files of a replica. */
  static void checkReplicaFiles(final ReplicaInfo r) throws IOException {
    //check replica's data exists
    if (!r.blockDataExists()) {
      throw new FileNotFoundException("Block data not found, r=" + r);
    }
    if (r.getBytesOnDisk() != r.getBlockDataLength()) {
      throw new IOException("Block length mismatch, len="
          + r.getBlockDataLength() + " but r=" + r);
    }

    //check replica's meta file
    if (!r.metadataExists()) {
      throw new IOException(r.getMetadataURI() + " does not exist, r=" + r);
    }
    if (r.getMetadataLength() == 0) {
      throw new IOException("Metafile is empty, r=" + r);
    }
  }

  /**
   * We're informed that a block is no longer valid. Delete it.
   */
  @Override // FsDatasetSpi
  public void invalidate(String bpid, Block invalidBlks[]) throws IOException {
    invalidate(bpid, invalidBlks, true);
  }

  private void invalidate(String bpid, Block[] invalidBlks, boolean async)
      throws IOException {
    final List<String> errors = new ArrayList<String>();
    for (int i = 0; i < invalidBlks.length; i++) {
      try {
        checkLegacyReplicaMutationAllowed(new ExtendedBlock(bpid, invalidBlks[i]),
            "legacy invalidation");
      } catch (IOException protectedReplica) {
        errors.add(protectedReplica.getMessage());
        continue; // Unrelated ordinary blocks still make progress.
      }
      final ReplicaInfo info;
      final FsVolumeImpl v;
      try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, bpid)) {
        info = volumeMap.get(bpid, invalidBlks[i]);
        if (info == null) {
          ReplicaInfo infoByBlockId =
              volumeMap.get(bpid, invalidBlks[i].getBlockId());
          if (infoByBlockId == null) {
            // It is okay if the block is not found -- it
            // may be deleted earlier.
            LOG.info("Failed to delete replica " + invalidBlks[i]
                + ": ReplicaInfo not found.");
          } else {
            errors.add("Failed to delete replica " + invalidBlks[i]
                + ": GenerationStamp not matched, existing replica is "
                + Block.toString(infoByBlockId));
          }
          continue;
        }

        v = (FsVolumeImpl)info.getVolume();
        if (v == null) {
          errors.add("Failed to delete replica " + invalidBlks[i]
              +  ". No volume for replica " + info);
          continue;
        }
        try {
          File blockFile = new File(info.getBlockURI());
          if (blockFile != null && blockFile.getParentFile() == null) {
            errors.add("Failed to delete replica " + invalidBlks[i]
                +  ". Parent not found for block file: " + blockFile);
            continue;
          }
        } catch(IllegalArgumentException e) {
          LOG.warn("Parent directory check failed; replica {} is " +
              "not backed by a local file", info);
        }
      }

      try {
        if (async) {
          // Delete the block asynchronously to make sure we can do it fast
          // enough.
          // It's ok to unlink the block file before the uncache operation
          // finishes.
          asyncDiskService.deleteAsync(v.obtainReference(), info,
              new ExtendedBlock(bpid, invalidBlks[i]),
              dataStorage.getTrashDirectoryForReplica(bpid, info));
        } else {
          asyncDiskService.deleteSync(v.obtainReference(), info,
              new ExtendedBlock(bpid, invalidBlks[i]),
              dataStorage.getTrashDirectoryForReplica(bpid, info));
        }
      } catch (ClosedChannelException e) {
        LOG.warn("Volume {} is closed, ignore the deletion task for " +
            "block: {}", v, invalidBlks[i]);
      }
    }
    if (!errors.isEmpty()) {
      StringBuilder b = new StringBuilder("Failed to delete ")
        .append(errors.size()).append(" (out of ").append(invalidBlks.length)
        .append(") replica(s):");
      for(int i = 0; i < errors.size(); i++) {
        b.append("\n").append(i).append(") ").append(errors.get(i));
      }
      throw new IOException(b.toString());
    }
  }

  /**
   * Invalidate a block but does not delete the actual on-disk block file.
   *
   * It should only be used when deactivating disks.
   *
   * @param bpid the block pool ID.
   * @param block The block to be invalidated.
   */
  public void invalidate(String bpid, ReplicaInfo block) {
    // If a DFSClient has the replica in its cache of short-circuit file
    // descriptors (and the client is using ShortCircuitShm), invalidate it.
    datanode.getShortCircuitRegistry().processBlockInvalidation(
        new ExtendedBlockId(block.getBlockId(), bpid));

    // If the block is cached, start uncaching it.
    cacheManager.uncacheBlock(bpid, block.getBlockId());

    datanode.notifyNamenodeDeletedBlock(new ExtendedBlock(bpid, block),
        block.getStorageUuid());
  }
  /**
   * Invalidate a block which is not found on disk. We should remove it from
   * memory and notify namenode, but unnecessary  to delete the actual on-disk
   * block file again.
   *
   * @param bpid the block pool ID.
   * @param block The block to be invalidated.
   * @param checkFiles Whether to check data and meta files.
   */
  public void invalidateMissingBlock(String bpid, Block block, boolean checkFiles) {

    // The replica seems is on its volume map but not on disk.
    // We can't confirm here is block file lost or disk failed.
    // If block lost:
    //    deleted local block file is completely unnecessary
    // If disk failed:
    //    deleted local block file here may lead to missing-block
    //    when it with only 1 replication left now.
    // So remove if from volume map notify namenode is ok.
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
        bpid)) {
      // Check if this block is on the volume map.
      ReplicaInfo replica = volumeMap.get(bpid, block);
      // Double-check block or meta file existence when checkFiles as true.
      if (replica != null && (!checkFiles ||
          (!replica.blockDataExists() || !replica.metadataExists()))) {
        volumeMap.remove(bpid, block);
        invalidate(bpid, replica);
      }
    }
  }

  public void invalidateMissingBlock(String bpid, Block block) {
    invalidateMissingBlock(bpid, block, true);
  }

  /**
   * Remove Replica from ReplicaMap.
   *
   * @param block
   * @param volume
   * @return
   */
  boolean removeReplicaFromMem(final ExtendedBlock block, final FsVolumeImpl volume) {
    final String bpid = block.getBlockPoolId();
    final Block localBlock = block.getLocalBlock();
    final long blockId = localBlock.getBlockId();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR, bpid, volume.getStorageID(),
        datasetSubLockStrategy.blockIdToSubLock(blockId))) {
      final ReplicaInfo info = volumeMap.get(bpid, localBlock);
      if (info == null) {
        ReplicaInfo infoByBlockId = volumeMap.get(bpid, blockId);
        if (infoByBlockId == null) {
          // It is okay if the block is not found -- it
          // may be deleted earlier.
          LOG.info("Failed to delete replica {}: ReplicaInfo not found " +
              "in removeReplicaFromMem.", localBlock);
        } else {
          LOG.error("Failed to delete replica {}: GenerationStamp not matched, " +
              "existing replica is {} in removeReplicaFromMem.",
              localBlock, Block.toString(infoByBlockId));
        }
        return false;
      }

      FsVolumeImpl v = (FsVolumeImpl) info.getVolume();
      if (v == null) {
        LOG.error("Failed to delete replica {}. No volume for this replica {} " +
            "in removeReplicaFromMem.", localBlock, info);
        return false;
      }

      try {
        File blockFile = new File(info.getBlockURI());
        if (blockFile.getParentFile() == null) {
          LOG.error("Failed to delete replica {}. Parent not found for block file: {} " +
              "in removeReplicaFromMem.", localBlock, blockFile);
          return false;
        }
      } catch(IllegalArgumentException e) {
        LOG.warn("Parent directory check failed; replica {} is " +
            "not backed by a local file in removeReplicaFromMem.", info);
      }

      if (!volume.getStorageID().equals(v.getStorageID())) {
        LOG.error("Failed to delete replica {}. Appear different volumes, oldVolume: {} " +
            "and newVolume: {} for this replica in removeReplicaFromMem.",
            localBlock, volume, v);
        return false;
      }

      ReplicaInfo removing = volumeMap.remove(bpid, localBlock);
      addDeletingBlock(bpid, removing.getBlockId());
      if (LOG.isDebugEnabled()) {
        LOG.debug("Block file {} is to be deleted", removing.getBlockURI());
      }
      datanode.getMetrics().incrBlocksRemoved(1);
      if (removing instanceof ReplicaInPipeline) {
        ((ReplicaInPipeline) removing).releaseAllBytesReserved();
      }
    }

    if (volume.isTransientStorage()) {
      RamDiskReplicaTracker.RamDiskReplica replicaInfo = ramDiskReplicaTracker.
          getReplica(bpid, blockId);
      if (replicaInfo != null) {
        if (!replicaInfo.getIsPersisted()) {
          datanode.getMetrics().incrRamDiskBlocksDeletedBeforeLazyPersisted();
        }
        ramDiskReplicaTracker.discardReplica(replicaInfo.getBlockPoolId(),
            replicaInfo.getBlockId(), true);
      }
    }

    // If a DFSClient has the replica in its cache of short-circuit file
    // descriptors (and the client is using ShortCircuitShm), invalidate it.
    datanode.getShortCircuitRegistry().processBlockInvalidation(
        ExtendedBlockId.fromExtendedBlock(block));

    // If the block is cached, start uncaching it.
    cacheManager.uncacheBlock(bpid, blockId);
    return true;
  }

  /**
   * Asynchronously attempts to cache a single block via {@link FsDatasetCache}.
   */
  private void cacheBlock(String bpid, long blockId) {
    FsVolumeImpl volume;
    String blockFileName;
    long length, genstamp;
    Executor volumeExecutor;

    ReplicaInfo info = volumeMap.get(bpid, blockId);
    if (info == null) {
      LOG.warn("Failed to cache block with id " + blockId + ", pool " +
          bpid + ": ReplicaInfo not found.");
      return;
    }
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR, bpid,
        info.getStorageUuid(), datasetSubLockStrategy.blockIdToSubLock(blockId))) {
      boolean success = false;
      try {
        info = volumeMap.get(bpid, blockId);
        if (info == null) {
          LOG.warn("Failed to cache block with id " + blockId + ", pool " +
              bpid + ": ReplicaInfo not found.");
          return;
        }
        if (info.getState() != ReplicaState.FINALIZED) {
          LOG.warn("Failed to cache block with id " + blockId + ", pool " +
              bpid + ": replica is not finalized; it is in state " +
              info.getState());
          return;
        }
        try {
          volume = (FsVolumeImpl)info.getVolume();
          if (volume == null) {
            LOG.warn("Failed to cache block with id " + blockId + ", pool " +
                bpid + ": volume not found.");
            return;
          }
        } catch (ClassCastException e) {
          LOG.warn("Failed to cache block with id " + blockId +
              ": volume was not an instance of FsVolumeImpl.");
          return;
        }
        if (volume.isRAMStorage()) {
          LOG.warn("Caching not supported on block with id {} since the " +
              "volume is backed by {} which is RAM.", blockId, volume);
          return;
        }
        success = true;
      } finally {
        if (!success) {
          cacheManager.numBlocksFailedToCache.increment();
        }
      }
      blockFileName = info.getBlockURI().toString();
      length = info.getVisibleLength();
      genstamp = info.getGenerationStamp();
      volumeExecutor = volume.getCacheExecutor();
    }
    cacheManager.cacheBlock(blockId, bpid, 
        blockFileName, length, genstamp, volumeExecutor);
  }

  @Override // FsDatasetSpi
  public void cache(String bpid, long[] blockIds) {
    for (int i=0; i < blockIds.length; i++) {
      cacheBlock(bpid, blockIds[i]);
    }
  }

  @Override // FsDatasetSpi
  public void uncache(String bpid, long[] blockIds) {
    for (int i=0; i < blockIds.length; i++) {
      cacheManager.uncacheBlock(bpid, blockIds[i]);
    }
  }

  @Override
  public boolean isCached(String bpid, long blockId) {
    return cacheManager.isCached(bpid, blockId);
  }

  @Override // FsDatasetSpi
  public boolean contains(final ExtendedBlock block) {
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl,
        block.getBlockPoolId())) {
      final long blockId = block.getLocalBlock().getBlockId();
      final String bpid = block.getBlockPoolId();
      final ReplicaInfo r = volumeMap.get(bpid, blockId);
      return (r != null && r.blockDataExists());
    }
  }

  /**
   * check if a data directory is healthy
   *
   * if some volumes failed - the caller must emove all the blocks that belong
   * to these failed volumes.
   * @return the failed volumes. Returns null if no volume failed.
   * @param failedVolumes
   */
  @Override // FsDatasetSpi
  public void handleVolumeFailures(Set<FsVolumeSpi> failedVolumes) {
    volumes.handleVolumeFailures(failedVolumes);
  }
    

  @Override // FsDatasetSpi
  public String toString() {
    return "FSDataset{dirpath='"+volumes+"'}";
  }

  private ObjectName mbeanName;
  
  /**
   * Register the FSDataset MBean using the name
   *        "hadoop:service=DataNode,name=FSDatasetState-<datanodeUuid>"
   */
  void registerMBean(final String datanodeUuid) {
    // We wrap to bypass standard mbean naming convetion.
    // This wraping can be removed in java 6 as it is more flexible in 
    // package naming for mbeans and their impl.
    try {
      StandardMBean bean = new StandardMBean(this,FSDatasetMBean.class);
      mbeanName = MBeans.register("DataNode", "FSDatasetState-" + datanodeUuid, bean);
    } catch (NotCompliantMBeanException e) {
      LOG.warn("Error registering FSDatasetState MBean", e);
    }
    LOG.info("Registered FSDatasetState MBean");
  }

  @Override // FsDatasetSpi
  public void shutdown() {
    fsRunning = false;
    preparedAsyncWriters.clear();

    if (lazyWriter != null) {
      ((LazyWriter) lazyWriter.getRunnable()).stop();
      lazyWriter.interrupt();
    }

    if (mbeanName != null) {
      MBeans.unregister(mbeanName);
      mbeanName = null;
    }
    
    if (asyncDiskService != null) {
      asyncDiskService.shutdown();
    }

    if (asyncLazyPersistService != null) {
      asyncLazyPersistService.shutdown();
    }
    
    if(volumes != null) {
      volumes.shutdown();
    }

    if (lazyWriter != null) {
      try {
        lazyWriter.join();
      } catch (InterruptedException ie) {
        LOG.warn("FsDatasetImpl.shutdown ignoring InterruptedException " +
                     "from LazyWriter.join");
      }
    }

    cacheManager.shutdown();
  }

  @Override // FSDatasetMBean
  public String getStorageInfo() {
    return toString();
  }

  /**
   * Reconcile the difference between blocks on the disk and blocks in
   * volumeMap
   *
   * Check the given block for inconsistencies. Look at the
   * current state of the block and reconcile the differences as follows:
   * <ul>
   * <li>If the block file is missing, delete the block from volumeMap</li>
   * <li>If the block file exists and the block is missing in volumeMap,
   * add the block to volumeMap <li>
   * <li>If generation stamp does not match, then update the block with right
   * generation stamp</li>
   * <li>If the block length in memory does not match the actual block file length
   * then mark the block as corrupt and update the block length in memory</li>
   * <li>If the file in {@link ReplicaInfo} does not match the file on
   * the disk, update {@link ReplicaInfo} with the correct file</li>
   * </ul>
   *
   * @param bpid block pool ID
   * @param scanInfo {@link ScanInfo} for a given block
   */
  // Keep the existing ordered transaction and cleanup steps in one scope.
  @SuppressWarnings("checkstyle:MethodLength")
  @Override
  public void checkAndUpdate(String bpid, ScanInfo scanInfo)
      throws IOException {

    long blockId = scanInfo.getBlockId();
    checkLegacyReplicaMutationAllowed(new ExtendedBlock(bpid, blockId), "legacy directory scan");
    if (DatacenterAsyncReplicaProtection.metadataIsProtected(scanInfo.getMetaFile())) {
      throw new IOException("Protected disk replica requires aware reconciliation");
    }
    File diskFile = scanInfo.getBlockFile();
    File diskMetaFile = scanInfo.getMetaFile();
    FsVolumeSpi vol = scanInfo.getVolume();

    Block corruptBlock = null;
    ReplicaInfo memBlockInfo;
    long startTimeMs = Time.monotonicNow();
    if (startTimeMs - lastDirScannerNotifyTime >
        datanode.getDnConf().getBlockReportInterval()) {
      curDirScannerNotifyCount = 0;
      lastDirScannerNotifyTime = startTimeMs;
    }
    String storageUuid = vol.getStorageID();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.DIR, bpid,
        vol.getStorageID(), datasetSubLockStrategy.blockIdToSubLock(blockId))) {
      if (!storageMap.containsKey(storageUuid)) {
        // Storage was already removed
        return;
      }
      memBlockInfo = volumeMap.get(bpid, blockId);
      if (memBlockInfo != null &&
          memBlockInfo.getState() != ReplicaState.FINALIZED) {
        // Block is not finalized - ignore the difference
        return;
      }

      final FileIoProvider fileIoProvider = datanode.getFileIoProvider();
      final boolean diskMetaFileExists = diskMetaFile != null &&
          fileIoProvider.exists(vol, diskMetaFile);
      final boolean diskFileExists = diskFile != null &&
          fileIoProvider.exists(vol, diskFile);

      final long diskGS = diskMetaFileExists ?
          Block.getGenerationStamp(diskMetaFile.getName()) :
          HdfsConstants.GRANDFATHER_GENERATION_STAMP;

      if (vol.getStorageType() == StorageType.PROVIDED) {
        if (memBlockInfo == null) {
          // replica exists on provided store but not in memory
          ReplicaInfo diskBlockInfo =
              new ReplicaBuilder(ReplicaState.FINALIZED)
              .setFileRegion(scanInfo.getFileRegion())
              .setFsVolume(vol)
              .setConf(conf)
              .build();

          volumeMap.add(bpid, diskBlockInfo);
          LOG.warn("Added missing block to memory " + diskBlockInfo);
        } else {
          // replica exists in memory but not in the provided store
          volumeMap.remove(bpid, blockId);
          LOG.warn("Deleting missing provided block " + memBlockInfo);
        }
        return;
      }

      if (!diskFileExists) {
        if (memBlockInfo == null) {
          // Block file does not exist and block does not exist in memory
          // If metadata file exists then delete it
          if (diskMetaFileExists && fileIoProvider.delete(vol, diskMetaFile)) {
            LOG.warn("Deleted a metadata file without a block "
                + diskMetaFile.getAbsolutePath());
          }
          return;
        }
        if (!memBlockInfo.blockDataExists()) {
          // Block is in memory and not on the disk
          // Remove the block from volumeMap
          volumeMap.remove(bpid, blockId);
          if (curDirScannerNotifyCount < maxDirScannerNotifyCount) {
            curDirScannerNotifyCount++;
            datanode.notifyNamenodeDeletedBlock(new ExtendedBlock(bpid,
                memBlockInfo), memBlockInfo.getStorageUuid());
          }
          if (vol.isTransientStorage()) {
            ramDiskReplicaTracker.discardReplica(bpid, blockId, true);
          }
          LOG.warn("Removed block " + blockId
              + " from memory with missing block file on the disk");
          // Finally remove the metadata file
          if (diskMetaFileExists && fileIoProvider.delete(vol, diskMetaFile)) {
            LOG.warn("Deleted a metadata file for the deleted block "
                + diskMetaFile.getAbsolutePath());
          }
        }
        return;
      }
      /*
       * Block file exists on the disk
       */
      if (memBlockInfo == null) {
        // Block is missing in memory - add the block to volumeMap
        ReplicaInfo diskBlockInfo = new ReplicaBuilder(ReplicaState.FINALIZED)
            .setBlockId(blockId)
            .setLength(diskFile.length())
            .setGenerationStamp(diskGS)
            .setFsVolume(vol)
            .setDirectoryToUse(diskFile.getParentFile())
            .build();
        volumeMap.add(bpid, diskBlockInfo);
        if (curDirScannerNotifyCount < maxDirScannerNotifyCount) {
          curDirScannerNotifyCount++;
          datanode.notifyNamenodeReceivedBlock(
              new ExtendedBlock(bpid, diskBlockInfo), null,
              storageUuid, vol.isTransientStorage());
        }
        if (vol.isTransientStorage()) {
          long lockedBytesReserved =
              cacheManager.reserve(diskBlockInfo.getNumBytes()) > 0 ?
                  diskBlockInfo.getNumBytes() : 0;
          ramDiskReplicaTracker.addReplica(
              bpid, blockId, (FsVolumeImpl) vol, lockedBytesReserved);
        }
        LOG.warn("Added missing block to memory " + diskBlockInfo);
        return;
      }
      /*
       * Block exists in volumeMap and the block file exists on the disk
       */
      // Compare block files
      if (memBlockInfo.blockDataExists()) {
        if (memBlockInfo.getBlockURI().compareTo(
            DatanodeUtil.fileToURI(diskFile)) != 0) {
          if (diskMetaFileExists) {
            if (memBlockInfo.metadataExists()) {
              // We have two sets of block+meta files. Decide which one to
              // keep.
              ReplicaInfo diskBlockInfo =
                  new ReplicaBuilder(ReplicaState.FINALIZED)
                    .setBlockId(blockId)
                    .setLength(diskFile.length())
                    .setGenerationStamp(diskGS)
                    .setFsVolume(vol)
                    .setDirectoryToUse(diskFile.getParentFile())
                    .build();
              ((FsVolumeImpl) vol).resolveDuplicateReplicas(bpid,
                  memBlockInfo, diskBlockInfo, volumeMap);
            }
          } else {
            if (!fileIoProvider.delete(vol, diskFile)) {
              LOG.warn("Failed to delete " + diskFile);
            }
          }
        }
      } else {
        // Block refers to a block file that does not exist.
        // Update the block with the file found on the disk. Since the block
        // file and metadata file are found as a pair on the disk, update
        // the block based on the metadata file found on the disk
        LOG.warn("Block file in replica "
            + memBlockInfo.getBlockURI()
            + " does not exist. Updating it to the file found during scan "
            + diskFile.getAbsolutePath());
        memBlockInfo.updateWithReplica(
            StorageLocation.parse(diskFile.toString()));

        LOG.warn("Updating generation stamp for block " + blockId
            + " from " + memBlockInfo.getGenerationStamp() + " to " + diskGS);
        memBlockInfo.setGenerationStamp(diskGS);
      }

      // Compare generation stamp
      if (memBlockInfo.getGenerationStamp() != diskGS) {
        File memMetaFile = FsDatasetUtil.getMetaFile(diskFile, 
            memBlockInfo.getGenerationStamp());
        if (fileIoProvider.exists(vol, memMetaFile)) {
          String warningPrefix = "Metadata file in memory "
              + memMetaFile.getAbsolutePath()
              + " does not match file found by scan ";
          if (!diskMetaFileExists) {
            LOG.warn(warningPrefix + "null");
          } else if (memMetaFile.compareTo(diskMetaFile) != 0) {
            LOG.warn(warningPrefix + diskMetaFile.getAbsolutePath());
          }
        } else {
          // Metadata file corresponding to block in memory is missing
          // If metadata file found during the scan is on the same directory
          // as the block file, then use the generation stamp from it
          try {
            File memFile = new File(memBlockInfo.getBlockURI());
            long gs = diskMetaFileExists &&
                diskMetaFile.getParent().equals(memFile.getParent()) ? diskGS
                : HdfsConstants.GRANDFATHER_GENERATION_STAMP;

            LOG.warn("Updating generation stamp for block " + blockId
                + " from " + memBlockInfo.getGenerationStamp() + " to " + gs);

            memBlockInfo.setGenerationStamp(gs);
          } catch (IllegalArgumentException e) {
            //exception arises because the URI cannot be converted to a file
            LOG.warn("Block URI could not be resolved to a file", e);
          }
        }
      }

      // Compare block size
      if (memBlockInfo.getNumBytes() != memBlockInfo.getBlockDataLength()) {
        // Update the length based on the block file
        corruptBlock = new Block(memBlockInfo);
        LOG.warn("Updating size of block " + blockId + " from "
            + memBlockInfo.getNumBytes() + " to "
            + memBlockInfo.getBlockDataLength());
        memBlockInfo.setNumBytes(memBlockInfo.getBlockDataLength());
      } else {
        // Check whether the memory block file and meta file are both regular files.
        File memBlockFile = new File(memBlockInfo.getBlockURI());
        File memMetaFile = new File(memBlockInfo.getMetadataURI());
        boolean isRegular = FileUtil.isRegularFile(memMetaFile, false) &&
            FileUtil.isRegularFile(memBlockFile, false);
        if (!isRegular) {
          corruptBlock = new Block(memBlockInfo);
          LOG.warn("Block:{} has some regular files, block file is {} and meta file is {}.",
              corruptBlock.getBlockId(), memBlockFile, memMetaFile);
        }
      }
    } finally {
      if (dataNodeMetrics != null) {
        long checkAndUpdateTimeMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addCheckAndUpdateOp(checkAndUpdateTimeMs);
      }
    }

    // Send corrupt block report outside the lock
    if (corruptBlock != null) {
      LOG.warn("Reporting the block " + corruptBlock
          + " as corrupt due to length mismatch");
      try {
        datanode.reportBadBlocks(new ExtendedBlock(bpid, corruptBlock),
            memBlockInfo.getVolume());
      } catch (IOException e) {
        LOG.warn("Failed to report bad block " + corruptBlock, e);
      }
    }
  }

  /**
   * @deprecated use {@link #fetchReplicaInfo(String, long)} instead.
   */
  @Override // FsDatasetSpi
  @Deprecated
  public ReplicaInfo getReplica(String bpid, long blockId) {
    return volumeMap.get(bpid, blockId);
  }

  @Override 
  public String getReplicaString(String bpid, long blockId) {
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, bpid)) {
      final Replica r = volumeMap.get(bpid, blockId);
      return r == null ? "null" : r.toString();
    }
  }

  @Override // FsDatasetSpi
  public ReplicaRecoveryInfo initReplicaRecovery(RecoveringBlock rBlock)
      throws IOException {
    checkLegacyReplicaMutationAllowed(rBlock.getBlock(), "legacy recovery init");
    return initReplicaRecovery(rBlock.getBlock().getBlockPoolId(), volumeMap,
        rBlock.getBlock().getLocalBlock(), rBlock.getNewGenerationStamp(),
        datanode.getDnConf().getXceiverStopTimeout());
  }

  ReplicaRecoveryInfo initReplicaRecovery(String bpid, ReplicaMap map,
      Block block, long recoveryId, long xceiverStopTimeout) throws IOException {
    while (true) {
      try {
        ReplicaInfo replica = map.get(bpid, block.getBlockId());
        if (replica == null) {
          return null;
        }
        LOG.info("initReplicaRecovery: " + block + ", recoveryId=" + recoveryId
            + ", replica=" + replica);
        try (AutoCloseDataSetLock l = lockManager.writeLock(LockLevel.VOLUME, bpid,
            replica.getStorageUuid())) {
          return initReplicaRecoveryImpl(bpid, map, block, recoveryId);
        }
      } catch (MustStopExistingWriter e) {
        e.getReplicaInPipeline().stopWriter(xceiverStopTimeout);
      }
    }
  }

  /** static version of {@link #initReplicaRecovery(RecoveringBlock)}. */
  static ReplicaRecoveryInfo initReplicaRecovery(String bpid, ReplicaMap map,
       Block block, long recoveryId, long xceiverStopTimeout, DataSetLockManager
       lockManager) throws IOException {
    while (true) {
      try {
        ReplicaInfo replica = map.get(bpid, block.getBlockId());
        if (replica == null) {
          return null;
        }
        LOG.info("initReplicaRecovery: " + block + ", recoveryId=" + recoveryId
            + ", replica=" + replica);
        try (AutoCloseDataSetLock l = lockManager.writeLock(LockLevel.VOLUME, bpid,
            replica.getStorageUuid())) {
          return initReplicaRecoveryImpl(bpid, map, block, recoveryId);
        }
      } catch (MustStopExistingWriter e) {
        e.getReplicaInPipeline().stopWriter(xceiverStopTimeout);
      }
    }
  }

  static ReplicaRecoveryInfo initReplicaRecoveryImpl(String bpid, ReplicaMap map,
      Block block, long recoveryId)
          throws IOException, MustStopExistingWriter {
    final ReplicaInfo replica = map.get(bpid, block.getBlockId());
    //check replica
    if (replica == null) {
      return null;
    }

    DatacenterAsyncReplicaProtection.requireLegacyMutable(bpid, replica, "legacy recovery init");
    //stop writer if there is any
    if (replica.getState() == ReplicaState.TEMPORARY ||
        replica.getState() == ReplicaState.RBW) {
      final ReplicaInPipeline rip = (ReplicaInPipeline)replica;
      if (!rip.attemptToSetWriter(null, Thread.currentThread())) {
        throw new MustStopExistingWriter(rip);
      }

      //check replica bytes on disk.
      if (replica.getBytesOnDisk() < replica.getVisibleLength()) {
        throw new IOException("getBytesOnDisk() < getVisibleLength(), rip="
            + replica);
      }

      //check the replica's files
      checkReplicaFiles(replica);
    }

    //check generation stamp
    if (replica.getGenerationStamp() < block.getGenerationStamp()) {
      throw new IOException(
          "replica.getGenerationStamp() < block.getGenerationStamp(), block="
          + block + ", replica=" + replica);
    }

    //check recovery id
    if (replica.getGenerationStamp() >= recoveryId) {
      throw new IOException("THIS IS NOT SUPPOSED TO HAPPEN:"
          + " replica.getGenerationStamp() >= recoveryId = " + recoveryId
          + ", block=" + block + ", replica=" + replica);
    }

    //check RUR
    final ReplicaInfo rur;
    if (replica.getState() == ReplicaState.RUR) {
      rur = replica;
      if (rur.getRecoveryID() >= recoveryId) {
        throw new RecoveryInProgressException(
            "rur.getRecoveryID() >= recoveryId = " + recoveryId
            + ", block=" + block + ", rur=" + rur);
      }
      final long oldRecoveryID = rur.getRecoveryID();
      rur.setRecoveryID(recoveryId);
      LOG.info("initReplicaRecovery: update recovery id for " + block
          + " from " + oldRecoveryID + " to " + recoveryId);
    }
    else {
      rur = new ReplicaBuilder(ReplicaState.RUR)
          .from(replica).setRecoveryId(recoveryId).build();
      map.add(bpid, rur);
      LOG.info("initReplicaRecovery: changing replica state for "
          + block + " from " + replica.getState()
          + " to " + rur.getState());
      if (replica.getState() == ReplicaState.TEMPORARY || replica
          .getState() == ReplicaState.RBW) {
        ((ReplicaInPipeline) replica).releaseAllBytesReserved();
      }
    }
    return rur.createInfo();
  }

  @Override // FsDatasetSpi
  public Replica updateReplicaUnderRecovery(
                                    final ExtendedBlock oldBlock,
                                    final long recoveryId,
                                    final long newBlockId,
                                    final long newlength) throws IOException {
    checkLegacyReplicaMutationAllowed(oldBlock, "legacy replica update recovery");
    long startTimeMs = Time.monotonicNow();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.VOLUME,
        oldBlock.getBlockPoolId(), getStorageUuidForLock(oldBlock))) {
      //get replica
      final String bpid = oldBlock.getBlockPoolId();
      final ReplicaInfo replica = volumeMap.get(bpid, oldBlock.getBlockId());
      LOG.info("updateReplica: " + oldBlock
          + ", recoveryId=" + recoveryId
          + ", length=" + newlength
          + ", replica=" + replica);

      //check replica
      if (replica == null) {
        throw new ReplicaNotFoundException(oldBlock);
      }

      //check replica state
      if (replica.getState() != ReplicaState.RUR) {
        throw new IOException("replica.getState() != " + ReplicaState.RUR
            + ", replica=" + replica);
      }

      //check replica's byte on disk
      if (replica.getBytesOnDisk() != oldBlock.getNumBytes()) {
        throw new IOException("THIS IS NOT SUPPOSED TO HAPPEN:"
            + " replica.getBytesOnDisk() != block.getNumBytes(), block="
            + oldBlock + ", replica=" + replica);
      }

      //check replica files before update
      checkReplicaFiles(replica);

      //update replica
      final ReplicaInfo finalized = updateReplicaUnderRecovery(oldBlock
          .getBlockPoolId(), replica, recoveryId,
          newBlockId, newlength);

      boolean copyTruncate = newBlockId != oldBlock.getBlockId();
      if (!copyTruncate) {
        assert finalized.getBlockId() == oldBlock.getBlockId()
            && finalized.getGenerationStamp() == recoveryId
            && finalized.getNumBytes() == newlength
            : "Replica information mismatched: oldBlock=" + oldBlock
            + ", recoveryId=" + recoveryId + ", newlength=" + newlength
            + ", newBlockId=" + newBlockId + ", finalized=" + finalized;
      } else {
        assert finalized.getBlockId() == oldBlock.getBlockId()
            && finalized.getGenerationStamp() == oldBlock.getGenerationStamp()
            && finalized.getNumBytes() == oldBlock.getNumBytes()
            : "Finalized and old information mismatched: oldBlock=" + oldBlock
            + ", genStamp=" + oldBlock.getGenerationStamp()
            + ", len=" + oldBlock.getNumBytes()
            + ", finalized=" + finalized;
      }
      //check replica files after update
      checkReplicaFiles(finalized);

      return finalized;
    } finally {
      if (dataNodeMetrics != null) {
        long updateReplicaUnderRecoveryMs = Time.monotonicNow() - startTimeMs;
        dataNodeMetrics.addUpdateReplicaUnderRecoveryOp(
            updateReplicaUnderRecoveryMs);
      }
    }
  }

  private ReplicaInfo updateReplicaUnderRecovery(
                                          String bpid,
                                          ReplicaInfo rur,
                                          long recoveryId,
                                          long newBlockId,
                                          long newlength) throws IOException {
    //check recovery id
    if (rur.getRecoveryID() != recoveryId) {
      throw new IOException("rur.getRecoveryID() != recoveryId = " + recoveryId
          + ", rur=" + rur);
    }

    boolean copyOnTruncate = newBlockId > 0L && rur.getBlockId() != newBlockId;
    // bump rur's GS to be recovery id
    if(!copyOnTruncate) {
      rur.bumpReplicaGS(recoveryId);
    }

    //update length
    if (rur.getNumBytes() < newlength) {
      throw new IOException("rur.getNumBytes() < newlength = " + newlength
          + ", rur=" + rur);
    }

    if (rur.getNumBytes() > newlength) {
      if(!copyOnTruncate) {
        rur.breakHardLinksIfNeeded();
        rur.truncateBlock(newlength);
        // update RUR with the new length
        rur.setNumBytes(newlength);
      } else {
        // Copying block to a new block with new blockId.
        // Not truncating original block.
        FsVolumeImpl volume = (FsVolumeImpl) rur.getVolume();
        // A previous copy recovery may have finalized this target before its
        // NameNode committed the result. Reuse the same-length target under
        // this volume lock rather than recopying it, leaving old metadata and
        // accounting for its data twice. The snapshot-pinned source is retained.
        final ReplicaInfo previousTarget = volumeMap.get(bpid, newBlockId);
        if (previousTarget != null) {
          if (previousTarget.getState() == ReplicaState.FINALIZED
              && previousTarget.getGenerationStamp() >= recoveryId
              && previousTarget.getVolume() == volume
              && previousTarget.getNumBytes() == newlength
              && rur.getOriginalReplica().getState() == ReplicaState.FINALIZED) {
            // A delayed INIT can wrap the unchanged source after a newer COPY
            // has finished. Reject its UPDATE without stranding the source in
            // RUR; restoring this originally finalized replica changes no bytes.
            checkReplicaFiles(previousTarget);
            finalizeReplica(bpid, rur);
            throw new IOException("Cannot replace copy-truncate target " + previousTarget
                + " with recoveryId=" + recoveryId);
          }
          if (previousTarget.getState() != ReplicaState.FINALIZED
              || previousTarget.getGenerationStamp() >= recoveryId
              || previousTarget.getVolume() != volume
              || previousTarget.getNumBytes() != newlength) {
            throw new IOException("Cannot replace copy-truncate target " + previousTarget
                + " with recoveryId=" + recoveryId);
          }
          checkReplicaFiles(previousTarget);
          previousTarget.bumpReplicaGS(recoveryId);
          checkReplicaFiles(previousTarget);
          return finalizeReplica(bpid, rur);
        }
        ReplicaInPipeline newReplicaInfo = volume.updateRURCopyOnTruncate(
            rur, bpid, newBlockId, recoveryId, newlength);
        if (newReplicaInfo.getState() != ReplicaState.RBW) {
          throw new IOException("Append on block " + rur.getBlockId()
              + " returned a replica of state " + newReplicaInfo.getState()
              + "; expected RBW");
        }

        newReplicaInfo.setNumBytes(newlength);
        volumeMap.add(bpid, newReplicaInfo.getReplicaInfo());
        finalizeReplica(bpid, newReplicaInfo.getReplicaInfo());
      }
    }
    // finalize the block
    return finalizeReplica(bpid, rur);
  }

  @Override // FsDatasetSpi
  public long getReplicaVisibleLength(final ExtendedBlock block)
  throws IOException {
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.DIR,
        block.getBlockPoolId(), getStorageUuidForLock(block),
        datasetSubLockStrategy.blockIdToSubLock(block.getBlockId()))) {
      final Replica replica = getReplicaInfo(block.getBlockPoolId(),
          block.getBlockId());
      if (replica.getGenerationStamp() < block.getGenerationStamp()) {
        throw new IOException(
            "replica.getGenerationStamp() < block.getGenerationStamp(), block="
                + block + ", replica=" + replica);
      }
      return replica.getVisibleLength();
    }
  }

  @Override
  public void addBlockPool(String bpid, Configuration conf)
      throws IOException {
    LOG.info("Adding block pool " + bpid);
    AddBlockPoolException volumeExceptions = new AddBlockPoolException();
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, bpid)) {
      try {
        volumes.addBlockPool(bpid, conf);
      } catch (AddBlockPoolException e) {
        volumeExceptions.mergeException(e);
      }
      volumeMap.initBlockPool(bpid);
      Set<String> vols = storageMap.keySet();
      int numDirLocks = 0;
      for (String v : vols) {
        numDirLocks += addVolumeLocks(bpid, v);
      }
      LOG.info("Added volume locks and {} DIR locks for bpid {} on {} volumes",
          numDirLocks, bpid, vols.size());
    }
    try {
      volumes.getAllVolumesMap(bpid, volumeMap, ramDiskReplicaTracker);
    } catch (AddBlockPoolException e) {
      volumeExceptions.mergeException(e);
    }
    if (volumeExceptions.hasExceptions()) {
      throw volumeExceptions;
    }
    // For test use only.
    if (!blockPoolId.isEmpty()) {
      bpid = blockPoolId;
    }
    cacheManager.initCache(bpid);
  }

  @VisibleForTesting
  public static void setBlockPoolId(String bpid) {
    blockPoolId = bpid;
  }

  @Override
  public void shutdownBlockPool(String bpid) {
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, bpid)) {
      LOG.info("Removing block pool " + bpid);
      Map<DatanodeStorage, BlockListAsLongs> blocksPerVolume
          = getBlockReports(bpid);
      preparedAsyncWriters.remove(bpid);
      volumeMap.cleanUpBlockPool(bpid);
      volumes.removeBlockPool(bpid, blocksPerVolume);
    }
  }
  
  /**
   * Class for representing the Datanode volume information
   */
  private static class VolumeInfo {
    final String directory;
    final long usedSpace; // size of space used by HDFS
    final long freeSpace; // size of free space excluding reserved space
    final long reservedSpace; // size of space reserved for non-HDFS
    final long reservedSpaceForReplicas; // size of space reserved RBW or
                                    // re-replication
    final long numBlocks;
    final StorageType storageType;

    VolumeInfo(FsVolumeImpl v, long usedSpace, long freeSpace) {
      this.directory = v.toString();
      this.usedSpace = usedSpace;
      this.freeSpace = freeSpace;
      this.reservedSpace = v.getReserved();
      this.reservedSpaceForReplicas = v.getReservedForReplicas();
      this.numBlocks = v.getNumBlocks();
      this.storageType = v.getStorageType();
    }
  }  

  private Collection<VolumeInfo> getVolumeInfo() {
    Collection<VolumeInfo> info = new ArrayList<VolumeInfo>();
    for (FsVolumeImpl volume : volumes.getVolumes()) {
      long used = 0;
      long free = 0;
      try (FsVolumeReference ref = volume.obtainReference()) {
        used = volume.getDfsUsed();
        free = volume.getAvailable();
      } catch (ClosedChannelException e) {
        continue;
      } catch (IOException e) {
        LOG.warn(e.getMessage());
        used = 0;
        free = 0;
      }
      
      info.add(new VolumeInfo(volume, used, free));
    }
    return info;
  }

  @Override
  public Map<String, Object> getVolumeInfoMap() {
    final Map<String, Object> info = new HashMap<String, Object>();
    Collection<VolumeInfo> volumes = getVolumeInfo();
    for (VolumeInfo v : volumes) {
      final Map<String, Object> innerInfo = new HashMap<String, Object>();
      innerInfo.put("usedSpace", v.usedSpace);
      innerInfo.put("freeSpace", v.freeSpace);
      innerInfo.put("reservedSpace", v.reservedSpace);
      innerInfo.put("reservedSpaceForReplicas", v.reservedSpaceForReplicas);
      innerInfo.put("numBlocks", v.numBlocks);
      innerInfo.put("storageType", v.storageType);
      info.put(v.directory, innerInfo);
    }
    return info;
  }

  @Override //FsDatasetSpi
  public void deleteBlockPool(String bpid, boolean force)
      throws IOException {
    for (FsVolumeImpl volume : volumes.getVolumes()) {
      datanode.checkDatacenterAsyncPoolDeletionAllowed(bpid, volume);
    }
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, bpid)) {
      List<FsVolumeImpl> curVolumes = volumes.getVolumes();
      if (!force) {
        for (FsVolumeImpl volume : curVolumes) {
          try (FsVolumeReference ref = volume.obtainReference()) {
            if (!volume.isBPDirEmpty(bpid)) {
              LOG.warn(bpid
                  + " has some block files, cannot delete unless forced");
              throw new IOException("Cannot delete block pool, "
                  + "it contains some block files");
            }
          } catch (ClosedChannelException e) {
            // ignore.
          }
        }
      }
      for (FsVolumeImpl volume : curVolumes) {
        try (FsVolumeReference ref = volume.obtainReference()) {
          volume.deleteBPDirectories(bpid, force);
        } catch (ClosedChannelException e) {
          // ignore.
        }
      }
    }
  }
  
  @Override // FsDatasetSpi
  public BlockLocalPathInfo getBlockLocalPathInfo(ExtendedBlock block)
      throws IOException {
    try (AutoCloseableLock lock = lockManager.readLock(LockLevel.DIR,
        block.getBlockPoolId(), getStorageUuidForLock(block),
        datasetSubLockStrategy.blockIdToSubLock(block.getBlockId()))) {
      final Replica replica = volumeMap.get(block.getBlockPoolId(),
          block.getBlockId());
      if (replica == null) {
        throw new ReplicaNotFoundException(block);
      }
      requireUnpinnedReadAllowed(block.getBlockPoolId(), (ReplicaInfo) replica);
      synchronized(replica) {
        if (replica.getGenerationStamp() < block.getGenerationStamp()) {
          throw new IOException(
              "Replica generation stamp < block generation stamp, block="
                  + block + ", replica=" + replica);
        } else if (replica.getGenerationStamp() > block.getGenerationStamp()) {
          block.setGenerationStamp(replica.getGenerationStamp());
        }
      }
    }

    ReplicaInfo r = getBlockReplica(block);
    File blockFile = new File(r.getBlockURI());
    File metaFile = new File(r.getMetadataURI());
    BlockLocalPathInfo info = new BlockLocalPathInfo(block,
        blockFile.getAbsolutePath(), metaFile.toString());
    return info;
  }

  @Override
  public void enableTrash(String bpid) {
    dataStorage.enableTrash(bpid);
  }

  @Override
  public void clearTrash(String bpid) {
    dataStorage.clearTrash(bpid);
  }

  @Override
  public boolean trashEnabled(String bpid) {
    return dataStorage.trashEnabled(bpid);
  }

  @Override
  public void setRollingUpgradeMarker(String bpid) throws IOException {
    dataStorage.setRollingUpgradeMarker(bpid);
  }

  @Override
  public void clearRollingUpgradeMarker(String bpid) throws IOException {
    dataStorage.clearRollingUpgradeMarker(bpid);
  }


  @Override
  public void onCompleteLazyPersist(String bpId, long blockId,
      long creationTime, File[] savedFiles, FsVolumeImpl targetVolume) {
    try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl, bpId)) {
      ramDiskReplicaTracker.recordEndLazyPersist(bpId, blockId, savedFiles);

      targetVolume.incDfsUsedAndNumBlocks(bpId, savedFiles[0].length()
          + savedFiles[1].length());

      // Update metrics (ignore the metadata file size)
      datanode.getMetrics().incrRamDiskBlocksLazyPersisted();
      datanode.getMetrics().incrRamDiskBytesLazyPersisted(savedFiles[1].length());
      datanode.getMetrics().addRamDiskBlocksLazyPersistWindowMs(
          Time.monotonicNow() - creationTime);

      if (LOG.isDebugEnabled()) {
        LOG.debug("LazyWriter: Finish persisting RamDisk block: "
            + " block pool Id: " + bpId + " block id: " + blockId
            + " to block file " + savedFiles[1] + " and meta file " + savedFiles[0]
            + " on target volume " + targetVolume);
      }
    }
  }

  @Override
  public void onFailLazyPersist(String bpId, long blockId) {
    RamDiskReplica block = null;
    block = ramDiskReplicaTracker.getReplica(bpId, blockId);
    if (block != null) {
      LOG.warn("Failed to save replica " + block + ". re-enqueueing it.");
      ramDiskReplicaTracker.reenqueueReplicaNotPersisted(block);
    }
  }

  @Override
  public void submitBackgroundSyncFileRangeRequest(ExtendedBlock block,
      ReplicaOutputStreams outs, long offset, long nbytes, int flags) {
    FsVolumeImpl fsVolumeImpl = this.getVolume(block);
    asyncDiskService.submitSyncFileRangeRequest(fsVolumeImpl, outs, offset,
        nbytes, flags);
  }

  private boolean ramDiskConfigured() {
    for (FsVolumeImpl v: volumes.getVolumes()){
      if (v.isTransientStorage()) {
        return true;
      }
    }
    return false;
  }

  // Add/Remove per DISK volume async lazy persist thread when RamDisk volume is
  // added or removed.
  // This should only be called when the FsDataSetImpl#volumes list is finalized.
  private void setupAsyncLazyPersistThreads() {
    for (FsVolumeImpl v: volumes.getVolumes()){
      setupAsyncLazyPersistThread(v);
    }
  }

  private void setupAsyncLazyPersistThread(final FsVolumeImpl v) {
    // Skip transient volumes
    if (v.isTransientStorage()) {
      return;
    }
    boolean ramDiskConfigured = ramDiskConfigured();
    // Add thread for DISK volume if RamDisk is configured
    if (ramDiskConfigured &&
        asyncLazyPersistService != null &&
        !asyncLazyPersistService.queryVolume(v)) {
      asyncLazyPersistService.addVolume(v);
    }

    // Remove thread for DISK volume if RamDisk is not configured
    if (!ramDiskConfigured &&
        asyncLazyPersistService != null &&
        asyncLazyPersistService.queryVolume(v)) {
      asyncLazyPersistService.removeVolume(v);
    }
  }

  /**
   * Cleanup the old replica and notifies the NN about new replica.
   *
   * @param replicaInfo    - Old replica to be deleted
   * @param newReplicaInfo - New replica object
   * @param bpid           - block pool id
   */
  private void removeOldReplica(ReplicaInfo replicaInfo,
      ReplicaInfo newReplicaInfo, final String bpid) {
    // Before deleting the files from old storage we must notify the
    // NN that the files are on the new storage. Else a blockReport from
    // the transient storage might cause the NN to think the blocks are lost.
    // Replicas must be evicted from client short-circuit caches, because the
    // storage will no longer be same, and thus will require validating
    // checksum.  This also stops a client from holding file descriptors,
    // which would prevent the OS from reclaiming the memory.
    ExtendedBlock extendedBlock =
        new ExtendedBlock(bpid, newReplicaInfo);
    datanode.getShortCircuitRegistry().processBlockInvalidation(
        ExtendedBlockId.fromExtendedBlock(extendedBlock));
    datanode.notifyNamenodeReceivedBlock(
        extendedBlock, null, newReplicaInfo.getStorageUuid(),
        newReplicaInfo.isOnTransientStorage());

    // Remove the old replicas
    cleanupReplica(bpid, replicaInfo);

    // If deletion failed then the directory scanner will cleanup the blocks
    // eventually.
  }

  class LazyWriter implements Runnable {
    private volatile boolean shouldRun = true;
    final int checkpointerInterval;

    public LazyWriter(Configuration conf) {
      this.checkpointerInterval = conf.getInt(
          DFSConfigKeys.DFS_DATANODE_LAZY_WRITER_INTERVAL_SEC,
          DFSConfigKeys.DFS_DATANODE_LAZY_WRITER_INTERVAL_DEFAULT_SEC);
    }

    /**
     * Checkpoint a pending replica to persistent storage now.
     * If we fail then move the replica to the end of the queue.
     * @return true if there is more work to be done, false otherwise.
     */
    private boolean saveNextReplica() {
      RamDiskReplica block = null;
      FsVolumeReference targetReference;
      FsVolumeImpl targetVolume;
      ReplicaInfo replicaInfo;
      boolean succeeded = false;

      try {
        block = ramDiskReplicaTracker.dequeueNextReplicaToPersist();
        if (block != null) {
          try (AutoCloseableLock lock = lockManager.writeLock(LockLevel.BLOCK_POOl,
              block.getBlockPoolId())) {
            replicaInfo = volumeMap.get(block.getBlockPoolId(), block.getBlockId());

            // If replicaInfo is null, the block was either deleted before
            // it could be checkpointed or it is already on persistent storage.
            // This can occur if a second replica on persistent storage was found
            // after the lazy write was scheduled.
            if (replicaInfo != null &&
                replicaInfo.getVolume().isTransientStorage()) {
              // Pick a target volume to persist the block.
              targetReference = volumes.getNextVolume(
                  StorageType.DEFAULT, null, replicaInfo.getNumBytes());
              targetVolume = (FsVolumeImpl) targetReference.getVolume();

              ramDiskReplicaTracker.recordStartLazyPersist(
                  block.getBlockPoolId(), block.getBlockId(), targetVolume);

              if (LOG.isDebugEnabled()) {
                LOG.debug("LazyWriter: Start persisting RamDisk block:"
                    + " block pool Id: " + block.getBlockPoolId()
                    + " block id: " + block.getBlockId()
                    + " on target volume " + targetVolume);
              }

              asyncLazyPersistService.submitLazyPersistTask(
                  block.getBlockPoolId(), block.getBlockId(),
                  replicaInfo.getGenerationStamp(), block.getCreationTime(),
                  replicaInfo, targetReference);
            }
          }
        }
        succeeded = true;
      } catch(IOException ioe) {
        LOG.warn("Exception saving replica " + block, ioe);
      } finally {
        if (!succeeded && block != null) {
          LOG.warn("Failed to save replica " + block + ". re-enqueueing it.");
          onFailLazyPersist(block.getBlockPoolId(), block.getBlockId());
        }
      }
      return succeeded;
    }

    /**
     * Attempt to evict one or more transient block replicas until we
     * have at least bytesNeeded bytes free.
     */
    public void evictBlocks(long bytesNeeded) throws IOException {
      int iterations = 0;

      final long cacheCapacity = cacheManager.getMemCacheCapacity();

      while (iterations++ < MAX_BLOCK_EVICTIONS_PER_ITERATION &&
             (cacheCapacity - cacheManager.getMemCacheUsed()) < bytesNeeded) {
        RamDiskReplica replicaState = ramDiskReplicaTracker.getNextCandidateForEviction();

        if (replicaState == null) {
          break;
        }

        if (LOG.isDebugEnabled()) {
          LOG.debug("Evicting block " + replicaState);
        }

        ReplicaInfo replicaInfo, newReplicaInfo;
        final String bpid = replicaState.getBlockPoolId();
        final FsVolumeImpl lazyPersistVolume = replicaState.getLazyPersistVolume();

        try (AutoCloseableLock lock = lockManager.readLock(LockLevel.BLOCK_POOl, bpid)) {
          replicaInfo = getReplicaInfo(replicaState.getBlockPoolId(),
                                       replicaState.getBlockId());
          Preconditions.checkState(replicaInfo.getVolume().isTransientStorage());
          ramDiskReplicaTracker.discardReplica(replicaState.getBlockPoolId(),
              replicaState.getBlockId(), false);

          try (AutoCloseableLock lock1 = lockManager.writeLock(LockLevel.VOLUME,
              bpid, lazyPersistVolume.getStorageID())) {
            // Move the replica from lazyPersist/ to finalized/ on
            // the target volume
            newReplicaInfo =
                replicaState.getLazyPersistVolume().activateSavedReplica(bpid,
                    replicaInfo, replicaState);
            // Update the volumeMap entry.
            volumeMap.add(bpid, newReplicaInfo);

            // Update metrics
            datanode.getMetrics().incrRamDiskBlocksEvicted();
            datanode.getMetrics().addRamDiskBlocksEvictionWindowMs(
                Time.monotonicNow() - replicaState.getCreationTime());
            if (replicaState.getNumReads() == 0) {
              datanode.getMetrics().incrRamDiskBlocksEvictedWithoutRead();
            }
          }

          // Delete the block+meta files from RAM disk and release locked
          // memory.
          removeOldReplica(replicaInfo, newReplicaInfo, bpid);
        }
      }
    }

    @Override
    public void run() {
      int numSuccessiveFailures = 0;

      while (fsRunning && shouldRun) {
        try {
          numSuccessiveFailures = saveNextReplica() ? 0 : (numSuccessiveFailures + 1);

          // Sleep if we have no more work to do or if it looks like we are not
          // making any forward progress. This is to ensure that if all persist
          // operations are failing we don't keep retrying them in a tight loop.
          if (numSuccessiveFailures >= ramDiskReplicaTracker.numReplicasNotPersisted()) {
            Thread.sleep(checkpointerInterval * 1000);
            numSuccessiveFailures = 0;
          }
        } catch (InterruptedException e) {
          LOG.info("LazyWriter was interrupted, exiting");
          break;
        } catch (Exception e) {
          LOG.warn("Ignoring exception in LazyWriter:", e);
        }
      }
    }

    public void stop() {
      shouldRun = false;
    }
  }
  
  @Override
  public void setPinning(ExtendedBlock block) throws IOException {
    if (!blockPinningEnabled) {
      return;
    }
    
    ReplicaInfo r = getBlockReplica(block);
    r.setPinning(localFS);
  }
  
  @Override
  public boolean getPinning(ExtendedBlock block) throws IOException {
    if (!blockPinningEnabled) {
      return  false;
    }
    ReplicaInfo r = getBlockReplica(block);
    return r.getPinning(localFS);
  }

  @Override
  public MountVolumeMap getMountVolumeMap() {
    return volumes.getMountVolumeMap();
  }

  @Override
  public boolean isDeletingBlock(String bpid, long blockId) {
    synchronized(deletingBlock) {
      Set<Long> s = deletingBlock.get(bpid);
      return s != null ? s.contains(blockId) : false;
    }
  }
  
  public void removeDeletedBlocks(String bpid, Set<Long> blockIds) {
    synchronized (deletingBlock) {
      Set<Long> s = deletingBlock.get(bpid);
      if (s != null) {
        for (Long id : blockIds) {
          s.remove(id);
        }
      }
    }
  }

  protected void addDeletingBlock(String bpid, Long blockId) {
    synchronized(deletingBlock) {
      Set<Long> s = deletingBlock.get(bpid);
      if (s == null) {
        s = new HashSet<Long>();
        deletingBlock.put(bpid, s);
      }
      s.add(blockId);
    }
  }

  void releaseLockedMemory(long count, boolean roundup) {
    if (roundup) {
      cacheManager.release(count);
    } else {
      cacheManager.releaseRoundDown(count);
    }
  }

  /**
   * Attempt to evict blocks from cache Manager to free the requested
   * bytes.
   *
   * @param bytesNeeded
   */
  @VisibleForTesting
  public void evictLazyPersistBlocks(long bytesNeeded) {
    try {
      ((LazyWriter) lazyWriter.getRunnable()).evictBlocks(bytesNeeded);
    } catch(IOException ioe) {
      LOG.info("Ignoring exception ", ioe);
    }
  }

  /**
   * Attempt to reserve the given amount of memory with the cache Manager.
   * @param bytesNeeded
   * @return
   */
  boolean reserveLockedMemory(long bytesNeeded) {
    if (cacheManager.reserve(bytesNeeded) > 0) {
      return true;
    }

    // Round up bytes needed to osPageSize and attempt to evict
    // one more more blocks to free up the reservation.
    bytesNeeded = cacheManager.roundUpPageSize(bytesNeeded);
    evictLazyPersistBlocks(bytesNeeded);
    return cacheManager.reserve(bytesNeeded) > 0;
  }

  @VisibleForTesting
  public int getNonPersistentReplicas() {
    return ramDiskReplicaTracker.numReplicasNotPersisted();
  }

  @VisibleForTesting
  public void setTimer(Timer newTimer) {
    this.timer = newTimer;
  }

  /**
   * Return the number of BP service count.
   */
  public int getBPServiceCount() {
    return datanode.getBpOsCount();
  }

  /**
   * Return the number of volume.
   */
  public int getVolumeCount() {
    return volumes.getVolumes().size();
  }

  void stopAllDataxceiverThreads(FsVolumeImpl volume) {
    for (String bpid : volumeMap.getBlockPoolList()) {
      try (AutoCloseDataSetLock lock = lockManager
          .writeLock(LockLevel.BLOCK_POOl, bpid)) {
        volumeMap.replicas(bpid, (iterator) -> {
          while (iterator.hasNext()) {
            ReplicaInfo replicaInfo = iterator.next();
            if ((replicaInfo.getState() == ReplicaState.TEMPORARY
                || replicaInfo.getState() == ReplicaState.RBW)
                && replicaInfo.getVolume().equals(volume)) {
              ReplicaInPipeline replicaInPipeline =
                  (ReplicaInPipeline) replicaInfo;
              replicaInPipeline.interruptThread();
            }
          }
        });
      }
    }
  }

  @Override
  public List<FsVolumeImpl> getVolumeList() {
    return volumes.getVolumes();
  }

  @Override
  public long getLastDirScannerFinishTime() {
    return this.lastDirScannerFinishTime;
  }

  @Override
  public void setLastDirScannerFinishTime(long time) {
    this.lastDirScannerFinishTime = time;
  }

  @VisibleForTesting
  long getCurDirScannerNotifyCount() {
    return curDirScannerNotifyCount;
  }

  @Override
  public long getPendingAsyncDeletions() {
    return asyncDiskService.countPendingDeletions();
  }

  @Override
  public long getNumBlocks() throws IOException {
    return volumes.getNumBlocks();
  }
}

