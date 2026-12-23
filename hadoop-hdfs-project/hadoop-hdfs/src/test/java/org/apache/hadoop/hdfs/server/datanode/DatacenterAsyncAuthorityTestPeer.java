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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;

/** Qualification facade across package boundaries; NOT a production endpoint/API. */
public final class DatacenterAsyncAuthorityTestPeer implements AutoCloseable {
  private final DataNode datanode;
  private final String pool;
  private final DatacenterAsyncEpochGuard guard;
  private final DatacenterAsyncReplicaReceiptService receipts;
  private DatacenterAsyncAuthorityController controller;

  public DatacenterAsyncAuthorityTestPeer(DataNode datanode, String pool, boolean create)
      throws IOException {
    this.datanode = datanode;
    this.pool = pool;
    List<Path> roots = new ArrayList<>();
    try (FsVolumeReferences volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (FsVolumeSpi volume : volumes) {
        Path current = new File(volume.getBaseURI()).toPath().resolve("current")
            .resolve(pool).resolve("current");
        if (!Files.isDirectory(current)) {
          throw new IOException("No native block pool root for qualification guard");
        }
        roots.add(current.resolve("async-authority-qualification"));
      }
    }
    guard = create ? DatacenterAsyncEpochGuard.create(roots, pool, datanode.getDatanodeUuid(), 1)
        : DatacenterAsyncEpochGuard.open(roots, pool, datanode.getDatanodeUuid());
    receipts = new DatacenterAsyncReplicaReceiptService(datanode, guard, pool);
  }
  private DatacenterAsyncAuthorityTestPeer(DataNode datanode, String pool,
      DatacenterAsyncAuthorityController controller) throws IOException {
    if (controller == null) {
      throw new IOException("No restored native async authority lifecycle");
    }
    this.datanode = datanode;
    this.pool = pool;
    this.controller = controller;
    this.guard = controller.getGuard();
    this.receipts = new DatacenterAsyncReplicaReceiptService(datanode, guard, pool);
  }

  public static DatacenterAsyncAuthorityTestPeer activateNativeStorage(DataNode dn, String pool)
      throws IOException {
    dn.getBPOfferService(pool).activateAsyncStorage();
    return attachedNativeStorage(dn, pool);
  }

  public static DatacenterAsyncAuthorityTestPeer attachedNativeStorage(DataNode dn, String pool)
      throws IOException {
    return new DatacenterAsyncAuthorityTestPeer(dn, pool,
        dn.getBPOfferService(pool).getAsyncAuthorityController());
  }

  public DatacenterAsyncPacketWriteContext holdPacketAdmission(
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest request)
      throws IOException {
    return controller.openPacketWriter(request, () -> { });
  }

  public byte[] beginWriterPublication(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterPublicationCommand.Request request) throws IOException {
    return datanode.beginDatacenterAsyncWriterPublication(request);
  }

  public void activateWriter(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterPublicationCommand.Request request) throws IOException {
    datanode.activateDatacenterAsyncWriter(request);
  }

  public java.io.Closeable openRecoveredReceiver(DatacenterAsyncPacketWriteContext context)
      throws IOException {
    var request = context.getRequest();
    var block = context.getCapacity();
    long cut = request.getResumeOffset();
    block.setNumBytes(cut);
    var receiver = new BlockReceiver(block, org.apache.hadoop.fs.StorageType.DISK,
        new java.io.DataInputStream(new java.io.ByteArrayInputStream(new byte[0])),
        "local", "local", org.apache.hadoop.hdfs.protocol.datatransfer
            .BlockConstructionStage.PIPELINE_SETUP_STREAMING_RECOVERY, 0, cut, cut,
        "qualification", null, datanode, request.getIntent().getChecksum(),
        CachingStrategy.newDefaultStrategy(), false, false, request.getWrite().getStorageId(),
        context);
    if (receiver.getReplica().getNumBytes() != cut
        || receiver.getReplica().getGenerationStamp() != block.getGenerationStamp()) {
      receiver.close();
      throw new IOException("Restored receiver did not retain the confirmed GS and cut");
    }
    return receiver;
  }

  public byte[] checkpointRecoveredReceiver(DatacenterAsyncPacketWriteContext context,
      byte[] grant, String boundary, long deadline) throws IOException {
    var prefix = context.getCapacity();
    prefix.setNumBytes(context.getRequest().getResumeOffset());
    var verified = datanode.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        grant, org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
            .Purpose.BOUND_SOURCE_INSPECTION_GRANT);
    return datanode.getFSDataset().checkpointDatacenterAsyncPrefix(prefix, context,
        verified, true, deadline, boundary);
  }

  public void sealRecoveredReceiver(DatacenterAsyncPacketWriteContext context, long length)
      throws IOException {
    var block = context.getCapacity();
    block.setNumBytes(length);
    datanode.getFSDataset().sealDatacenterAsyncResumedRbw(block, context);
  }

  public byte[] readNativeBlock(ExtendedBlock block) throws IOException {
    try (var stream = datanode.getFSDataset().getBlockInputStream(block, 0)) {
      return stream.readAllBytes();
    }
  }

  public void placeRecoveredReceiver(DatacenterAsyncPacketWriteContext context)
      throws IOException {
    var block = context.getCapacity();
    block.setNumBytes(context.getRequest().getResumeOffset());
    datanode.getFSDataset().placeDatacenterAsyncSealedWriter(block, context);
  }

  public static AutoCloseable failWriterPlacementAfterMetadataMove() {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
      if (record.toString().endsWith(".writer-final-placement")
          && phase.equals("afterMetadataMove")) {
        throw new IOException("Injected successor placement failure after metadata move");
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public static AutoCloseable failWriterProgressAfterRename() {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
      if (record.toString().endsWith(".writer-progress") && phase.equals("afterRename")) {
        throw new IOException("Injected successor seal failure after rename");
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public void persistWriterResume(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterPublicationCommand.Request request) throws IOException {
    datanode.persistDatacenterAsyncWriterResume(request);
  }

  public void checkpointWriterProgress(String storage, long block, long length, byte[] digest,
      boolean sync, String operation) throws IOException {
    writerTransitionStore(storage).checkpointWriterProgress(block, length, digest, sync,
        operation);
  }

  public static AutoCloseable failWriterResumeAfterRename() {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-resume-state") && current.equals("afterRename")) {
        throw new IOException("Injected writer resume state failure after rename");
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public ReplicaBeingWritten preparedWriter(long block) {
    return org.apache.hadoop.hdfs.server.datanode.fsdataset.impl
        .DatacenterAsyncWriterAdopterTestPeer.preparedWriter(datanode.getFSDataset(), pool, block);
  }

  public String nativeReplica(long block) {
    return datanode.getFSDataset().getReplicaString(pool, block);
  }

  public boolean reportsFinalizedReplica(ExtendedBlock block) {
    for (var report : datanode.getFSDataset().getBlockReports(pool).values()) {
      for (var entry : report) {
        if (entry.getBlockId() == block.getBlockId()
            && entry.getGenerationStamp() == block.getGenerationStamp()
            && entry.getNumBytes() == block.getNumBytes()
            && entry.getState() == org.apache.hadoop.hdfs.server.common.HdfsServerConstants
                .ReplicaState.FINALIZED) {
          return true;
        }
      }
    }
    return false;
  }

  public boolean reportsReplica(long block) {
    for (var report : datanode.getFSDataset().getBlockReports(pool).values()) {
      for (var entry : report) {
        if (entry.getBlockId() == block) {
          return true;
        }
      }
    }
    return false;
  }

  public static AutoCloseable failWriterPublicationAt(String phase) {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-publication") && current.equals(phase)) {
        throw new IOException("Injected publication intent failure: " + phase);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public static AutoCloseable failWriterCutRecordAt(String phase) {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-cut-state") && current.equals(phase)) {
        throw new IOException("Injected writer cut record failure: " + phase);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public static AutoCloseable failInstalledWriterStateAfterRename() {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
      if (record.toString().endsWith(".writer-installed-state") && phase.equals("afterRename")) {
        throw new IOException("Injected installed writer STATE failure after rename");
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public byte[] beginWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    return datanode.beginDatacenterAsyncWriterAdoption(request);
  }

  public byte[] inspectWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    return datanode.inspectDatacenterAsyncWriterAdoption(request);
  }

  public byte[] commitWriterAdoption(org.apache.hadoop.hdfs.security.token.block
      .DatacenterAsyncWriterAdoptionCommand.Request request) throws IOException {
    return datanode.commitDatacenterAsyncWriterAdoption(request);
  }

  public static AutoCloseable failWriterAdoptedAt(String phase) {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-adopted") && current.equals(phase)) {
        throw new IOException("Injected adopted STATE failure: " + phase);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public static AutoCloseable failWriterAdoptionAt(String phase) {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-adoption") && current.equals(phase)) {
        throw new IOException("Injected adoption intent failure: " + phase);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  public static AutoCloseable failWriterTransitionAt(String phase) {
    var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, current) -> {
      if (record.toString().endsWith(".writer-transition") && current.equals(phase)) {
        throw new IOException("Injected production writer transition failure: " + phase);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(old);
  }

  /** Raw test-only marker injection; no authenticated production transition endpoint. */
  public Path injectWriterTransition(
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor decision,
      String failPhase) throws IOException {
    var block = decision.getHead().getSource().getAllocatedBlock();
    var own = decision.getTarget().getPipelineIntent().getMembers().stream().filter(member ->
        member.getDatanodeUuid().equals(datanode.getDatanodeUuid())).findFirst().orElseThrow();
    try (var volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(own.getStorageId())) {
          continue;
        }
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        var state = store.hasWriterTransition(block.getBlockId())
            ? store.readWriterTransition(block.getBlockId()).getSource()
            : store.read(block.getBlockId());
        var marker = new DatacenterAsyncWriterTransition(decision, state);
        var old = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
          if (record.toString().endsWith(".writer-transition") && phase.equals(failPhase)) {
            throw new IOException("Injected writer transition sync failure: " + phase);
          }
        });
        try {
          store.beginWriterTransition(marker);
        } finally {
          DatacenterAsyncReplicaStateStore.setHookForTests(old);
        }
        return new File(volume.getBaseURI()).toPath().resolve("current").resolve(pool)
            .resolve("current").resolve(DatacenterAsyncStorageLayout.ROOT).resolve("replicas")
            .resolve("blk_" + block.getBlockId() + ".writer-transition");
      }
    }
    throw new IOException("No source volume for writer-transition fixture");
  }

  public DatacenterAsyncReplicaStateStore writerTransitionStore(String storage) throws IOException {
    try (var volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (volume.getStorageID().equals(storage)) {
          return datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        }
      }
    }
    throw new IOException("No fixture storage");
  }

  public int writerFreezeAvailable() {
    return controller.writerFreezeAvailableForTests();
  }

  public int packetWriterReferences(long block) throws IOException {
    return controller.packetWriterForTests(block).referenceCountForTests();
  }

  public AutoCloseable failWriterResourceRelease(long block) {
    var previous = DatacenterAsyncPacketWriteContext.setReleaseHookForTests((receiver, id) -> {
      if (id == block && receiver.equals(datanode.getDatanodeUuid())) {
        throw new IOException("Qualification: writer resource release result failed");
      }
    });
    return () -> DatacenterAsyncPacketWriteContext.setReleaseHookForTests(previous);
  }

  public AutoCloseable retainPacketWriter(long block) throws IOException {
    return controller.packetWriterForTests(block).retain();
  }

  public org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
      activePacketRequest(long block) throws IOException {
    return controller.packetWriterForTests(block).getRequest();
  }

  public void freezePacketWriterLocally(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent expected,
      long waitMillis) throws IOException {
    controller.freezePacketWriterLocally(expected, waitMillis);
  }

  public void replayPacketAdmission(
      org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest request)
      throws IOException {
    try (var context = controller.openPacketWriter(request, () -> { })) {
      context.check();
    }
  }

  public byte[] publishDeliveryForTest(DatacenterAsyncDeliveryStage stage) throws IOException {
    return controller.publishDelivery(stage);
  }

  public static AutoCloseable failPublishedStagingCleanup() {
    var previous = DatacenterAsyncDeliveryStage.setCleanupHookForTests(path -> {
      throw new IOException("Qualification: publication durable but cleanup lost");
    });
    return () -> DatacenterAsyncDeliveryStage.setCleanupHookForTests(previous);
  }

  public static void probeNativeStorage(DataNode dn, String pool) throws IOException {
    try (DatacenterAsyncEpochGuard opened =
        DatacenterAsyncStorageLayout.openIfActivated(dn, pool)) {
      if (opened == null) {
        throw new IOException("Pool unexpectedly lost persistent activation");
      }
    }
  }

  public List<Path> nativePoolRoots() throws IOException {
    List<Path> roots = new ArrayList<>();
    try (FsVolumeReferences volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (FsVolumeSpi volume : volumes) {
        roots.add(new File(volume.getBaseURI()).toPath().resolve("current")
            .resolve(pool).resolve("current").toRealPath());
      }
    }
    return roots;
  }

  public void rejectRollbackBeforeNativeRecovery(Path current,
      org.apache.hadoop.hdfs.server.protocol.NamespaceInfo namespace) throws IOException {
    DatacenterAsyncStorageLayout.beforeAnalyze(new org.apache.hadoop.hdfs.server.common.Storage
        .StorageDirectory(current.getParent().toFile()), namespace,
        org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption.ROLLBACK);
  }

  /** Explicit on-disk fixture injection; never a public async writer/admission path. */
  public ReplicaFixture replicaFixture(byte[] encodedGrant, ExtendedBlock block)
      throws IOException {
    var purpose = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof
        .fromBytes(encodedGrant).getClaims().getPurpose();
    if (!purpose.isWriteGrant()) {
      throw new IOException("Qualification fixture needs a write capability");
    }
    var verified = datanode.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        encodedGrant, purpose);
    LocalReplica replica =
        (LocalReplica) datanode.getFSDataset().getReplica(pool, block.getBlockId());
    DatacenterAsyncReplicaStateStore store = datanode.openDatacenterAsyncReplicaStateStore(
        pool, replica.getVolume());
    if (store == null) {
      throw new IOException("Qualification requires native activated storage");
    }
    return new ReplicaFixture(store, verified, replica,
        new Target(datanode.getDatanodeUuid(), replica.getStorageUuid()));
  }

  public static final class ReplicaFixture {
    private final DatacenterAsyncReplicaStateStore store;
    private final org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager
        .VerifiedAsyncProof grant;
    private final LocalReplica replica;
    private final DatacenterAsyncReplicaState initial;
    private ReplicaFixture(DatacenterAsyncReplicaStateStore store,
        org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager
            .VerifiedAsyncProof grant,
        LocalReplica replica, Target target) throws IOException {
      this.store = store;
      this.grant = grant;
      this.replica = replica;
      org.apache.hadoop.util.DataChecksum checksum;
      try (var input = new java.io.DataInputStream(java.nio.file.Files.newInputStream(
          replica.getMetaFile().toPath()))) {
        checksum = BlockMetadataHeader.readHeader(input).getChecksum();
      }
      initial = DatacenterAsyncReplicaState.allocated(grant, target, checksum);
      store.write(initial);
    }
    public Path data() {
      return replica.getBlockFile().toPath();
    }
    public Path metadata() {
      return replica.getMetaFile().toPath();
    }
    public Path label() {
      return new File(replica.getVolume().getBaseURI()).toPath().resolve("current")
          .resolve(grant.getClaims().getBlock().getBlockPoolId()).resolve("current")
          .resolve(DatacenterAsyncStorageLayout.ROOT).resolve("replicas")
          .resolve("blk_" + replica.getBlockId() + ".state");
    }
    public void protect(long length, byte[] digest, boolean finalized) throws IOException {
      try (var data = java.nio.channels.FileChannel.open(data(),
          java.nio.file.StandardOpenOption.WRITE)) {
        data.force(true);
      }
      try (var meta = java.nio.channels.FileChannel.open(metadata(),
          java.nio.file.StandardOpenOption.WRITE)) {
        java.nio.ByteBuffer version = java.nio.ByteBuffer.allocate(2);
        version.putShort(BlockMetadataHeader.DATACENTER_ASYNC_VERSION).flip();
        while (version.hasRemaining()) {
          meta.write(version);
        }
        meta.force(true);
      }
      Path limit = new File(replica.getVolume().getBaseURI()).toPath().toRealPath();
      for (Path dir = data().getParent().toRealPath(); dir != null && dir.startsWith(limit);
          dir = dir.equals(limit) ? null : dir.getParent()) {
        try (var channel = java.nio.channels.FileChannel.open(dir,
            java.nio.file.StandardOpenOption.READ)) {
          channel.force(true);
        }
      }
      store.write(initial.confirm(grant, length, digest, true, finalized,
          java.util.UUID.randomUUID().toString()));
    }
    public void corruptLastChecksum() throws IOException {
      try (var file = new java.io.RandomAccessFile(metadata().toFile(), "rw")) {
        file.seek(file.length() - 1);
        int value = file.read();
        file.seek(file.length() - 1);
        file.write(value ^ 1);
        file.getChannel().force(true);
      }
    }
    public long legacyIntegrityOnCopy(Path copy) throws Exception {
      Object volume = replica.getVolume();
      java.lang.reflect.Method pool = volume.getClass().getDeclaredMethod(
          "getBlockPoolSlice", String.class);
      pool.setAccessible(true);
      Object slice = pool.invoke(volume, grant.getClaims().getBlock().getBlockPoolId());
      java.lang.reflect.Method integrity = slice.getClass().getDeclaredMethod(
          "validateIntegrityAndSetLength", File.class, long.class);
      integrity.setAccessible(true);
      return (Long) integrity.invoke(slice, copy.toFile(), replica.getGenerationStamp());
    }
  }

  public void startManagedAuthority() throws IOException {
    controller = datanode.getBPOfferService(pool).startAsyncAuthority(guard);
  }
  public long managedEpoch() {
    return controller == null ? 0 : controller.getInstalledEpoch();
  }
  public long managedRequests() {
    return controller == null ? 0 : controller.getRequests();
  }
  public long authorityEpochHint() {
    return datanode.getBPOfferService(pool).getAsyncAuthorityEpochHint();
  }
  public Object authorityChannel() {
    return datanode.getBPOfferService(pool).getActiveNN();
  }
  public long managedFailures() {
    return controller == null ? 0 : controller.getFailures();
  }
  public boolean managedAlive() {
    return controller != null && controller.isAlive();
  }
  public void requireMutation() throws IOException {
    try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(guard.getEpoch())) {
      lease.check();
    }
  }

  public String challenge() {
    return guard.getBootstrapChallenge();
  }
  public long epoch() {
    return guard.getEpoch();
  }
  public Target target(ExtendedBlock block) throws IOException {
    ReplicaInfo replica = (ReplicaInfo) datanode.getFSDataset()
        .getReplica(pool, block.getBlockId());
    return new Target(datanode.getDatanodeUuid(), replica.getStorageUuid());
  }
  public boolean hasActiveAuthorityChannel() {
    BPOfferService service = datanode.getBPOfferService(pool);
    return service != null && service.bpRegistration != null && service.getActiveNN() != null;
  }
  public org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration registration() {
    return new org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration(
        datanode.getDatanodeUuid(), datanode.getBPOfferService(pool).bpRegistration);
  }
  public byte[] requestAuthorityOverWire(int version) throws IOException {
    BPOfferService service = datanode.getBPOfferService(pool);
    if (!hasActiveAuthorityChannel()) {
      throw new IOException("No native active DN-to-NN authority channel");
    }
    // Borrowed native actor proxy: lifetime stays owned by BPOfferService.
    return service.getActiveNN().requestDatacenterAsyncAuthority(service.bpRegistration,
        challenge(), org.apache.hadoop.util.Time.now() + 30000, version);
  }

  private final String qualificationBoot = java.util.UUID.randomUUID().toString();

  public String bootId() {
    return controller == null ? qualificationBoot : controller.getBootId();
  }

  public String observationNonce() {
    return controller == null ? null : controller.getObservationNonce();
  }

  public void reRegisterActiveActor() throws IOException {
    BPOfferService service = datanode.getBPOfferService(pool);
    for (BPServiceActor actor : service.getBPServiceActors()) {
      if (actor.getNameNodeProxy() == service.getActiveNN()) {
        actor.reRegister();
        return;
      }
    }
    throw new IOException("No active native actor for registration");
  }

  public void acknowledgeOverWire(byte[] witness, String boot, int version) throws IOException {
    acknowledgeOverWire(witness, boot, version, 0);
  }

  public void acknowledgeOverWire(byte[] witness, String boot, int version, int freshWriter)
      throws IOException {
    try (var lease = guard.acquireMutation(guard.getEpoch())) {
      lease.check();
      BPOfferService service = datanode.getBPOfferService(pool);
      service.getActiveNN().confirmDatacenterAsyncInstallation(service.bpRegistration, boot,
          witness, version, freshWriter);
      lease.check();
    }
  }

  public void install(byte[] proof) throws IOException {
    guard.installVerifiedAuthority(datanode.getBlockPoolTokenSecretManager()
        .verifyDatacenterAsyncAuthorityProof(pool, proof), 5000);
  }
  @FunctionalInterface
  public interface PacketWriteHook {
    void beforeLocalWrite(String dn, long offset, int length) throws IOException;
  }
  public static AutoCloseable packetWriteHook(PacketWriteHook hook) {
    var old = DatacenterAsyncPacketWriteContext.setHookForTests(hook::beforeLocalWrite);
    return () -> DatacenterAsyncPacketWriteContext.setHookForTests(old);
  }

  public static org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
      packetRequest(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
          intent,
      org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs.security.token.block
          .BlockTokenIdentifier> transport, byte[] grant, String client,
      org.apache.hadoop.hdfs.protocol.DatanodeInfo[] targets) throws IOException {
    return org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest.create(
        packetHeader(intent, transport, client, targets, 0),
        intent, grant, targets[0].getDatanodeUuid());
  }

  public static org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest
      resumePacketRequest(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
          intent,
      org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs.security.token.block
          .BlockTokenIdentifier> transport, java.util.List<byte[]> grants,
      org.apache.hadoop.hdfs.protocol.DatanodeInfo[] targets, long cut) throws IOException {
    return org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest.resume(
        packetHeader(intent, transport, "qualification-recovered-writer", targets, cut),
        intent, grants.get(0), targets[0].getDatanodeUuid(), grants.subList(1, grants.size()));
  }

  private static org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto
      packetHeader(org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent
          intent,
      org.apache.hadoop.security.token.Token<org.apache.hadoop.hdfs.security.token.block
          .BlockTokenIdentifier> transport, String client,
      org.apache.hadoop.hdfs.protocol.DatanodeInfo[] targets, long cut) {
    var block = intent.getCapacity();
    block.setNumBytes(cut);
    var base = org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BaseHeaderProto.newBuilder()
        .setBlock(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convert(block))
        .setToken(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convert(transport));
    var header = org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.ClientOperationHeaderProto
        .newBuilder().setBaseHeader(base).setClientName(client);
    var stage = cut == 0
        ? org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos
            .OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_CREATE
        : org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos
            .OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_STREAMING_RECOVERY;
    var body = org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto
        .newBuilder()
        .setHeader(header).setStage(stage)
        .setPipelineSize(targets.length).setMinBytesRcvd(cut).setMaxBytesRcvd(cut)
        .setLatestGenerationStamp(0).setRequestedChecksum(org.apache.hadoop.hdfs.protocol
            .datatransfer.DataTransferProtoUtil.toProto(intent.getChecksum()))
        .setStorageType(org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.StorageTypeProto.DISK)
        .setStorageId(intent.getMembers().get(0).getStorageId());
    for (int i = 1; i < targets.length; i++) {
      body.addTargets(org.apache.hadoop.hdfs.protocolPB.PBHelperClient
          .convertDatanodeInfo(targets[i]))
          .addTargetStorageIds(intent.getMembers().get(i).getStorageId())
          .addTargetStorageTypes(org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.StorageTypeProto
              .DISK);
    }
    return body.build();
  }

  public java.nio.file.Path localBlockFile(ExtendedBlock block) throws IOException {
    var replica = (LocalReplica) datanode.getFSDataset().getReplica(pool, block.getBlockId());
    if (replica == null) {
      throw new IOException("No native local replica");
    }
    return replica.getBlockFile().toPath();
  }

  public DatacenterAsyncReplicaState localState(ExtendedBlock block) throws IOException {
    var replica = (LocalReplica) datanode.getFSDataset().getReplica(pool, block.getBlockId());
    if (replica == null) {
      throw new IOException("No published native state during recovery");
    }
    return datanode.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume())
        .read(block.getBlockId());
  }

  public static AutoCloseable failReclamationAt(String interruption) {
    var previous = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      if (file.getFileName().toString().endsWith(".reclamation") && phase.equals(interruption)) {
        throw new IOException("Injected reclamation RPC interruption: " + interruption);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(previous);
  }

  /** Test-only local reclamation fixture, NOT a purge RPC, native CRC proof or live authority. */
  public static DatacenterAsyncRetirementReclamation prepareReclamationForAccountingTest(
      DataNode dn, String pool, ExtendedBlock block, byte[] finish) throws IOException {
    try (var lock = dn.getFSDataset().acquireDatasetLockManager().writeLock(
        org.apache.hadoop.hdfs.server.common.DataNodeLockManager.LockLevel.BLOCK_POOl, pool);
        var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store != null && store.hasRetirement(block.getBlockId())) {
          var marker = store.readRetirement(block.getBlockId());
          var directory = store.inspectRetirementDirectory(marker);
          byte[] meta = Files.readAllBytes(directory.resolve("meta"));
          return new DatacenterAsyncRetirementReclamation(marker, finish, meta.length,
              DatacenterAsyncReplicaState.hash(meta), false);
        }
      }
    }
    throw new IOException("Missing native retired pair for accounting fixture");
  }

  public static void reclaimForAccountingTest(DataNode dn, String pool,
      DatacenterAsyncRetirementReclamation plan, String interruption) throws IOException {
    var previous = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      if (file.getFileName().toString().endsWith(".reclamation") && phase.equals(interruption)) {
        throw new IOException("Injected accounting fixture partial purge");
      }
    });
    try (var lock = dn.getFSDataset().acquireDatasetLockManager().writeLock(
        org.apache.hadoop.hdfs.server.common.DataNodeLockManager.LockLevel.BLOCK_POOl, pool);
        var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        var store = dn.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store != null && store.hasRetirement(plan.getRetirement().getState().getBlock()
            .getBlockId())) {
          store.reclaimRetirement(plan, () -> { });
          return;
        }
      }
      throw new IOException("Missing accounting fixture retirement");
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(previous);
    }
  }

  /** Test injection of durable exclusion ONLY; not an implemented DN retirement endpoint. */
  public void injectRetirementTombstone(ExtendedBlock block, String operation,
      byte[] authorization, byte[] fingerprint) throws IOException {
    var replica = (LocalReplica) datanode.getFSDataset().getReplica(pool, block.getBlockId());
    if (replica == null) {
      throw new IOException("No physical target for retirement fixture");
    }
    var store = datanode.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume());
    var record = new DatacenterAsyncRetirementTombstone(store.read(block.getBlockId()),
        operation, authorization, fingerprint);
    try (var lease = guard.acquireMutation(controller.getInstalledEpoch(), () -> { })) {
      lease.check();
      store.beginRetirement(record);
      lease.check();
    }
  }

  public DatacenterAsyncDeliveryStage openDeliveryStage(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent,
      byte[] grant) throws IOException {
    if (controller == null) {
      throw new IOException("Delivery qualification requires the actual BPOS controller");
    }
    return controller.openDeliveryStage(intent, grant);
  }

  public org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead capturePrefix(
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent source,
      byte[] grant, ExtendedBlock prefix, byte[] expected) throws IOException {
    if (controller == null) {
      throw new IOException("Prefix capture qualification requires native BPOS ownership");
    }
    return controller.capturePrefix(source, grant, prefix, expected,
        org.apache.hadoop.util.Time.now() + 30000);
  }

  public final class HeldOrdinaryRead implements AutoCloseable {
    private final BlockSender sender;
    private HeldOrdinaryRead(ExtendedBlock block) throws IOException {
      sender = new BlockSender(new ExtendedBlock(block), 0, block.getNumBytes(), false, true, true,
          datanode, null, CachingStrategy.newDefaultStrategy());
    }
    public byte[] read() throws IOException {
      var wire = new java.io.ByteArrayOutputStream();
      sender.sendBlock(new java.io.DataOutputStream(wire), wire, null);
      var input = new java.io.ByteArrayInputStream(wire.toByteArray());
      var result = new java.io.ByteArrayOutputStream();
      try (var packets = new org.apache.hadoop.hdfs.protocol.datatransfer.PacketReceiver(false)) {
        while (true) {
          packets.receiveNextPacket(input);
          var data = packets.getDataSlice();
          byte[] bytes = new byte[data.remaining()];
          data.get(bytes);
          result.write(bytes);
          if (packets.getHeader().isLastPacketInBlock()) {
            return result.toByteArray();
          }
        }
      }
    }
    @Override
    public void close() throws IOException {
      sender.close();
    }
  }

  public HeldOrdinaryRead holdOrdinaryRead(ExtendedBlock block) throws IOException {
    return new HeldOrdinaryRead(block);
  }

  /** Read-only fixture location lookup; must not force or advance the move under test. */
  public Path retiredPairDirectory(ExtendedBlock block) throws IOException {
    try (var volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store != null && store.hasRetirement(block.getBlockId())) {
          var record = store.readRetirement(block.getBlockId());
          return new File(volume.getBaseURI()).toPath().resolve("current").resolve(pool)
              .resolve("current").resolve(DatacenterAsyncStorageLayout.ROOT).resolve("replicas")
              .resolve("retired")
              .resolve("blk_" + block.getBlockId() + "-" + record.getOperationId());
        }
      }
    }
    throw new IOException("No retired pair marker");
  }

  public boolean pendingPublication(ExtendedBlock block) throws IOException {
    try (var volumes = datanode.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        var store = datanode.openDatacenterAsyncReplicaStateStore(pool, volume);
        if (store != null && store.hasPendingPublication(block.getBlockId())) {
          return true;
        }
      }
    }
    return false;
  }

  public void openReadRange(ExtendedBlock block, long offset, long length) throws IOException {
    try (var sender = new BlockSender(block, offset, length, false, true, true,
        datanode, null, CachingStrategy.newDefaultStrategy())) {
      if (sender == null) {
        throw new AssertionError("Native range constructor returned no sender");
      }
    }
  }

  public void prepareBlockRelease(byte[] grant) throws IOException {
    controller.prepareBlockRelease(grant);
  }

  public void purgeBlockRelease(byte[] grant) throws IOException {
    controller.purgeBlockRelease(grant);
  }

  public byte[] readBlockRelease(String storage, ExtendedBlock block) throws IOException {
    return writerTransitionStore(storage).readBlockRelease(block.getBlockId());
  }

  public static AutoCloseable failBlockReleaseAt(String interruption) {
    var previous = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      String name = file.getFileName().toString();
      if ((name.endsWith(".release") || name.endsWith(".release-armed"))
          && phase.equals(interruption)) {
        throw new IOException("Injected block release interruption: " + interruption);
      }
    });
    return () -> DatacenterAsyncReplicaStateStore.setHookForTests(previous);
  }

  public byte[] repairPrefix(byte[] grant, ExtendedBlock block, boolean sync, String repairId)
      throws IOException {
    try (var client = new org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolTranslatorPB(
        registration(), datanode.getConf(), 5000, false)) {
      return client.repairDatacenterAsyncPrefix(block, grant, sync,
          org.apache.hadoop.util.Time.now() + 30000, 1, repairId);
    }
  }

  public byte[] prefixReceipt(byte[] grant, ExtendedBlock block, boolean sync, String boundary)
      throws IOException {
    return receipts.prefixReceipt(grant, block, sync,
        org.apache.hadoop.util.Time.now() + 30000, boundary);
  }

  public byte[] successorReceipt(byte[] grant, ExtendedBlock block) throws IOException {
    return controller.finalizedReceipt(grant, block, true,
        org.apache.hadoop.util.Time.now() + 30000);
  }

  public byte[] receipt(byte[] grant, ExtendedBlock block) throws IOException {
    return receipts.finalizedReceipt(grant, block, true,
        org.apache.hadoop.util.Time.now() + 30000);
  }
  @Override
  public void close() throws IOException {
    if (controller != null) {
      controller.close();
    } else {
      guard.close();
    }
  }
}
