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
package org.apache.hadoop.hdfs;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.protocol.DatacenterAsyncWriterRefreshException;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncPrefixRequest;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest;
import org.apache.hadoop.hdfs.protocol.datatransfer.DataTransferProtoUtil;
import org.apache.hadoop.hdfs.protocol.datatransfer.Sender;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BaseHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.ClientOperationHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAllocation;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncCheckpointAuthority;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.util.DataChecksum;

/** Bound pipeline lifecycle shared by the ordinary output stream and streamer. */
final class DatacenterAsyncWriteSession {
  static final String CLIENT_ENABLED = DatacenterConfigKeys.CLIENT_ASYNC_ENABLED;
  private final DFSClient client;
  private final String src;
  private final long fileId;
  private final HdfsFileStatus status;
  private final DataChecksum checksum;
  private LocatedBlock initial;
  private DatacenterAsyncPipelineIntent intent;
  private byte[] grant;
  private ExtendedBlock recoveryOrigin;
  private boolean repeatedRecovery;
  private DatacenterAsyncWriteRequest resumeHeader;
  private boolean started;
  private final ArrayList<PendingSync> pendingSync = new ArrayList<>();

  private static final class PendingSync {
    private final ExtendedBlock block;
    private final LocatedBlock targets;
    private final DatacenterAsyncPipelineIntent intent;
    private final String boundary;
    private PendingSync(ExtendedBlock block, LocatedBlock targets,
        DatacenterAsyncPipelineIntent intent, String boundary) {
      this.block = new ExtendedBlock(block);
      this.targets = targets;
      this.intent = intent;
      this.boundary = boundary;
    }
  }
  private ExtendedBlock sealedVersion;
  private long durablePrefix;
  private boolean ending;
  private boolean sealed;
  private boolean fullySynced;
  private IOException failure;

  DatacenterAsyncWriteSession(DFSClient client, String src, HdfsFileStatus stat,
      DataChecksum checksum) throws IOException {
    if (!client.getConfiguration().getBoolean(CLIENT_ENABLED, false)) {
      throw new IOException("Async output requires explicit client opt-in");
    }
    if (src == null || stat == null || checksum == null || stat.getFileId() <= 0
        || stat.getErasureCodingPolicy() != null || stat.getFileEncryptionInfo() != null) {
      throw new IOException("Async output requires a born-v2 replicated unencrypted file");
    }
    this.client = client;
    this.src = src;
    this.fileId = stat.getFileId();
    this.status = stat;
    this.checksum = checksum;
  }

  DatacenterAsyncWriteSession(DFSClient client, String src, HdfsFileStatus stat,
      DataChecksum checksum, LocatedBlock allocation, byte[] encodedIntent, byte[] writeGrant)
      throws IOException {
    this(client, src, stat, checksum);
    if (allocation == null || writeGrant == null || allocation.isStriped()) {
      throw new IOException("Missing native async pipeline admission");
    }
    install(allocation, encodedIntent, writeGrant);
  }

  private void install(LocatedBlock allocation, byte[] encodedIntent, byte[] writeGrant)
      throws IOException {
    var proposed = DatacenterAsyncPipelineIntent.fromBytes(encodedIntent);
    var capacity = proposed.getCapacity();
    var version = allocation.getBlock();
    var nodes = allocation.getLocations();
    var ids = allocation.getStorageIDs();
    var types = allocation.getStorageTypes();
    if (fileId != proposed.getFileId() || status.getBlockSize() != capacity.getNumBytes()
        || status.getReplication() != proposed.getReplication()
        || !capacity.equals(version) || version.getNumBytes() != 0
        || !Arrays.equals(checksum.getHeader(), proposed.getChecksum().getHeader())
        || nodes.length != proposed.getMembers().size() || ids == null || types == null
        || ids.length != nodes.length || types.length != nodes.length) {
      throw new IOException("Async output changes its exact native allocation/checksum");
    }
    for (int i = 0; i < nodes.length; i++) {
      var member = proposed.getMembers().get(i);
      if (!member.getDatanodeUuid().equals(nodes[i].getDatanodeUuid())
          || !member.getStorageId().equals(ids[i])) {
        throw new IOException("Async output changes ordered pipeline targets");
      }
    }
    initial = new LocatedBlock(new ExtendedBlock(version), nodes.clone(), ids.clone(),
        types.clone(), allocation.getStartOffset(), false, null);
    initial.setBlockToken(allocation.getBlockToken());
    intent = proposed;
    grant = writeGrant.clone();
    recoveryOrigin = null;
    repeatedRecovery = false;
    resumeHeader = null;
    durablePrefix = 0;
    ending = false;
    sealed = false;
    fullySynced = false;
  }

  synchronized LocatedBlock nextBlock(ExtendedBlock previous) throws IOException {
    checkFailure();
    if (!started && previous == null) {
      if (initial == null) {
        var allocation = DatacenterAsyncAllocation.fromBytes(retryPendingSync(() -> client.namenode
            .allocateDatacenterAsyncBlock(src, fileId, client.clientName, null, checksum),
            30000, RETRY_CLOCK));
        if (allocation.getLocatedBlock().getStartOffset() != 0) {
          throw new IOException("First async block changes the zero file offset");
        }
        install(allocation.getLocatedBlock(), allocation.getIntent().toBytes(),
            allocation.getGrant());
      }
      started = true;
      return initial;
    }
    if (!sealed || previous == null || !previous.equals(sealedVersion)
        || previous.getNumBytes() != sealedVersion.getNumBytes()) {
      throw new IOException("Async stream needs its exact committed predecessor before allocation");
    }
    long expectedOffset;
    try {
      expectedOffset = Math.addExact(initial.getStartOffset(), previous.getNumBytes());
    } catch (ArithmeticException overflow) {
      throw new IOException("Async file offset overflow", overflow);
    }
    var predecessor = new ExtendedBlock(previous);
    var allocation = DatacenterAsyncAllocation.fromBytes(retryPendingSync(() -> client.namenode
        .allocateDatacenterAsyncBlock(src, fileId, client.clientName, predecessor, checksum),
        30000, RETRY_CLOCK));
    if (allocation.getLocatedBlock().getStartOffset() != expectedOffset) {
      throw new IOException("Async successor changes the committed file offset");
    }
    install(allocation.getLocatedBlock(), allocation.getIntent().toBytes(), allocation.getGrant());
    return initial;
  }

  synchronized boolean canRecover(ExtendedBlock block) {
    return failure == null && initial != null && block != null && block.getNumBytes() >= 0
        && !repeatedRecovery && !ending && !sealed;
  }

  synchronized LocatedBlock recover(ExtendedBlock source, long sent) throws IOException {
    checkFailure();
    if (!canRecover(source) || !source.equals(initial.getBlock())
        || source.getGenerationStamp() != initial.getBlock().getGenerationStamp()) {
      throw new IOException("Async pipeline cannot recover this writer state");
    }
    DFSClientFaultInjector.get().beforeDatacenterAsyncWriterRecovery();
    var rpc = client.namenode;
    String operation = UUID.randomUUID().toString();
    String attempt = UUID.randomUUID().toString();
    String holder = client.clientName;
    long acknowledged = source.getNumBytes();
    byte[] encoded = retryPendingSync(() -> {
      rpc.beginDatacenterAsyncWriterRecovery(src, fileId, holder, source, operation,
          acknowledged, Math.max(acknowledged, sent));
      rpc.freezeDatacenterAsyncWriterPipeline(src, fileId, holder, source, operation);
      rpc.prepareDatacenterAsyncWriterSuccessor(src, fileId, holder, source, operation, attempt);
      rpc.prepareDatacenterAsyncWriterTarget(src, fileId, holder, source, operation, attempt);
      rpc.adoptDatacenterAsyncWriterTarget(src, fileId, holder, source, operation, attempt);
      rpc.migrateDatacenterAsyncWriter(src, fileId, holder, source, operation, attempt);
      return rpc.publishDatacenterAsyncWriter(src, fileId, holder, source, operation, attempt);
    }, 30000, RETRY_CLOCK, true);
    DatacenterAsyncWriteRequest request;
    try (var in = new DataInputStream(new ByteArrayInputStream(encoded))) {
      request = DatacenterAsyncWriteRequest.readDelimitedFrom(in);
      if (in.read() != -1) {
        throw new IOException("Unexpected trailing writer resume data");
      }
    }
    return installRecovered(source, acknowledged, attempt, request);
  }

  private LocatedBlock installRecovered(ExtendedBlock source, long cut, String attempt,
      DatacenterAsyncWriteRequest request) throws IOException {
    var proposed = request.getIntent();
    var capacity = proposed.getCapacity();
    var header = request.getWrite().getHeader();
    var version = PBHelperClient.convert(header.getBaseHeader().getBlock());
    var original = intent.getMembers();
    var members = proposed.getMembers();
    if (!request.isResume() || request.getResumeOffset() != cut
        || !header.getClientName().equals(client.clientName)
        || proposed.getFileId() != fileId || !proposed.getAttemptId().equals(attempt)
        || !proposed.getStreamId().equals(intent.getStreamId())
        || !Arrays.equals(proposed.getContractDigest(), intent.getContractDigest())
        || !Arrays.equals(checksum.getHeader(), proposed.getChecksum().getHeader())
        || !version.getBlockPoolId().equals(source.getBlockPoolId())
        || version.getBlockId() != source.getBlockId()
        || version.getGenerationStamp() <= source.getGenerationStamp()
        || capacity.getNumBytes() != status.getBlockSize()
        || proposed.getReplication() != status.getReplication()
        || original.size() != members.size()
        || !members.get(0).getDatanodeUuid().equals(request.getReceiverUuid())) {
      throw new IOException("Async resume changes its exact writer identity or cut");
    }
    var nodes = new DatanodeInfo[members.size()];
    var ids = new String[members.size()];
    var types = new StorageType[members.size()];
    int retained = -1;
    var write = request.getWrite();
    for (int i = 0; i < members.size(); i++) {
      var member = members.get(i);
      int index = originalMemberIndex(member.getDatanodeUuid());
      if (index >= 0) {
        var before = original.get(index);
        if (index <= retained || !member.getStorageId().equals(before.getStorageId())
            || !member.getRack().equals(before.getRack())
            || !member.getDatacenter().equals(before.getDatacenter())) {
          throw new IOException("Async resume changes a retained writer member");
        }
        retained = index;
      } else if (i == 0 || i != members.size() - 1
          || !member.getDatacenter().equals(original.get(0).getDatacenter())) {
        throw new IOException("Async resume permits one trailing replacement in the writer DC");
      }
      ids[i] = member.getStorageId();
      // The first DN isn't present in the downstream header. It must be a survivor.
      nodes[i] = i == 0 ? initial.getLocations()[index]
          : PBHelperClient.convert(write.getTargets(i - 1));
      types[i] = PBHelperClient.convertStorageType(i == 0 ? write.getStorageType()
          : write.getTargetStorageTypes(i - 1));
    }
    var recovered = new LocatedBlock(version, nodes, ids, types,
        initial.getStartOffset(), false, null);
    recovered.setBlockToken(PBHelperClient.convert(header.getBaseHeader().getToken()));
    initial = recovered;
    intent = proposed;
    repeatedRecovery = recoveryOrigin != null;
    recoveryOrigin = new ExtendedBlock(source);
    resumeHeader = request;
    return recovered;
  }

  private int originalMemberIndex(String uuid) {
    var members = intent.getMembers();
    for (int i = 0; i < members.size(); i++) {
      if (uuid.equals(members.get(i).getDatanodeUuid())) {
        return i;
      }
    }
    return -1;
  }

  void writeHeader(DataOutputStream out) throws IOException {
    new Sender(out).writeDatacenterAsyncBlock(buildWriteHeader());
  }

  private synchronized DatacenterAsyncWriteRequest buildWriteHeader() throws IOException {
    if (resumeHeader != null) {
      return resumeHeader;
    }
    var base = BaseHeaderProto.newBuilder().setBlock(PBHelperClient.convert(initial.getBlock()))
        .setToken(PBHelperClient.convert(initial.getBlockToken()));
    var header = ClientOperationHeaderProto.newBuilder().setBaseHeader(base)
        .setClientName(client.clientName);
    var body = OpWriteBlockProto.newBuilder().setHeader(header)
        .setStage(OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_CREATE)
        .setPipelineSize(intent.getMembers().size()).setMinBytesRcvd(0).setMaxBytesRcvd(0)
        .setLatestGenerationStamp(0)
        .setRequestedChecksum(DataTransferProtoUtil.toProto(intent.getChecksum()))
        .setStorageType(PBHelperClient.convertStorageType(initial.getStorageTypes()[0]))
        .setStorageId(initial.getStorageIDs()[0]);
    for (int i = 1; i < initial.getLocations().length; i++) {
      body.addTargets(PBHelperClient.convertDatanodeInfo(initial.getLocations()[i]))
          .addTargetStorageIds(initial.getStorageIDs()[i])
          .addTargetStorageTypes(PBHelperClient.convertStorageType(initial.getStorageTypes()[i]));
    }
    return DatacenterAsyncWriteRequest.create(
        body.build(), intent, grant, initial.getLocations()[0].getDatanodeUuid());
  }

  synchronized void beginEnd() throws IOException {
    checkFailure();
    ending = true;
  }

  synchronized void fail(IOException problem) {
    if (failure == null) {
      failure = problem;
    }
    notifyAll();
  }

  synchronized void streamerClosed() {
    if (!sealed) {
      fail(new IOException("Async streamer stopped before namespace seal completed"));
    }
  }

  synchronized void seal(ExtendedBlock block) throws IOException {
    try {
      checkFailure();
      if (resumeHeader != null) {
        sealRecovered(block);
        durablePrefix = block.getNumBytes();
        fullySynced = true;
      } else {
        String boundary = commit(block, false, true);
        fullySynced = durablePrefix == block.getNumBytes();
        if (!fullySynced) {
          pendingSync.add(new PendingSync(block, initial, intent, boundary));
        }
      }
      sealedVersion = new ExtendedBlock(block);
      sealed = true;
    } catch (IOException problem) {
      fail(problem);
      throw problem;
    } finally {
      notifyAll();
    }
  }

  private void sealRecovered(ExtendedBlock block) throws IOException {
    String boundary = UUID.randomUUID().toString();
    var authority = DatacenterAsyncCheckpointAuthority.fromBytes(retryPendingSync(
        () -> client.namenode.getDatacenterAsyncCheckpointAuthority(src, fileId,
            client.clientName, block, true), 30000, RETRY_CLOCK));
    if (!Arrays.equals(intent.toBytes(), authority.getIntent().toBytes())) {
      throw new IOException("Finalization authority changes the recovered pipeline");
    }
    var receipts = new ArrayList<byte[]>();
    var nodes = initial.getLocations();
    for (int i = 0; i < nodes.length; i++) {
      var node = nodes[i];
      var request = DatacenterAsyncPrefixRequest.inspectFinalizedSuccessor(block,
          authority.getTransport(), authority.getGrant(), node.getDatanodeUuid(),
          initial.getStorageIDs()[i]);
      receipts.add(client.checkpointDatacenterAsyncPrefix(node, request));
    }
    retryPendingSync(() -> {
      client.namenode.commitDatacenterAsyncWriterSuccessorSeal(src, fileId, client.clientName,
          recoveryOrigin, block, boundary, receipts);
      return null;
    }, 30000, RETRY_CLOCK);
  }

  synchronized void checkpoint(ExtendedBlock block, boolean sync) throws IOException {
    awaitEnd();
    checkFailure();
    if (sync) {
      syncSealedBlocks();
    }
    if (block != null && !block.equals(initial.getBlock())) {
      if (sealedVersion != null && block.equals(sealedVersion)
          && block.getNumBytes() == sealedVersion.getNumBytes()) {
        // The concurrent producer moved on; this earlier boundary already has a QJM seal.
        return;
      }
      throw new IOException("Async checkpoint changes the current stream block");
    }
    if (sealed) {
      if (sync && !fullySynced) {
        throw new IOException("Sync of an already sealed async block requires aware recovery");
      }
      return;
    }
    if (block != null && block.getNumBytes() > 0) {
      commit(new ExtendedBlock(block), sync, false);
    }
  }

  synchronized void complete(ExtendedBlock block) throws IOException {
    if (!started && initial == null && block == null) {
      checkFailure();
      if (!retryPendingSync(() -> client.namenode.completeDatacenterAsyncFile(
          src, fileId, client.clientName, null), 30000, RETRY_CLOCK)) {
        throw new IOException("Empty async file namespace completion refused");
      }
      sealed = true;
      return;
    }
    awaitEnd();
    checkFailure();
    if (!sealed || block == null) {
      throw new IOException("Async close requires a sealed nonempty reserved block");
    }
    var last = new ExtendedBlock(block);
    if (!retryPendingSync(() -> client.namenode.completeDatacenterAsyncFile(
        src, fileId, client.clientName, last), 30000, RETRY_CLOCK)) {
      throw new IOException("Async namespace did not complete the exact file");
    }
  }

  private void awaitEnd() throws IOException {
    while (ending && !sealed && failure == null) {
      try {
        wait();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted waiting for async namespace seal");
      }
    }
  }

  private void checkFailure() throws IOException {
    if (failure != null) {
      throw failure;
    }
  }

  private void syncSealedBlocks() throws IOException {
    var iterator = pendingSync.iterator();
    while (iterator.hasNext()) {
      var pending = iterator.next();
      commit(pending.block, true, true, pending.intent, pending.targets, pending.boundary);
      if (sealed && pending.block.equals(sealedVersion)) {
        fullySynced = true;
        durablePrefix = pending.block.getNumBytes();
      }
      iterator.remove();
    }
  }

  private String commit(ExtendedBlock block, boolean sync, boolean finalized) throws IOException {
    String boundary = UUID.randomUUID().toString();
    commit(block, sync, finalized, intent, initial, boundary);
    if (sync) {
      durablePrefix = Math.max(durablePrefix, block.getNumBytes());
    }
    return boundary;
  }

  @FunctionalInterface
  interface PendingSyncCall<T> {
    T run() throws IOException;
  }
  interface RetryClock {
    long now();
    void sleep(long millis) throws InterruptedException;
  }
  private static final RetryClock RETRY_CLOCK = new RetryClock() {
    public long now() {
      return org.apache.hadoop.util.Time.monotonicNow();
    }
    public void sleep(long millis) throws InterruptedException {
      Thread.sleep(millis);
    }
  };

  static <T> T retryPendingSync(PendingSyncCall<T> call, long timeout, RetryClock clock)
      throws IOException {
    return retryPendingSync(call, timeout, clock, false);
  }

  private static <T> T retryPendingSync(PendingSyncCall<T> call, long timeout, RetryClock clock,
      boolean retryWriterAuthority) throws IOException {
    if (timeout <= 0) {
      throw new IllegalArgumentException("Pending-sync retry requires a positive wait budget");
    }
    long start = clock.now();
    long pause = 10;
    IOException pending = null;
    while (true) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedIOException("Async metadata retry interrupted");
      }
      if (pending != null && clock.now() - start >= timeout) {
        throw pending;
      }
      try {
        return call.run();
      } catch (IOException unavailable) {
        IOException cause = unavailable instanceof org.apache.hadoop.ipc.RemoteException
            ? ((org.apache.hadoop.ipc.RemoteException) unavailable).unwrapRemoteException(
                org.apache.hadoop.ipc.RetriableException.class,
                DatacenterAsyncWriterRefreshException.class)
            : unavailable;
        boolean retry = cause instanceof org.apache.hadoop.ipc.RetriableException
            || (retryWriterAuthority && cause instanceof DatacenterAsyncWriterRefreshException);
        if (!retry) {
          throw unavailable;
        }
        pending = unavailable;
        long remaining = timeout - (clock.now() - start);
        if (remaining <= 0) {
          throw pending;
        }
        try {
          clock.sleep(Math.min(pause, remaining));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          var failure = new InterruptedIOException("Async metadata retry interrupted");
          failure.initCause(interrupted);
          throw failure;
        }
        pause = Math.min(200, pause * 2);
      }
    }
  }

  private void commit(ExtendedBlock block, boolean sync, boolean finalized,
      DatacenterAsyncPipelineIntent expectedIntent, LocatedBlock targets, String boundary)
      throws IOException {
    long waitingSince = org.apache.hadoop.util.Time.monotonicNow();
    var authority = DatacenterAsyncCheckpointAuthority.fromBytes(retryPendingSync(
        () -> client.namenode.getDatacenterAsyncCheckpointAuthority(src, fileId,
            client.clientName, block, sync), 30000, RETRY_CLOCK));
    if (!Arrays.equals(expectedIntent.toBytes(), authority.getIntent().toBytes())) {
      throw new IOException("Checkpoint authority changes the output stream pipeline intent");
    }
    var receipts = new ArrayList<byte[]>();
    for (int i = 0; i < targets.getLocations().length; i++) {
      var node = targets.getLocations()[i];
      var request = DatacenterAsyncPrefixRequest.create(block, authority.getTransport(),
          authority.getGrant(), node.getDatanodeUuid(), targets.getStorageIDs()[i], sync, boundary);
      receipts.add(client.checkpointDatacenterAsyncPrefix(node, request));
    }
    long remaining = Math.max(1,
        30000 - (org.apache.hadoop.util.Time.monotonicNow() - waitingSince));
    retryPendingSync(() -> {
      if (finalized) {
        client.namenode.commitDatacenterAsyncSeal(src, fileId, client.clientName, block, boundary,
            sync, receipts);
      } else {
        client.namenode.commitDatacenterAsyncPrefix(src, fileId, client.clientName, block, boundary,
            sync, receipts);
      }
      return null; // Reuse the same boundary and receipts; no new durability claim on retry.
    }, remaining, RETRY_CLOCK);
  }
}
