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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncWriteRequest;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeReference;

/**
 * One admitted bounded block operation. Its counted guard/volume ownership outlives
 * BOTH receiver and responder;join timeout/cancellation is not proof of thread exit.
 * Grant expiry prevents NEW admission/receipts,not completion of this bounded IO.
 */
public final class DatacenterAsyncPacketWriteContext implements AutoCloseable {
  interface Hook {
    void beforeLocalWrite(String dn, long offset, int length) throws IOException;
  }
  private static volatile Hook hook = (dn, offset, length) -> { };
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }
  public void beforeLocalWrite(long offset, int length) throws IOException {
    requirePacketIo();
    if (length > 0) {
      hook.beforeLocalWrite(request.getReceiverUuid(), offset, length);
    }
    check();
  }

  interface ReleaseHook {
    void afterResourcesClosed(String receiver, long block) throws IOException;
  }
  private static volatile ReleaseHook releaseHook = (receiver, block) -> { };
  static ReleaseHook setReleaseHookForTests(ReleaseHook next) {
    ReleaseHook previous = releaseHook;
    releaseHook = java.util.Objects.requireNonNull(next);
    return previous;
  }

  private final DatacenterAsyncWriteRequest request;
  private final VerifiedAsyncProof admission;
  private final Runnable removeOwner;
  private final Object mutex = new Object();
  private final List<Closeable> abortables = new ArrayList<>();
  private final ReentrantLock io = new ReentrantLock();
  private DatacenterAsyncEpochGuard.Lease lease;
  private FsVolumeReference volume;
  private DatacenterAsyncReplicaStateStore store;
  private ReplicaInPipeline resumedReplica;
  private boolean resumedStreamsClaimed;
  private boolean resumedPacketIoEnabled;
  private int references = 1;
  private boolean ownerClosed;
  private boolean completed;
  private boolean drained;
  private IOException drainFailure;
  private boolean cancelled;
  private long received;
  private long lastSequence = -1;

  private DatacenterAsyncPacketWriteContext(DatacenterAsyncWriteRequest request,
      VerifiedAsyncProof admission, Closeable client, Runnable removeOwner) {
    this.request = request;
    this.admission = admission;
    this.removeOwner = removeOwner;
    this.received = request.getResumeOffset();
    abortables.add(client);
  }

  static DatacenterAsyncPacketWriteContext open(DataNode dn, DatacenterAsyncEpochGuard guard,
      String currentBoot, DatacenterAsyncWriteRequest request, Closeable client,
      Runnable removeOwner) throws IOException {
    if (request == null || client == null || removeOwner == null
        || !dn.getDatanodeUuid().equals(request.getReceiverUuid())
        || !dn.isDatacenterAsyncStorageActivated(request.getIntent().getCapacity().getBlockPoolId())
        || !dn.getFSDataset().supportsDatacenterAsyncStorageFormat()) {
      throw new IOException("No activated native async packet-writer context");
    }
    String pool = request.getIntent().getCapacity().getBlockPoolId();
    var grant = dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncProof(pool,
        request.getGrant(), request.isResume()
            ? DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT
            : DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT);
    if (!request.isResume()) {
      grant.requirePacketWriter(request.getIntent(), dn.getDatanodeUuid(),
          request.getWrite().getStorageId(), currentBoot);
    }
    dn.getBlockPoolTokenSecretManager().verifyDatacenterAsyncTransportToken(pool,
        PBHelperClient.convert(request.getWrite().getHeader().getBaseHeader().getToken()),
        request.getIntent().getCapacity(), request.getWrite().getStorageId());
    guard.requireOwner(pool, dn.getDatanodeUuid());
    DatacenterAsyncPacketWriteContext result = new DatacenterAsyncPacketWriteContext(request,
        grant, client, removeOwner);
    try {
      result.lease = guard.acquireMutation(grant.getClaims().getEpoch(), result::cancel);
      result.check();
      return result;
    } catch (IOException failure) {
      result.close();
      throw failure;
    }
  }

  public DatacenterAsyncWriteRequest getRequest() {
    return request;
  }
  public ExtendedBlock getCapacity() {
    return request.getIntent().getCapacity();
  }
  public boolean requiresSync() {
    return admission.getClaims().getSync();
  }
  byte[] admittedGrant() throws IOException {
    return admission.getEncodedProof();
  }

  /** Existing-operation check;never renews/extends its admission capability. */
  public void check() throws IOException {
    synchronized (mutex) {
      if (cancelled || references == 0 || lease == null) {
        throw new IOException("Native async block operation is no longer active");
      }
    }
    lease.check();
  }

  public IoLock lockIo() throws IOException {
    check();
    io.lock();
    try {
      check();
      return new IoLock();
    } catch (IOException failure) {
      io.unlock();
      throw failure;
    }
  }
  /** Bound only new snapshot capture; ordinary packet IO keeps its existing contract. */
  public IoLock lockIoForCapture(long deadline) throws IOException {
    check();
    long remaining = deadline - org.apache.hadoop.util.Time.now();
    try {
      if (remaining <= 0 || !io.tryLock(remaining, java.util.concurrent.TimeUnit.MILLISECONDS)) {
        throw new IOException("Prefix capture timed out waiting for writer IO");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("Prefix capture interrupted waiting for writer IO", interrupted);
    }
    try {
      check();
      if (org.apache.hadoop.util.Time.now() >= deadline) {
        throw new IOException("Prefix capture deadline expired after writer IO admission");
      }
      return new IoLock();
    } catch (IOException failure) {
      io.unlock();
      throw failure;
    }
  }

  public final class IoLock implements AutoCloseable {
    private boolean released;
    private IoLock() {
    }
    @Override
    public void close() {
      if (!released) {
        released = true;
        io.unlock();
      }
    }
  }

  public void attachLocalState(DatacenterAsyncReplicaStateStore local, FsVolumeReference held)
      throws IOException {
    try {
      check();
      synchronized (mutex) {
        if (store != null || volume != null || cancelled || references == 0) {
          throw new IOException("Async packet-writer local state already attached or cancelled");
        }
        store = local;
        volume = held;
      }
    } catch (IOException failure) {
      try {
        held.close();
      } catch (IOException closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  /** Establish the durable starting point before pinning the volume for this owner. */
  public void confirmResumeState(DatacenterAsyncReplicaStateStore local, String boot,
      byte[] binding) throws IOException {
    check();
    if (!request.isResume()) {
      throw new IOException("Fresh allocation cannot claim recovered writer state");
    }
    admission.requireWriterResume(request.getIntent(), request.getResumeOffset(),
        request.getReceiverUuid(), request.getWrite().getStorageId(), boot, binding);
    long block = getCapacity().getBlockId();
    local.commitWriterResume(block, boot, admission);
    check();
    local.initializeWriterProgress(block, boot, admission);
    check();
  }

  public void bindResumedReplica(ReplicaInPipeline replica) throws IOException {
    check();
    synchronized (mutex) {
      if (!request.isResume() || store == null || resumedReplica != null
          || cancelled || ownerClosed) {
        throw new IOException("Cannot bind the recovered RBW to this writer context");
      }
      resumedReplica = replica;
    }
  }

  /** Claim streams once for the exact replica pinned during admission. */
  public void claimResumedStreams(ReplicaInPipeline replica) throws IOException {
    check();
    synchronized (mutex) {
      if (!request.isResume() || resumedReplica != replica || resumedStreamsClaimed
          || cancelled || ownerClosed) {
        throw new IOException("Recovered writer does not own this unopened RBW");
      }
      resumedStreamsClaimed = true;
    }
  }

  public DatacenterAsyncReplicaState checkpointLocalState() throws IOException {
    check();
    if (!request.isResume()) {
      return currentLocalState();
    }
    synchronized (mutex) {
      if (store == null || !resumedStreamsClaimed || ownerClosed || cancelled) {
        throw new IOException("Recovered writer must own its streams before a checkpoint");
      }
    }
    return store.readWriterProgress(getCapacity().getBlockId());
  }

  void enableResumedPacketIo() throws IOException {
    check();
    synchronized (mutex) {
      if (!request.isResume() || ownerClosed || cancelled || resumedPacketIoEnabled) {
        throw new IOException("Cannot enable packet I/O for this recovered writer");
      }
      resumedPacketIoEnabled = true;
    }
  }

  private void requirePacketIo() throws IOException {
    check();
    synchronized (mutex) {
      if (request.isResume() && (!resumedPacketIoEnabled || !resumedStreamsClaimed)) {
        throw new IOException("Recovered packet writer must own its native streams");
      }
    }
  }

  public void persistInitialState() throws IOException {
    requirePacketIo();
    if (store == null) {
      throw new IOException("No native local metadata attached for allocation");
    }
    store.write(initialState());
    check();
  }

  private DatacenterAsyncReplicaState initialState() throws IOException {
    check();
    return DatacenterAsyncReplicaState.allocated(admission,
        new DatacenterAsyncProof.Target(request.getReceiverUuid(),
            request.getWrite().getStorageId()),
        request.getIntent().getChecksum());
  }

  public void addAbortable(Closeable value) throws IOException {
    synchronized (mutex) {
      if (!cancelled && references > 0) {
        abortables.add(value);
        return;
      }
    }
    value.close();
    throw new IOException("Async packet operation cancelled before socket attachment");
  }

  void cancel() throws IOException {
    List<Closeable> close;
    synchronized (mutex) {
      cancelled = true;
      close = new ArrayList<>(abortables);
    }
    IOException failure = null;
    for (Closeable value : close) {
      try {
        value.close();
      } catch (IOException problem) {
        if (failure == null) {
          failure = problem;
        } else {
          failure.addSuppressed(problem);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  /** Call before starting a responder;release in its REAL run finally,not after join timeout. */
  Reference retain() throws IOException {
    check();
    synchronized (mutex) {
      if (ownerClosed || cancelled || references == 0) {
        throw new IOException("Async block owner is closing");
      }
      references++;
      return new Reference();
    }
  }
  final class Reference implements AutoCloseable {
    private boolean released;
    @Override
    public void close() throws IOException {
      synchronized (mutex) {
        if (released) {
          return;
        }
        released = true;
      }
      release();
    }
  }

  public void beforePacket(long offset, int length, long sequence, boolean last)
      throws IOException {
    requirePacketIo();
    if (!io.isHeldByCurrentThread()) {
      throw new IOException("Async packet mutation requires its exclusive IO lock");
    }
    if (sequence == -1 && length == 0 && !last) {
      return; // Native heartbeat;not data admission or a barrier.
    }
    long chunkStart = received - received % request.getIntent().getChecksum().getBytesPerChecksum();
    // Native hflush may resend the existing partial checksum chunk. BlockReceiver
    // retains those bytes and only appends the suffix; never permit older rewinds.
    boolean partialResend = !last && offset == chunkStart && offset < received
        && length >= received - offset;
    if ((offset != received && !partialResend) || length < 0 || offset < 0
        || offset > getCapacity().getNumBytes() - length
        || sequence <= lastSequence || (last && length != 0)) {
      throw new IOException("Async writer refuses old rewind,overflow or wrong packet sequence");
    }
  }
  public void afterPacket(long offset, int length, long sequence) throws IOException {
    requirePacketIo();
    if (!io.isHeldByCurrentThread()) {
      throw new IOException("Packet completion requires exclusive native IO ownership");
    }
    if (sequence >= 0) {
      received = offset + length;
      lastSequence = sequence;
    }
  }

  public DatacenterAsyncReplicaState currentLocalState() throws IOException {
    requirePacketIo();
    if (store == null) {
      throw new IOException("Native async local state is not attached");
    }
    return store.read(getCapacity().getBlockId());
  }

  public void confirmResumedSeal(long length, byte[] hash) throws IOException {
    check();
    if (!request.isResume() || !io.isHeldByCurrentThread() || length <= 0 || length != received) {
      throw new IOException("Successor seal requires the admitted writer and exact received cut");
    }
    checkpointLocalState();
    store.sealWriterProgress(getCapacity().getBlockId(), length, hash,
        request.getIntent().getAttemptId());
    check();
  }

  public void confirmFinalized(long length, byte[] hash, boolean synced) throws IOException {
    requirePacketIo();
    if (!io.isHeldByCurrentThread() || store == null || length != received || length <= 0) {
      throw new IOException("Unbound native async finalization");
    }
    var before = store.read(getCapacity().getBlockId());
    var after = before.finishAdmitted(this, length, hash, synced,
        request.getIntent().getAttemptId());
    check();
    store.write(after);
    check();
  }

  public void confirmInspectedPrefix(VerifiedAsyncProof grant, long length, byte[] hash,
      boolean synced, String boundary) throws IOException {
    check();
    if (!io.isHeldByCurrentThread() || store == null || length > received) {
      throw new IOException("Prefix checkpoint requires native writer IO ownership");
    }
    if (request.isResume()) {
      checkpointLocalState();
      var intent = request.getIntent();
      if (grant.getClaims().getPurpose()
          != DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT
          || grant.getClaims().getEpoch() != intent.getAuthorityEpoch()
          || ((requiresSync() || grant.getClaims().getSync()) && !synced)) {
        throw new IOException("Invalid successor checkpoint authority or sync status");
      }
      grant.requirePipelineIntent(intent);
      store.checkpointWriterProgress(getCapacity().getBlockId(), length, hash, synced, boundary);
      check();
      return;
    }
    var before = currentLocalState();
    var after = before.confirmInspection(grant, length, hash, synced, boundary);
    check();
    store.write(after);
    check();
  }

  void complete() throws IOException {
    requirePacketIo();
    synchronized (mutex) {
      completed = true;
    }
  }
  int referenceCountForTests() {
    synchronized (mutex) {
      return references;
    }
  }

  void requireDrainedWriter() throws IOException {
    synchronized (mutex) {
      if (!drained || drainFailure != null) {
        throw new IOException("Writer resource lifetime has not drained cleanly", drainFailure);
      }
    }
  }

  /** Cancellation requests exit; only the final reference/resource release proves drain. */
  void cancelAndAwaitDrain(long waitMillis) throws IOException {
    if (waitMillis <= 0 || waitMillis > 30000) {
      throw new IOException("Invalid local writer drain wait budget");
    }
    long start = org.apache.hadoop.util.Time.monotonicNow();
    cancel(); // Never close/release the receiver owner's reference on its behalf.
    synchronized (mutex) {
      while (!drained) {
        if (Thread.currentThread().isInterrupted()) {
          throw new java.io.InterruptedIOException("Local writer drain interrupted");
        }
        long remaining = waitMillis - (org.apache.hadoop.util.Time.monotonicNow() - start);
        if (remaining <= 0) {
          throw new IOException("Local async writer has not drained; attempt remains frozen");
        }
        try {
          mutex.wait(remaining);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          var failure = new java.io.InterruptedIOException("Local writer drain interrupted");
          failure.initCause(interrupted);
          throw failure;
        }
      }
      if (drainFailure != null) {
        throw new IOException("Local writer resource release failed; attempt remains frozen",
            drainFailure);
      }
    }
  }

  private void release() throws IOException {
    FsVolumeReference held;
    synchronized (mutex) {
      references--;
      if (references > 0) {
        return;
      }
      held = volume;
    }
    IOException failure = null;
    try {
      try {
        if (held != null) {
          held.close();
        }
      } finally {
        if (lease != null) {
          lease.close();
        }
      }
      releaseHook.afterResourcesClosed(request.getReceiverUuid(), getCapacity().getBlockId());
    } catch (IOException | RuntimeException | Error problem) {
      failure = problem instanceof IOException ? (IOException) problem
          : new IOException("Unexpected writer resource release failure", problem);
      throw problem;
    } finally {
      synchronized (mutex) {
        drainFailure = failure;
        drained = true;
        mutex.notifyAll();
      }
      // Map removal must follow resource release/drain publication. Otherwise a freeze
      // could observe no writer while its last volume/epoch lease is still being closed.
      if (failure == null) {
        removeOwner.run();
      } // Failed cleanup stays discoverable; absence must not erase a failed drain outcome.
    }
  }
  @Override
  public void close() throws IOException {
    boolean abort;
    synchronized (mutex) {
      if (ownerClosed) {
        return;
      }
      ownerClosed = true;
      abort = !completed;
    }
    try {
      if (abort) {
        cancel();
      }
    } finally {
      release();
    }
  }
}
