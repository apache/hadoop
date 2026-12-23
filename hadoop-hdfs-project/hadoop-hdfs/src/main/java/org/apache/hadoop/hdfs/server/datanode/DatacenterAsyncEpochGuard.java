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

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncAuthority;

/**
 * Local persistent epoch floor and mutation drain, NOT an authority authenticator.
 * Not wired to native mutations yet. Bootstrap/install must come from an authenticated
 * NN with fresh quorum authority, never a client-supplied epoch/token alone.
 */
final class DatacenterAsyncEpochGuard implements AutoCloseable {
  /** Nonblocking, idempotent native IO abort; invoking it is NOT proof of drain. */
  interface Cancellation {
    void cancel() throws IOException;
  }
  interface Hook {
    void at(Path root, String phase) throws IOException;
  }
  private static volatile Hook hook = (root, phase) -> { };
  private static final int MAGIC = 0x44434531;
  private static final int MAX_BYTES = 1024;
  private static final Set<Path> JVM_OWNED = new HashSet<>();
  private final List<Path> roots;
  private final String pool;
  private final String datanode;
  private String generation;
  private String pendingChallenge = UUID.randomUUID().toString();
  private final List<FileChannel> channels = new ArrayList<>();
  private final List<FileLock> locks = new ArrayList<>();
  private final ReentrantLock installer = new ReentrantLock();
  private final Object mutex = new Object();
  private long epoch;
  private int mutations;
  private CountDownLatch mutationDrain;
  private final Set<Lease> liveLeases = new HashSet<>();
  private boolean closed;
  private boolean resourcesClosed;
  private boolean ownsRoots;
  private State state = State.STARTUP;

  private enum State { STARTUP, FENCING, OPEN, FAILED, CLOSED }

  @org.apache.hadoop.classification.VisibleForTesting
  static Hook setHookForTests(Hook next) {
    Hook old = hook;
    hook = java.util.Objects.requireNonNull(next);
    return old;
  }

  static DatacenterAsyncEpochGuard create(List<Path> roots, String pool, String datanode,
      long initialEpoch) throws IOException {
    return new DatacenterAsyncEpochGuard(roots, pool, datanode, initialEpoch, true);
  }

  static DatacenterAsyncEpochGuard open(List<Path> roots, String pool, String datanode)
      throws IOException {
    return new DatacenterAsyncEpochGuard(roots, pool, datanode, 0, false);
  }

  private DatacenterAsyncEpochGuard(List<Path> supplied, String pool, String datanode,
      long initialEpoch, boolean create) throws IOException {
    text(pool);
    text(datanode);
    if (supplied == null || supplied.isEmpty() || supplied.size() > 256
        || (create && initialEpoch <= 0)) {
      throw new IOException("Invalid async epoch guard roots/epoch");
    }
    this.pool = pool;
    this.datanode = datanode;
    this.roots = new ArrayList<>();
    Set<Path> unique = new HashSet<>();
    for (Path input : supplied) {
      if (input == null || input.getFileName() == null || input.getParent() == null) {
        throw new IOException("Invalid async guard path");
      }
      Path path = requireParent(input.toAbsolutePath()).toRealPath().resolve(input.getFileName());
      if (!unique.add(path) || Files.isSymbolicLink(path)) {
        throw new IOException("Duplicate/symlink async guard root");
      }
      roots.add(path);
    }
    if (create) {
      for (Path root : roots) {
        if (Files.exists(root, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Async guard activation cannot overwrite existing state");
        }
      }
      generation = UUID.randomUUID().toString();
    }
    // Do not even open a second FD for a JVM-owned lock file: closing it can
    // release POSIX process locks established through the original FD.
    synchronized (JVM_OWNED) {
      if (roots.stream().anyMatch(JVM_OWNED::contains)) {
        throw new IOException("Async guard root already belongs to this JVM");
      }
      JVM_OWNED.addAll(roots);
      ownsRoots = true;
    }
    try {
      for (Path root : roots) {
        if (create) {
          Files.createDirectory(root, PosixFilePermissions.asFileAttribute(
              PosixFilePermissions.fromString("rwx------")));
          forceDirectory(requireParent(root));
        } else if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Missing async epoch guard root");
        }
        FileChannel channel = FileChannel.open(root.resolve("lock"), create
            ? new java.nio.file.OpenOption[]{StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS}
            : new java.nio.file.OpenOption[]{StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS});
        channels.add(channel);
        FileLock lock = channel.tryLock();
        if (lock == null) {
          throw new IOException("Async guard root is owned by another process");
        }
        locks.add(lock);
        if (create) {
          write(root, "identity", encode(1, 0));
          write(root, "epoch", encode(2, initialEpoch));
          epoch = initialEpoch;
        } else {
          read(root.resolve("identity"), 1);
          epoch = Math.max(epoch, read(root.resolve("epoch"), 2));
        }
      }
      // Even a valid on-disk floor starts CLOSED to mutations after every restart.
      // A fresh service-authenticated NN bootstrap must explicitly open it.
    } catch (IOException | RuntimeException failure) {
      try {
        releaseResources();
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw new IOException("Cannot activate/load async epoch guard", failure);
    }
  }

  void requireOwner(String expectedPool, String expectedDatanode) throws IOException {
    if (!pool.equals(expectedPool) || !datanode.equals(expectedDatanode)) {
      throw new IOException("Async epoch guard belongs to another pool/DataNode");
    }
  }

  /** Ownership witness only; caller also needs an active counted lease and native scope. */
  void requireOwnedRoot(Path root) throws IOException {
    Path expected = requireParent(root.toAbsolutePath()).toRealPath().resolve(root.getFileName());
    if (resourcesClosed || !roots.contains(expected) || locks.size() != roots.size()
        || locks.stream().anyMatch(lock -> !lock.isValid())) {
      throw new IOException("Async guard does not own this exact protected storage root");
    }
  }

  String getActivationGeneration() {
    return generation;
  }

  long getEpoch() {
    synchronized (mutex) {
      return epoch;
    }
  }

  String getBootstrapChallenge() {
    synchronized (mutex) {
      return pendingChallenge;
    }
  }

  private interface AuthorityCheck {
    void check() throws IOException;
  }

  void installVerifiedAuthority(VerifiedAsyncAuthority proof, long timeoutMs) throws IOException {
    if (proof == null) {
      throw new IOException("Missing verified native authority witness");
    }
    install(proof.getEpoch(), timeoutMs,
        () -> proof.requireScope(pool, datanode, pendingChallenge), true);
  }

  @org.apache.hadoop.classification.VisibleForTesting
  void installAuthority(long nextEpoch, long timeoutMs) throws IOException {
    install(nextEpoch, timeoutMs, () -> { }, false);
  }

  private void install(long nextEpoch, long timeoutMs, AuthorityCheck authority,
      boolean consumeChallenge) throws IOException {
    if (nextEpoch <= 0 || timeoutMs <= 0) {
      throw new IOException("Invalid async authority install request");
    }
    try {
      installer.lockInterruptibly();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted waiting for async installer", interrupted);
    }
    try {
      final List<Lease> toCancel;
      final CountDownLatch drained;
      long start = System.nanoTime();
      synchronized (mutex) {
        if (closed || state == State.FAILED || nextEpoch < epoch) {
          throw new IOException("Closed/failed guard or stale async epoch");
        }
        authority.check();
        if (state == State.OPEN && nextEpoch == epoch) {
          if (consumeChallenge) {
            pendingChallenge = UUID.randomUUID().toString();
          }
          return;
        }
        state = State.FENCING;
        drained = new CountDownLatch(mutations == 0 ? 0 : 1);
        mutationDrain = drained;
        toCancel = new ArrayList<>(liveLeases);
      }
      IOException cancellationFailure = cancelLeases(toCancel);
      long remaining = timeoutMs - (System.nanoTime() - start) / 1000000;
      try {
        if (!drained.await(Math.max(0, remaining), TimeUnit.MILLISECONDS)) {
          synchronized (mutex) {
            state = State.STARTUP;
          }
          throw new IOException("Async mutation drain timed out; guard remains closed",
              cancellationFailure);
        }
      } catch (InterruptedException interrupted) {
        synchronized (mutex) {
          state = State.STARTUP;
        }
        Thread.currentThread().interrupt();
        throw new IOException("Async mutation drain interrupted; guard closed", interrupted);
      }
      synchronized (mutex) {
        try {
          authority.check();
        } catch (IOException expired) {
          state = State.STARTUP;
          throw expired;
        }
      }
      try {
        byte[] next = encode(2, nextEpoch);
        for (Path root : roots) {
          write(root, "epoch", next);
        }
      } catch (IOException | RuntimeException failure) {
        synchronized (mutex) {
          state = State.FAILED;
        }
        throw new IOException("Uncertain async epoch commit; guard requires reload", failure);
      }
      synchronized (mutex) {
        epoch = nextEpoch;
        try {
          authority.check();
        } catch (IOException expired) {
          state = State.STARTUP;
          throw expired;
        }
        if (consumeChallenge) {
          pendingChallenge = UUID.randomUUID().toString();
        }
        state = State.OPEN;
        mutex.notifyAll();
      }
    } finally {
      synchronized (mutex) {
        mutationDrain = null;
      }
      installer.unlock();
    }
  }

  Lease acquireMutation(long expectedEpoch) throws IOException {
    return acquireMutation(expectedEpoch, null);
  }

  Lease acquireMutation(long expectedEpoch, Cancellation cancellation) throws IOException {
    synchronized (mutex) {
      if (closed || state != State.OPEN || epoch != expectedEpoch
          || mutations == Integer.MAX_VALUE) {
        throw new IOException("Async mutation lacks current open epoch authority");
      }
      mutations++;
      Lease lease = new Lease(expectedEpoch, cancellation);
      liveLeases.add(lease);
      return lease;
    }
  }

  final class Lease implements AutoCloseable {
    private final long admittedEpoch;
    private boolean released;
    private final Cancellation cancellation;
    private Lease(long admittedEpoch, Cancellation cancellation) {
      this.admittedEpoch = admittedEpoch;
      this.cancellation = cancellation;
    }
    void check() throws IOException {
      synchronized (mutex) {
        if (released || closed || state != State.OPEN || admittedEpoch != epoch) {
          throw new IOException("Async mutation lease is no longer current");
        }
      }
    }
    @Override
    public void close() {
      boolean lastClosed;
      synchronized (mutex) {
        if (!released) {
          released = true;
          mutations--;
          liveLeases.remove(this);
          if (mutations == 0 && mutationDrain != null) {
            mutationDrain.countDown();
          }
        }
        lastClosed = closed && mutations == 0;
      }
      if (lastClosed) {
        // A timed-out/native stop may have left ownership intentionally held.
        // Release only after the LAST real IO participant exits,never on cancellation alone.
        installer.lock();
        try {
          if (!resourcesClosed) {
            releaseResources();
          }
        } catch (IOException failure) {
          DataNode.LOG.warn("Deferred async guard close needs retry for {}", pool, failure);
        } finally {
          installer.unlock();
        }
      }
    }
  }

  private static IOException cancelLeases(List<Lease> leases) {
    IOException failure = null;
    // Never invoke native socket close/user IO while holding the guard mutex:
    // the receiver's finally block must be able to release its counted lease.
    for (Lease lease : leases) {
      if (lease.cancellation != null) {
        try {
          lease.cancellation.cancel();
        } catch (IOException | RuntimeException problem) {
          if (failure == null) {
            failure = new IOException("Could not cancel native async IO", problem);
          } else {
            failure.addSuppressed(problem);
          }
        }
      }
    }
    return failure;
  }

  private static void text(String value) throws IOException {
    if (value == null || value.isEmpty()
        || value.getBytes(StandardCharsets.UTF_8).length > 256) {
      throw new IOException("Invalid bounded async guard identity");
    }
    StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
        .encode(java.nio.CharBuffer.wrap(value));
  }
  private static void text(DataOutputStream out, String value) throws IOException {
    text(value);
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    out.writeInt(bytes.length);
    out.write(bytes);
  }
  private static String text(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length <= 0 || length > 256 || length > in.available()) {
      throw new IOException("Invalid guard identity length");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
  }
  private static byte[] checksum(byte[] bytes) throws IOException {
    try {
      return MessageDigest.getInstance("SHA-256").digest(bytes);
    } catch (NoSuchAlgorithmException failure) {
      throw new IOException(failure);
    }
  }
  private byte[] encode(int kind, long value) throws IOException {
    ByteArrayOutputStream payload = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(payload)) {
      out.writeInt(MAGIC);
      out.writeByte(1);
      out.writeByte(kind);
      text(out, pool);
      text(out, datanode);
      text(out, generation);
      out.writeLong(value);
    }
    byte[] body = payload.toByteArray();
    byte[] encoded = Arrays.copyOf(body, body.length + 32);
    System.arraycopy(checksum(body), 0, encoded, body.length, 32);
    return encoded;
  }

  private long read(Path file, int kind) throws IOException {
    long size = Files.size(file);
    if (size <= 32 || size > MAX_BYTES || Files.isSymbolicLink(file)) {
      throw new IOException("Missing/oversized/symlink async guard state");
    }
    byte[] bytes;
    try (FileChannel input = FileChannel.open(file, StandardOpenOption.READ,
        LinkOption.NOFOLLOW_LINKS)) {
      ByteBuffer data = ByteBuffer.allocate((int) size);
      while (data.hasRemaining()) {
        if (input.read(data) < 0) {
          throw new IOException("Truncated async guard state");
        }
      }
      if (input.size() != size) {
        throw new IOException("Async guard state changed during load");
      }
      bytes = data.array();
    }
    byte[] body = Arrays.copyOf(bytes, bytes.length - 32);
    if (!MessageDigest.isEqual(checksum(body),
        Arrays.copyOfRange(bytes, body.length, bytes.length))) {
      throw new IOException("Corrupt async guard checksum");
    }
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(body))) {
      if (in.readInt() != MAGIC || in.readUnsignedByte() != 1 || in.readUnsignedByte() != kind
          || !pool.equals(text(in)) || !datanode.equals(text(in))) {
        throw new IOException("Wrong async guard version/owner");
      }
      String parsedGeneration = text(in);
      try {
        if (!UUID.fromString(parsedGeneration).toString().equals(parsedGeneration)) {
          throw new IllegalArgumentException();
        }
      } catch (IllegalArgumentException invalid) {
        throw new IOException("Invalid async guard generation", invalid);
      }
      if (generation == null) {
        generation = parsedGeneration;
      } else if (!generation.equals(parsedGeneration)) {
        throw new IOException("Mixed async guard activation generations");
      }
      long value = in.readLong();
      if (in.read() != -1 || (kind == 1 ? value != 0 : value <= 0)
          || !Arrays.equals(bytes, encode(kind, value))) {
        throw new IOException("Invalid/noncanonical async guard state");
      }
      return value;
    }
  }

  private static void forceDirectory(Path root) throws IOException {
    try (FileChannel dir = FileChannel.open(root, StandardOpenOption.READ)) {
      dir.force(true); // Deliberately strict: no IOUtils directory-error suppression.
    }
  }

  private void write(Path root, String name, byte[] bytes) throws IOException {
    Path temp = root.resolve(".epoch-" + UUID.randomUUID());
    try {
      hook.at(root, "beforeWrite");
      try (FileChannel file = FileChannel.open(temp, StandardOpenOption.CREATE_NEW,
          StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
        ByteBuffer data = ByteBuffer.wrap(bytes);
        while (data.hasRemaining()) {
          file.write(data);
        }
        file.force(true);
      }
      hook.at(root, "afterFileSync");
      Files.move(temp, root.resolve(name), StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      hook.at(root, "afterRename");
      forceDirectory(root);
      hook.at(root, "afterDirectorySync");
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  private void releaseResources() throws IOException {
    IOException failure = null;
    for (FileChannel channel : channels) {
      try {
        channel.close(); // Also releases this channel's FileLock.
      } catch (IOException close) {
        if (failure == null) {
          failure = close;
        } else {
          failure.addSuppressed(close);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
    synchronized (JVM_OWNED) {
      if (ownsRoots) {
        JVM_OWNED.removeAll(roots);
        ownsRoots = false;
      }
    }
    resourcesClosed = true;
  }

  @Override
  public void close() throws IOException {
    installer.lock();
    try {
      final List<Lease> toCancel;
      synchronized (mutex) {
        closed = true;
        state = State.CLOSED;
        toCancel = new ArrayList<>(liveLeases);
      }
      IOException cancellationFailure = cancelLeases(toCancel);
      synchronized (mutex) {
        if (mutations != 0) {
          // Cancellation is only a request. Keep ownership until native IO really exits.
          throw new IOException("Async guard cannot release ownership with active mutations",
              cancellationFailure);
        }
      }
      if (!resourcesClosed) {
        releaseResources();
      }
    } finally {
      installer.unlock();
    }
  }
}
