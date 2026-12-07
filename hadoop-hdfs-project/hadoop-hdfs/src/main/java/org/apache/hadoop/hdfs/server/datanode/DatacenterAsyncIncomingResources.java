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

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.util.Time;

/** Online activated staging quota, counted server lifetime, and receive-append pacing. */
final class DatacenterAsyncIncomingResources {
  static final String PREFIX = "dfs.datanode.datacenter.async.delivery.receiver.";
  static final String ACTIVE_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_ACTIVE_RESERVED_BYTES;
  static final String STAGING_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_STAGING_BYTES;
  static final String SCAN_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_SCAN_MAX_ENTRIES;
  static final String CLEANUP_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_CLEANUP_INACTIVE_STAGING;
  static final String FREE_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_MIN_AVAILABLE_BYTES;
  private final DatacenterAsyncDeliveryResources frames;
  private final long maximumActive;
  private final long maximumStaging;
  private final int scanLimit;
  private final long minimumFree;
  private final boolean cleanInactiveStaging;
  private final ReentrantLock admission = new ReentrantLock();
  private final ConcurrentHashMap<Path, Reservation> active = new ConcurrentHashMap<>();
  private final AtomicLong activeBytes = new AtomicLong();
  private final AtomicLong quotaRefusals = new AtomicLong();
  private final AtomicLong admissionBusy = new AtomicLong();
  private final AtomicLong scanFailures = new AtomicLong();
  private final AtomicLong recoveredPublishedStages = new AtomicLong();
  private final AtomicLong compactedPublishedStages = new AtomicLong();
  private final AtomicLong discardedUnverifiedStages = new AtomicLong();
  private final AtomicLong resumedStageRetirements = new AtomicLong();
  private volatile long retainedBytes = -1;
  private volatile long observedAt;
  private volatile boolean scanValid;

  interface Disk {
    long available() throws IOException;
    void reserve(long bytes);
    void release(long bytes);
  }
  @FunctionalInterface
  interface Roots {
    Collection<Path> get() throws IOException;
  }
  DatacenterAsyncIncomingResources(Configuration conf) {
    frames = DatacenterAsyncDeliveryResources.forIncoming(conf);
    maximumActive = conf.getLong(ACTIVE_KEY, 0);
    maximumStaging = conf.getLong(STAGING_KEY, 0);
    minimumFree = conf.getLong(FREE_KEY, 0);
    cleanInactiveStaging = conf.getBoolean(CLEANUP_KEY, false);
    scanLimit = conf.getInt(SCAN_KEY, 100000);
    if (maximumActive < 0 || maximumStaging < 0 || minimumFree < 0
        || scanLimit < 1 || scanLimit > 1000000) {
      throw new IllegalArgumentException("Invalid incoming staging quota or scan bounds");
    }
  }

  static long estimate(DatacenterAsyncPipelineIntent intent) throws IOException {
    long size = intent.getCapacity().getNumBytes();
    if (size <= 0) {
      throw new IOException("Incoming staging requires nonempty exact DATA");
    }
    try {
      long sums = Math.multiplyExact(4,
          1 + (size - 1) / intent.getChecksum().getBytesPerChecksum());
      long pair = Math.addExact(size, Math.addExact(7, sums));
      // Publication prepares a second pair; manifest/markers get conservative extra allowance.
      return Math.addExact(Math.multiplyExact(pair, 2), intent.toBytes().length + 8192L);
    } catch (ArithmeticException overflow) {
      throw new IOException("Incoming staging reservation overflow", overflow);
    }
  }

  Reservation reserve(DataNode dn, FsVolumeSpi volume, Path directory, long claim,
      long payload, long expires) throws IOException {
    return reserve(directory, claim, payload, expires,
        () -> DatacenterAsyncStorageLayout.existingDeliveryStagingRoots(dn), new Disk() {
          public long available() throws IOException {
            return volume.getAvailable();
          }
          public void reserve(long bytes) {
            volume.reserveSpaceForReplica(bytes);
          }
          public void release(long bytes) {
            volume.releaseReservedSpace(bytes);
          }
        });
  }

  Reservation reserve(Path directory, long claim, long payload, long expires,
      Roots roots, Disk disk)
      throws IOException {
    var frame = frames.open(payload, expires);
    boolean returned = false;
    try {
      if (!admission.tryLock()) {
        admissionBusy.incrementAndGet();
        throw new IOException("Incoming staging admission scan busy; retry later");
      }
      try {
        Path path = directory.toAbsolutePath().normalize();
        if (claim <= 0 || active.containsKey(path)) {
          throw new IOException("Incoming staging requires a new exact private attempt");
        }
        var snapshot = new LinkedHashMap<>(active);
        long reserved = 0;
        for (var item : snapshot.values()) {
          reserved = Math.addExact(reserved, item.claim);
        }
        long next = Math.addExact(reserved, claim);
        if (maximumActive > 0 && next > maximumActive) {
          quotaRefusals.incrementAndGet();
          throw new IOException("Incoming active staging byte reservation exhausted");
        }
        if (maximumStaging > 0 || cleanInactiveStaging) {
          scanValid = false;
          try {
            var owned = roots.get();
            if (owned.stream().noneMatch(root -> root.toAbsolutePath().normalize()
                .equals(path.getParent()))) {
              throw new IOException("Incoming staging path is not in an activated online root");
            }
            long retained = scan(owned, snapshot.keySet(), scanLimit);
            retainedBytes = retained;
            observedAt = Time.now();
            scanValid = true;
            if (maximumStaging > 0 && Math.addExact(next, retained) > maximumStaging) {
              quotaRefusals.incrementAndGet();
              throw new IOException("Incoming retained plus active staging quota exhausted");
            }
          } catch (IOException failure) {
            if (!scanValid) {
              scanFailures.incrementAndGet();
            }
            throw failure;
          }
        }
        if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Incoming staging requires a new exact private attempt");
        }
        long available = disk.available();
        if (available < claim || available - claim < minimumFree) {
          quotaRefusals.incrementAndGet();
          throw new IOException("Incoming staging volume free-space margin exhausted");
        }
        frame.check();
        disk.reserve(claim); // Serialized with all native receiver checks/reservations here.
        var result = new Reservation(path, claim, disk, frame);
        active.put(path, result);
        activeBytes.addAndGet(claim);
        returned = true;
        return result;
      } catch (ArithmeticException overflow) {
        throw new IOException("Incoming staging quota overflow", overflow);
      } finally {
        admission.unlock();
      }
    } finally {
      if (!returned) {
        frame.close();
      }
    }
  }

  private long scan(Collection<Path> roots, Set<Path> skip, int maximum) throws IOException {
    long[] bytes = {0};
    int[] entries = {0};
    for (Path root : new java.util.LinkedHashSet<>(roots)) {
      Files.walkFileTree(root, java.util.EnumSet.noneOf(java.nio.file.FileVisitOption.class), 4,
          new SimpleFileVisitor<Path>() {
            private void count() throws IOException {
              if (++entries[0] > maximum) {
                throw new IOException("Incoming staging quota scan bound exhausted");
              }
            }
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
                throws IOException {
              count();
              if (skip.contains(dir.toAbsolutePath().normalize())) {
                return FileVisitResult.SKIP_SUBTREE;
              }
              // Only direct attempt children of an activated root, never nested paths.
              if (root.toAbsolutePath().normalize().equals(
                  dir.toAbsolutePath().normalize().getParent())) {
                if (DatacenterAsyncStagingPublication.finishCompaction(dir)) {
                  resumedStageRetirements.incrementAndGet();
                  return FileVisitResult.SKIP_SUBTREE;
                }
                if (DatacenterAsyncStagingPublication.recover(dir)) {
                  recoveredPublishedStages.incrementAndGet();
                }
                if (cleanInactiveStaging) {
                  if (DatacenterAsyncStagingPublication.compact(dir)) {
                    compactedPublishedStages.incrementAndGet();
                    return FileVisitResult.SKIP_SUBTREE;
                  }
                  if (DatacenterAsyncStagingPublication.discardUnverified(dir)) {
                    discardedUnverifiedStages.incrementAndGet();
                    return FileVisitResult.SKIP_SUBTREE;
                  }
                }
              }
              return FileVisitResult.CONTINUE;
            }
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                throws IOException {
              count();
              if (!attrs.isRegularFile() || attrs.isSymbolicLink()) {
                throw new IOException("Unsafe or overly deep incoming staging quota path");
              }
              try {
                bytes[0] = Math.addExact(bytes[0], attrs.size());
              } catch (ArithmeticException overflow) {
                throw new IOException("Incoming retained-byte count overflow", overflow);
              }
              return FileVisitResult.CONTINUE;
            }
            @Override
            public FileVisitResult visitFileFailed(Path file, IOException failure)
                throws IOException {
              if (failure instanceof java.nio.file.NoSuchFileException) {
                return FileVisitResult.CONTINUE; // A completed native cleanup removed it.
              }
              throw failure;
            }
          });
    }
    return bytes[0];
  }

  final class Reservation implements AutoCloseable {
    private final Path path;
    private final long claim;
    private final Disk disk;
    private final DatacenterAsyncDeliveryResources.Scope frame;
    private final AtomicBoolean closed = new AtomicBoolean();
    private Reservation(Path path, long claim, Disk disk,
        DatacenterAsyncDeliveryResources.Scope frame) {
      this.path = path;
      this.claim = claim;
      this.disk = disk;
      this.frame = frame;
    }
    void check() throws IOException {
      frame.check();
    }
    void beforeAppend(int bytes, int sums) throws IOException {
      frame.beforeChunk(bytes, sums);
    }
    void appended(int bytes, int sums) throws IOException {
      frame.chunkWritten(bytes, sums);
    }
    @Override
    public void close() {
      if (closed.compareAndSet(false, true)) {
        try {
          disk.release(claim);
        } finally {
          active.remove(path, this);
          activeBytes.addAndGet(-claim);
          frame.close(); // No admission lock or filesystem IO in release/epoch drain.
        }
      }
    }
  }

  Map<String, Object> status() {
    var result = new LinkedHashMap<String, Object>(frames.status());
    result.remove("returnedReceipts");
    result.put("activeReceiverScopes", result.remove("activeTransfers"));
    result.put("frameScopesOpened", result.remove("admittedTransfers"));
    result.put("admittedFrameEquivalentBytes", result.remove("reservedFrameBytes"));
    result.put("appendedFrameEquivalentBytes", result.remove("completedFrameBytes"));
    result.put("appendedPayloadBytes", result.remove("completedPayloadBytes"));
    result.put("appendedChunks", result.remove("completedFrames"));
    result.put("activeReservedBytes", activeBytes.get());
    result.put("maxActiveReservedBytes", maximumActive);
    result.put("maxStagingBytes", maximumStaging);
    result.put("minimumAvailableBytes", minimumFree);
    result.put("lastRetainedScanComplete", scanValid);
    result.put("lastRetainedBytes", retainedBytes);
    result.put("retainedObservedAtMs", observedAt);
    result.put("quotaRejected", quotaRefusals.get());
    result.put("admissionBusyRejected", admissionBusy.get());
    result.put("scanFailures", scanFailures.get());
    result.put("recoveredPublishedStages", recoveredPublishedStages.get());
    result.put("cleanupInactiveStaging", cleanInactiveStaging);
    result.put("compactedPublishedStages", compactedPublishedStages.get());
    result.put("discardedUnverifiedStages", discardedUnverifiedStages.get());
    result.put("resumedStageRetirements", resumedStageRetirements.get());
    return result;
  }
}
