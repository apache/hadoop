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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Limits;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.LocalBarrier;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Evidence;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Identity;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Inventory;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Location;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncReservationProto;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Grouped coordinator faults. Journal fixture is not native NN/JN durability proof. */
@Timeout(20)
public class TestDatacenterAsyncBacklog {
  private final DatacenterAsyncContract contract = contract();

  private static DatacenterAsyncContract contract() {
    try {
      return DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", 2,
          Collections.singletonList("dc2")), 2,
          DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private Reservation allocation(long block, long capacity) throws IOException {
    return new Reservation(contract, 41, new ExtendedBlock("BP-backlog", block, 0, 7),
        capacity, 3, 1, "a066eb52-bc16-4fe8-86c3-6f33c0e93db4");
  }

  private DatacenterAsyncBlockRecord record(long block, long gs, long length) throws IOException {
    Identity id = new Identity(41, new ExtendedBlock("BP-backlog", block, length, gs), 1,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", DatacenterAsyncBlockRecord.digest(contract),
        new byte[32]);
    List<Evidence> locals = Arrays.asList(
        new Evidence(id, "local1", "s1", "/rack1", "dc1", 1, false),
        new Evidence(id, "local2", "s2", "/rack2", "dc1", 1, false));
    return DatacenterAsyncBlockRecord.seal(contract, id, 3, 1, false, locals);
  }

  private Inventory inventory(boolean remote) {
    return (id, uuid, storage) -> {
      if (uuid.startsWith("local")) {
        return new Location("dc1", uuid.equals("local1") ? "/rack1" : "/rack2");
      }
      return remote ? new Location("dc2", "/rack3") : null;
    };
  }

  private Limits limits(long bytes) {
    return new Limits(bytes, 4, Collections.singletonMap("dc2", bytes));
  }

  private static final class Journal implements DatacenterAsyncBacklog.Journal {
    private final Map<Long, byte[]> reservations = new LinkedHashMap<>();
    private final Map<Long, byte[]> records = new LinkedHashMap<>();
    private int reserveCalls;
    private int recordCalls;
    private boolean failReserveBefore;
    private boolean failReserveAfter;
    private boolean failRecordAfter;
    private Consumer<Reservation> beforeReserve;
    private Consumer<DatacenterAsyncBlockRecord> beforeRecord;
    private long heldBlock = Long.MIN_VALUE;
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @Override
    public void reserve(Reservation value) throws IOException {
      long block = DatacenterAsyncReservationProto.parseFrom(value.toBytes()).getBlockId();
      synchronized (this) {
        reserveCalls++;
      }
      if (beforeReserve != null) {
        beforeReserve.accept(value);
      }
      if (heldBlock == block) {
        entered.countDown();
        try {
          if (!release.await(5, TimeUnit.SECONDS)) {
            throw new IOException("Journal test gate timed out");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException(interrupted);
        }
      }
      synchronized (this) {
        if (failReserveBefore) {
          throw new IOException("Before durable reservation");
        }
        reservations.put(block, value.toBytes());
        if (failReserveAfter) {
          throw new IOException("Reservation committed, reply lost");
        }
      }
    }

    @Override
    public synchronized void record(DatacenterAsyncBlockRecord value) throws IOException {
      recordCalls++;
      if (beforeRecord != null) {
        beforeRecord.accept(value);
      }
      long block = value.getIdentity().getBlock().getBlockId();
      records.put(block, value.toBytes());
      reservations.remove(block);
      if (failRecordAfter) {
        throw new IOException("Seal committed, reply lost");
      }
    }

    @Override
    public synchronized void discard(Reservation value) throws IOException {
      reservations.remove(DatacenterAsyncReservationProto.parseFrom(value.toBytes()).getBlockId());
    }

    private synchronized List<Reservation> allocations() throws IOException {
      List<Reservation> out = new ArrayList<>();
      for (byte[] value : reservations.values()) {
        out.add(Reservation.fromBytes(value));
      }
      return out;
    }

    private synchronized List<DatacenterAsyncBlockRecord> blocks() throws IOException {
      List<DatacenterAsyncBlockRecord> out = new ArrayList<>();
      for (byte[] value : records.values()) {
        out.add(DatacenterAsyncBlockRecord.fromBytes(value));
      }
      return out;
    }
  }

  @Test
  public void testReservationCommitBarrierQuotaAndDeliveryInOneFlow() throws Exception {
    Journal journal = new Journal();
    DatacenterAsyncBacklog owner = new DatacenterAsyncBacklog(limits(8192), journal);
    Reservation allocation = allocation(101, 8192);
    journal.beforeReserve = pending ->
        assertThrows(IOException.class, () -> owner.requireWritable(pending));
    owner.reserve(allocation, 1);
    owner.requireWritable(allocation);
    owner.reserve(Reservation.fromBytes(allocation.toBytes()), 1);
    assertEquals(1, journal.reserveCalls);
    assertEquals(8192, owner.getPendingBytes());
    assertThrows(IOException.class, () -> owner.reserve(allocation(102, 1), 1));
    assertThrows(IOException.class, () -> owner.reserve(allocation(101, 4096), 1));
    assertEquals(1, journal.reserveCalls);
    journal.beforeRecord = value ->
        assertThrows(IOException.class, () -> owner.requireWritable(allocation));
    LocalBarrier sealed = owner.seal(allocation, record(101, 7, 4095),
        inventory(false));
    assertFalse(sealed.isSynced());
    assertEquals(1, journal.recordCalls);
    assertEquals(8192, owner.getPendingBytes());
    owner.refresh(sealed.getIdentity(), inventory(false));
    assertEquals(4095, owner.getPendingBytes());
    Evidence remote = new Evidence(sealed.getIdentity(), "remote", "s3", "/rack3", "dc2", 1, true);
    owner.deliver(sealed.getIdentity(), remote, inventory(true));
    assertEquals(4095, owner.getPendingBytes(),
        "Quota not released before fresh inventory refresh");
    owner.refresh(sealed.getIdentity(), inventory(true));
    assertEquals(0, owner.getPendingBytes());
    assertEquals(0, owner.getPendingBlocks());
    owner.advanceAuthority(sealed.getIdentity(), 2, inventory(true));
    int beforeReplay = journal.recordCalls;
    assertArrayEquals(sealed.toBytes(), owner.seal(allocation, record(101, 7, 4095),
        inventory(true)).toBytes());
    assertEquals(beforeReplay, journal.recordCalls, "Barrier replay does not commit new work");
    assertEquals(0, owner.getPendingBytes());
    assertThrows(IOException.class, () -> owner.requireWritable(allocation));
    DatacenterAsyncBacklog siteLimited = new DatacenterAsyncBacklog(
        new Limits(16384, 4, Collections.singletonMap("dc2", 4096L)), new Journal());
    assertThrows(IOException.class, () -> siteLimited.reserve(allocation, 1));
    assertThrows(IOException.class, () -> owner.reserve(allocation(103, 4096), 3));
  }

  @Test
  public void testLostRepliesRecoveryDebtAndCloseUnderLowerLimits() throws Exception {
    Journal journal = new Journal();
    Reservation allocation = allocation(101, 8192);
    DatacenterAsyncBacklog first = new DatacenterAsyncBacklog(limits(8192), journal);
    journal.failReserveAfter = true;
    assertThrows(IOException.class, () -> first.reserve(allocation, 1));
    assertEquals(8192, first.getPendingBytes());
    assertThrows(IOException.class, () -> first.requireWritable(allocation));
    DatacenterAsyncBacklog recovered = DatacenterAsyncBacklog.restore(limits(8192), journal,
        journal.allocations(), journal.blocks(), (id, uuid, storage) -> null);
    journal.failReserveAfter = false;
    recovered.requireWritable(allocation);
    recovered.reserve(allocation, 1);
    assertEquals(1, journal.reserveCalls);
    journal.failRecordAfter = true;
    DatacenterAsyncBlockRecord sealed = record(101, 7, 4095);
    assertThrows(IOException.class, () -> recovered.seal(allocation, sealed, inventory(false)));
    assertThrows(IOException.class, () -> recovered.requireWritable(allocation));
    assertEquals(8192, recovered.getPendingBytes());
    DatacenterAsyncBacklog replayed = DatacenterAsyncBacklog.restore(limits(8192), journal,
        journal.allocations(), journal.blocks(), (id, uuid, storage) -> null);
    assertEquals(12285, replayed.getPendingBytes(), "No optimistic zero debt after reload");
    assertThrows(IOException.class, () -> replayed.reserve(allocation(102, 1), 1));
    replayed.refresh(sealed.getIdentity(), inventory(false));
    assertEquals(4095, replayed.getPendingBytes());
    journal.failRecordAfter = false;
    int beforeReplay = journal.recordCalls;
    assertArrayEquals(sealed.toBytes(), replayed.seal(allocation, sealed,
        inventory(false)).toBytes());
    assertEquals(beforeReplay, journal.recordCalls, "Lost committed reply replays after rebuild");
    replayed.reserve(allocation(102, 4096), 1);
    assertEquals(8191, replayed.getPendingBytes());
    Journal draining = new Journal();
    DatacenterAsyncBacklog lower = DatacenterAsyncBacklog.restore(limits(100), draining,
        Collections.singletonList(Reservation.fromBytes(allocation.toBytes())),
        Collections.emptyList(), (id, uuid, storage) -> null);
    lower.seal(allocation, sealed, inventory(false));
    lower.refresh(sealed.getIdentity(), inventory(false));
    assertEquals(4095, lower.getPendingBytes(),
        "Lower limits cannot prevent sealing reserved data");
    Journal notCommitted = new Journal();
    notCommitted.failReserveBefore = true;
    DatacenterAsyncBacklog failed = new DatacenterAsyncBacklog(limits(8192), notCommitted);
    assertThrows(IOException.class, () -> failed.reserve(allocation, 1));
    assertEquals(8192, failed.getPendingBytes(), "Unknown outcome stays charged until replay");
    DatacenterAsyncBacklog empty = DatacenterAsyncBacklog.restore(limits(8192), notCommitted,
        notCommitted.allocations(), notCommitted.blocks(), (id, uuid, storage) -> null);
    assertEquals(0, empty.getPendingBytes());
  }

  @Test
  public void testPendingBlockDoesNotHoldOtherBlocksAndWrongSealsCannotCommit() throws Exception {
    Journal journal = new Journal();
    journal.heldBlock = 101;
    DatacenterAsyncBacklog owner = new DatacenterAsyncBacklog(limits(32768), journal);
    Reservation one = allocation(101, 8192);
    Reservation two = allocation(102, 8192);
    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      Future<Reservation> pending = threads.submit(() -> owner.reserve(one, 1));
      assertTrue(journal.entered.await(2, TimeUnit.SECONDS));
      Future<Reservation> independent = threads.submit(() -> owner.reserve(two, 1));
      independent.get(2, TimeUnit.SECONDS);
      owner.requireWritable(two);
      assertFalse(pending.isDone());
      assertThrows(IOException.class, () -> owner.requireWritable(one));
      journal.release.countDown();
      pending.get(2, TimeUnit.SECONDS);
      assertThrows(IOException.class,
          () -> owner.seal(one, record(101, 8, 4095), inventory(false)));
      assertThrows(IOException.class,
          () -> owner.seal(one, record(101, 7, 8193), inventory(false)));
      assertEquals(0, journal.recordCalls);
      LocalBarrier committed = owner.seal(one, record(101, 7, 4095),
          inventory(false));
      owner.cancel(committed.getIdentity());
      assertThrows(IOException.class, () -> owner.deliver(committed.getIdentity(), new Evidence(
          committed.getIdentity(), "remote", "s3", "/rack3", "dc2", 1, true), inventory(true)));
      owner.discard(two);
      assertEquals(0, owner.getPendingBytes());
      assertArrayEquals(one.toBytes(), Reservation.fromBytes(one.toBytes()).toBytes());
    } finally {
      journal.release.countDown();
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
    }
  }
}
