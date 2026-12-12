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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Accounting;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Evidence;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Identity;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord.Inventory;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncReservationProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/**
 * Reservation/commit/accounting coordinator over a future native durable graph.
 * Journal callbacks MUST atomically update the SAME native namespace graph and
 * logSync before returning; never use a separate coordination journal. No journal IO under
 * the internal mutex; one blocked block cannot stall unrelated primary writes.
 * No RPC/pipeline/NN adapter is enabled by this component alone.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncBacklog {
  /** Storage boundary, not a second journal implementation. */
  public interface Journal {
    void reserve(Reservation value) throws IOException;
    void record(DatacenterAsyncBlockRecord value) throws IOException;
    void discard(Reservation value) throws IOException;
  }

  /** Allocation was refused by capacity policy before staging a reservation. */
  public static final class CapacityExceededException extends IOException {
    private static final long serialVersionUID = 1L;

    private CapacityExceededException(String message) {
      super(message);
    }
  }

  /** Fixed result of the original committed barrier, not current delivery/write authority. */
  public static final class LocalBarrier {
    private final DatacenterAsyncBlockRecord original;

    private LocalBarrier(DatacenterAsyncBlockRecord record) throws IOException {
      original = record.initialSeal();
    }

    public Identity getIdentity() {
      return original.getIdentity();
    }

    public boolean isSynced() {
      return original.isLocalBarrierSynced();
    }

    public byte[] toBytes() throws IOException {
      return original.toBytes();
    }
  }

  /** Capacity intent before any data, distinct from a confirmed block identity. */
  public static final class Reservation {
    private final DatacenterAsyncContract contract;
    private final Identity binding;
    private final int replication;
    private final DatacenterAsyncPipelineIntent pipeline;

    public Reservation(DatacenterAsyncContract contract, long fileId, ExtendedBlock allocated,
        long maximumLength, int replication, long epoch, String operation) throws IOException {
      this(contract, fileId, allocated, maximumLength, replication, epoch, operation, null);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    public Reservation(DatacenterAsyncContract contract, long fileId, ExtendedBlock allocated,
        long maximumLength, int replication, long epoch, String operation,
        DatacenterAsyncPipelineIntent pipeline) throws IOException {
      if (contract == null || allocated == null || allocated.getNumBytes() != 0) {
        throw new IOException("Reserve an empty allocated block before data acceptance");
      }
      contract.validateReplication(replication, 1);
      ExtendedBlock capacity = new ExtendedBlock(allocated);
      capacity.setNumBytes(maximumLength);
      // Internal owner/version validation only; never exposed as physical evidence.
      binding = new Identity(fileId, capacity, epoch, operation,
          DatacenterAsyncBlockRecord.digest(contract), new byte[32]);
      this.contract = contract;
      this.replication = replication;
      this.pipeline = pipeline;
      if (pipeline != null) {
        ExtendedBlock actual = pipeline.getCapacity();
        if (pipeline.getFileId() != fileId || pipeline.getAuthorityEpoch() != epoch
            || !pipeline.getStreamId().equals(operation) || pipeline.getReplication() != replication
            || !actual.getBlockPoolId().equals(capacity.getBlockPoolId())
            || actual.getBlockId() != capacity.getBlockId()
            || actual.getGenerationStamp() != capacity.getGenerationStamp()
            || actual.getNumBytes() != maximumLength
            || !java.security.MessageDigest.isEqual(pipeline.getContractDigest(),
                DatacenterAsyncBlockRecord.digest(contract))
            || pipeline.getMembers().size() != contract.getLocalMinimum()) {
          throw new IOException("Pipeline intent changes its reservation binding/local floor");
        }
        Set<String> racks = new java.util.HashSet<>();
        for (DatacenterAsyncPipelineIntent.Member member : pipeline.getMembers()) {
          if (!contract.getPrimaryDatacenter().equals(member.getDatacenter())) {
            throw new IOException("Remote participant in local async pipeline intent");
          }
          racks.add(member.getRack());
        }
        if (racks.size() < contract.getLocalRackMinimum()) {
          throw new IOException("Pipeline intent weakens required local rack floor");
        }
      }
      charge();
    }

    private Charge charge() throws IOException {
      try {
        long length = binding.getBlock().getNumBytes();
        int remoteSlots = replication - contract.getLocalMinimum();
        int extra = remoteSlots - contract.getRemoteDatacenters().size();
        Map<String, Long> sites = new LinkedHashMap<>();
        for (String dc : contract.getRemoteDatacenters()) {
          sites.put(dc, Math.multiplyExact(length, 1L + extra));
        }
        return new Charge(Math.multiplyExact(length, remoteSlots), 1, sites);
      } catch (ArithmeticException overflow) {
        throw new IOException("Async reservation accounting overflows", overflow);
      }
    }

    private boolean same(Reservation other) throws IOException {
      return other != null && replication == other.replication && binding.same(other.binding)
          && Arrays.equals(contract.toBytes(), other.contract.toBytes())
          && Arrays.equals(pipeline == null ? null : pipeline.toBytes(),
              other.pipeline == null ? null : other.pipeline.toBytes());
    }

    private boolean covers(DatacenterAsyncBlockRecord record) throws IOException {
      Identity actual = record.getIdentity();
      return new Key(binding).equals(new Key(actual)) && binding.getEpoch() == actual.getEpoch()
          && actual.getBlock().getNumBytes() <= binding.getBlock().getNumBytes()
          && replication == record.getReplication()
          && Arrays.equals(contract.toBytes(), record.getContract().toBytes());
    }

    public long getFileId() {
      return binding.getFileId();
    }
    public ExtendedBlock getAllocatedBlock() {
      ExtendedBlock block = binding.getBlock();
      block.setNumBytes(0);
      return block;
    }
    public int getReplication() {
      return replication;
    }
    public long getMaximumLength() {
      return binding.getBlock().getNumBytes();
    }
    public long getAuthorityEpoch() {
      return binding.getEpoch();
    }
    public DatacenterAsyncContract getContract() {
      return contract;
    }
    public void requireCoveredSeal(DatacenterAsyncBlockRecord record) throws IOException {
      if (!covers(record)) {
        throw new IOException("Seal changes its persisted async reservation");
      }
    }

    public DatacenterAsyncPipelineIntent getPipelineIntent() {
      return pipeline;
    }

    public byte[] toBytes() throws IOException {
      ExtendedBlock version = binding.getBlock();
      var builder = DatacenterAsyncReservationProto.newBuilder()
          .setFormatVersion(pipeline == null ? 1 : 2)
          .setContract(ByteString.copyFrom(contract.toBytes())).setFileId(binding.getFileId())
          .setBlockPoolId(version.getBlockPoolId()).setBlockId(version.getBlockId())
          .setGenerationStamp(version.getGenerationStamp()).setMaximumLength(version.getNumBytes())
          .setReplication(replication).setAuthorityEpoch(binding.getEpoch())
          .setOperationId(binding.getOperationId());
      if (pipeline != null) {
        builder.setPipelineIntent(ByteString.copyFrom(pipeline.toBytes()));
      }
      return builder.build().toByteArray();
    }

    public static Reservation fromBytes(byte[] bytes) throws IOException {
      if (bytes == null || bytes.length == 0 || bytes.length > 128 * 1024) {
        throw new IOException("Missing or oversized async reservation");
      }
      DatacenterAsyncReservationProto p = DatacenterAsyncReservationProto.parseFrom(bytes);
      if ((p.getFormatVersion() != 1 && p.getFormatVersion() != 2)
          || (p.getFormatVersion() == 2) != p.hasPipelineIntent()
          || !p.getUnknownFields().asMap().isEmpty()
          || !p.getBlockPoolIdBytes().isValidUtf8() || !p.getOperationIdBytes().isValidUtf8()) {
        throw new IOException("Unsupported async reservation");
      }
      return new Reservation(DatacenterAsyncContract.fromBytes(p.getContract().toByteArray()),
          p.getFileId(), new ExtendedBlock(p.getBlockPoolId(), p.getBlockId(), 0,
          p.getGenerationStamp()), p.getMaximumLength(), p.getReplication(),
          p.getAuthorityEpoch(), p.getOperationId(), p.hasPipelineIntent()
              ? DatacenterAsyncPipelineIntent.fromBytes(p.getPipelineIntent().toByteArray())
                  : null);
    }
  }

  public static final class Limits {
    private final long bytes;
    private final long blocks;
    private final Map<String, Long> sites;

    public Limits(long bytes, long blocks, Map<String, Long> sites) {
      if (bytes <= 0 || blocks <= 0 || sites == null || sites.isEmpty()) {
        throw new IllegalArgumentException("Finite explicit async capacity limits required");
      }
      Map<String, Long> copy = new HashMap<>();
      for (Map.Entry<String, Long> site : sites.entrySet()) {
        if (site.getKey() == null || site.getKey().isEmpty()
            || site.getValue() == null || site.getValue() <= 0) {
          throw new IllegalArgumentException("Positive per-site async capacity required");
        }
        copy.put(site.getKey(), site.getValue());
      }
      this.bytes = bytes;
      this.blocks = blocks;
      this.sites = Collections.unmodifiableMap(copy);
    }
  }

  private static final class Key {
    private final long file;
    private final String pool;
    private final long block;
    private final long gs;

    private Key(Identity identity) {
      ExtendedBlock version = identity.getBlock();
      file = identity.getFileId();
      pool = version.getBlockPoolId();
      block = version.getBlockId();
      gs = version.getGenerationStamp();
    }

    @Override
    public boolean equals(Object value) {
      if (!(value instanceof Key)) {
        return false;
      }
      Key that = (Key) value;
      return file == that.file && block == that.block && gs == that.gs && pool.equals(that.pool);
    }

    @Override
    public int hashCode() {
      return Objects.hash(file, pool, block, gs);
    }
  }

  private static final class Charge {
    private final long bytes;
    private final long blocks;
    private final Map<String, Long> sites;

    private Charge(long bytes, long blocks, Map<String, Long> sites) {
      this.bytes = bytes;
      this.blocks = blocks;
      this.sites = Collections.unmodifiableMap(new HashMap<>(sites));
    }

    private Charge maximum(Charge other) {
      Map<String, Long> upper = new HashMap<>(sites);
      other.sites.forEach((site, value) -> upper.merge(site, value, Math::max));
      return new Charge(Math.max(bytes, other.bytes), Math.max(blocks, other.blocks), upper);
    }

    private Charge replace(Charge old, Charge next) throws IOException {
      try {
        Map<String, Long> updated = new HashMap<>(sites);
        for (Map.Entry<String, Long> site : old.sites.entrySet()) {
          updated.put(site.getKey(), Math.subtractExact(updated.getOrDefault(site.getKey(), 0L),
              site.getValue()));
        }
        for (Map.Entry<String, Long> site : next.sites.entrySet()) {
          updated.put(site.getKey(), Math.addExact(updated.getOrDefault(site.getKey(), 0L),
              site.getValue()));
        }
        return new Charge(Math.addExact(Math.subtractExact(bytes, old.bytes), next.bytes),
            Math.addExact(Math.subtractExact(blocks, old.blocks), next.blocks), updated);
      } catch (ArithmeticException overflow) {
        throw new IOException("Async committed capacity accounting overflows", overflow);
      }
    }
  }

  private enum Status { COMMITTED, PENDING, UNCERTAIN }
  private static final Charge ZERO = new Charge(0, 0, Collections.emptyMap());

  private static final class Entry {
    private Reservation reservation;
    private DatacenterAsyncBlockRecord record;
    private Status status;
    private Charge charge;
  }

  @FunctionalInterface
  private interface Change {
    DatacenterAsyncBlockRecord apply(DatacenterAsyncBlockRecord old) throws IOException;
  }

  private final Object mutex = new Object();
  private final Limits limits;
  private final Journal journal;
  private final Map<Key, Entry> entries = new HashMap<>();
  private Charge usage = ZERO;

  public DatacenterAsyncBacklog(Limits limits, Journal journal) {
    this.limits = Objects.requireNonNull(limits);
    this.journal = Objects.requireNonNull(journal);
  }

  public Reservation reserve(Reservation value, int nativeMinimum) throws IOException {
    Objects.requireNonNull(value);
    value.contract.validateReplication(value.replication, nativeMinimum);
    Key key = new Key(value.binding);
    Entry entry;
    synchronized (mutex) {
      Entry existing = entries.get(key);
      if (existing != null) {
        if (existing.status != Status.COMMITTED || existing.reservation == null
            || !existing.reservation.same(value)) {
          throw new IOException("Async allocation is changed, sealed or outcome is unresolved");
        }
        return existing.reservation;
      }
      Charge proposed = value.charge();
      Charge next = usage.replace(ZERO, proposed);
      requireCapacity(next);
      entry = new Entry();
      entry.reservation = value;
      entry.charge = proposed;
      entry.status = Status.PENDING;
      usage = next;
      entries.put(key, entry);
    }
    try {
      journal.reserve(value);
    } catch (IOException | RuntimeException failure) {
      synchronized (mutex) {
        entry.status = Status.UNCERTAIN;
      }
      throw failure;
    }
    synchronized (mutex) {
      entry.status = Status.COMMITTED;
    }
    return value;
  }

  public void requireWritable(Reservation value) throws IOException {
    synchronized (mutex) {
      Entry entry = entries.get(new Key(value.binding));
      if (entry == null || entry.status != Status.COMMITTED || entry.reservation == null
          || !entry.reservation.same(value)) {
        throw new IOException("No committed writable async reservation");
      }
    }
  }

  public LocalBarrier seal(Reservation reservation, DatacenterAsyncBlockRecord value,
      Inventory snapshot) throws IOException {
    if (reservation == null || value == null || !value.isInitialSeal()) {
      throw new IOException("Initial local barrier proposal required");
    }
    Entry entry;
    synchronized (mutex) {
      entry = entries.get(new Key(reservation.binding));
      if (entry != null && entry.status == Status.COMMITTED && entry.record != null) {
        if (!reservation.covers(entry.record) || !entry.record.sameSeal(value)) {
          throw new IOException("Seal retry changes its committed operation or requirements");
        }
        // Delivery/promotion may have progressed since the reply was lost. Return
        // the exact original barrier result, not mutable progress or a new grant.
        return new LocalBarrier(entry.record);
      }
      requireWritable(reservation);
      if (!reservation.covers(value)) {
        throw new IOException("Async seal exceeds or changes its committed allocation");
      }
      prepare(entry, value, snapshot);
    }
    commitRecord(entry, value);
    return new LocalBarrier(value);
  }

  public DatacenterAsyncBlockRecord deliver(Identity id, Evidence evidence, Inventory snapshot)
      throws IOException {
    return change(id, old -> old.delivered(evidence), snapshot);
  }

  public DatacenterAsyncBlockRecord advanceAuthority(Identity id, long epoch, Inventory snapshot)
      throws IOException {
    return change(id, old -> old.advanceAuthority(epoch), snapshot);
  }

  public DatacenterAsyncBlockRecord cancel(Identity id) throws IOException {
    return change(id, DatacenterAsyncBlockRecord::cancel, (version, uuid, storage) -> null);
  }

  private DatacenterAsyncBlockRecord change(Identity id, Change change, Inventory snapshot)
      throws IOException {
    Entry entry;
    DatacenterAsyncBlockRecord value;
    synchronized (mutex) {
      entry = entries.get(new Key(id));
      if (entry == null || entry.status != Status.COMMITTED || entry.record == null
          || !entry.record.getIdentity().same(id)) {
        throw new IOException("Async block is obsolete or its outcome is unresolved");
      }
      value = change.apply(entry.record);
      prepare(entry, value, snapshot);
    }
    commitRecord(entry, value);
    return value;
  }

  private void prepare(Entry entry, DatacenterAsyncBlockRecord next, Inventory snapshot)
      throws IOException {
    Charge newCharge = charge(next, snapshot);
    Charge conservative = entry.charge.maximum(newCharge);
    usage = usage.replace(entry.charge, conservative);
    entry.charge = conservative;
    entry.status = Status.PENDING;
  }

  private void commitRecord(Entry entry, DatacenterAsyncBlockRecord value) throws IOException {
    try {
      journal.record(value);
    } catch (IOException | RuntimeException failure) {
      synchronized (mutex) {
        entry.status = Status.UNCERTAIN;
      }
      throw failure;
    }
    synchronized (mutex) {
      // Inventory may have changed while journal sync was pending. Retain the
      // conservative charge until an explicit fresh inventory refresh below.
      entry.record = value;
      entry.reservation = null;
      if (value.isCancelled()) {
        usage = usage.replace(entry.charge, ZERO);
        entry.charge = ZERO;
      }
      entry.status = Status.COMMITTED;
    }
  }

  /** Refresh from a stable native inventory snapshot; never consult cached receipt counts alone. */
  public void refresh(Identity id, Inventory snapshot) throws IOException {
    synchronized (mutex) {
      Entry entry = entries.get(new Key(id));
      if (entry == null || entry.status != Status.COMMITTED || entry.record == null
          || !entry.record.getIdentity().same(id)) {
        throw new IOException("Cannot refresh unresolved async block accounting");
      }
      Charge next = charge(entry.record, snapshot);
      usage = usage.replace(entry.charge, next);
      entry.charge = next;
    }
  }

  public void discard(Reservation value) throws IOException {
    Entry entry;
    synchronized (mutex) {
      requireWritable(value);
      entry = entries.get(new Key(value.binding));
      entry.status = Status.PENDING;
    }
    try {
      journal.discard(value);
    } catch (IOException | RuntimeException failure) {
      synchronized (mutex) {
        entry.status = Status.UNCERTAIN;
      }
      throw failure;
    }
    synchronized (mutex) {
      usage = usage.replace(entry.charge, ZERO);
      entries.remove(new Key(value.binding));
    }
  }

  /** Only committed native graph entries, never runtime queues, are recovery input. */
  public static DatacenterAsyncBacklog restore(Limits limits, Journal journal,
      List<Reservation> allocations, List<DatacenterAsyncBlockRecord> records, Inventory snapshot)
      throws IOException {
    DatacenterAsyncBacklog result = new DatacenterAsyncBacklog(limits, journal);
    for (Reservation allocation : allocations) {
      Entry entry = new Entry();
      entry.reservation = allocation;
      entry.status = Status.COMMITTED;
      entry.charge = allocation.charge();
      result.install(new Key(allocation.binding), entry);
    }
    for (DatacenterAsyncBlockRecord record : records) {
      Entry entry = new Entry();
      entry.record = record;
      entry.status = Status.COMMITTED;
      entry.charge = charge(record, snapshot);
      result.install(new Key(record.getIdentity()), entry);
    }
    // Existing repair debt can exceed new limits. Never discard ACKed graph data
    // or reject its recovery merely to make the capacity counters look healthy.
    return result;
  }

  private void install(Key key, Entry entry) throws IOException {
    if (entries.containsKey(key)) {
      throw new IOException("Duplicate async block in committed recovery graph");
    }
    usage = usage.replace(ZERO, entry.charge);
    entries.put(key, entry);
  }

  private static Charge charge(DatacenterAsyncBlockRecord value, Inventory snapshot)
      throws IOException {
    Accounting accounting = value.accounting(snapshot);
    long bytes = accounting.getPendingBytes();
    return new Charge(bytes, bytes == 0 ? 0 : 1, accounting.getRemoteUpperBounds());
  }

  private void requireCapacity(Charge next) throws IOException {
    if (next.bytes > limits.bytes || next.blocks > limits.blocks) {
      throw new CapacityExceededException("Async backlog capacity exceeded before allocation");
    }
    for (Map.Entry<String, Long> site : next.sites.entrySet()) {
      if (site.getValue() > 0
          && (limits.sites.get(site.getKey()) == null
          || site.getValue() > limits.sites.get(site.getKey()))) {
        throw new CapacityExceededException(
            "Async backlog site capacity exceeded: " + site.getKey());
      }
    }
  }

  public long getPendingBytes() {
    synchronized (mutex) {
      return usage.bytes;
    }
  }

  public long getPendingBlocks() {
    synchronized (mutex) {
      return usage.blocks;
    }
  }

  public Map<String, Long> getPendingBytesByDatacenter() {
    synchronized (mutex) {
      return usage.sites;
    }
  }
}
