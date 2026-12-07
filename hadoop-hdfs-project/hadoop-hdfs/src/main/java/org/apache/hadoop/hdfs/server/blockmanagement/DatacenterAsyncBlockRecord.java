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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncBlockRecordProto;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncBlockRecordProto.Replica;
import org.apache.hadoop.net.NodeBase;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/**
 * Immutable completed-block metadata, not a client ACK or a receipt authenticator.
 * Native NN journal/image wiring and DN receipt authentication remain prerequisites.
 * Growing-prefix records are separate; all strategies eventually complete blocks.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncBlockRecord {
  public static final int MAX_ENCODED_LENGTH = 1024 * 1024;
  private static final int VERSION = 1;

  private static final class Durability {
    private final long length;
    private final byte[] digest;
    private Durability(long length, byte[] digest) throws IOException {
      if (length < 0 || digest == null || digest.length != 32) {
        throw new IOException("Invalid sealed durable prefix");
      }
      this.length = length;
      this.digest = digest.clone();
    }
  }

  /** Complete version identity and original seal operation, never a namespace path. */
  public static final class Identity {
    private final long fileId;
    private final ExtendedBlock block;
    private final long epoch;
    private final String operation;
    private final byte[] contractDigest;
    private final byte[] checksumDigest;

    public Identity(long fileId, ExtendedBlock block, long epoch, String operation,
        byte[] contractDigest, byte[] checksumDigest) throws IOException {
      if (fileId <= 0 || block == null || block.getBlockPoolId() == null
          || block.getBlockPoolId().isEmpty() || block.getBlockPoolId().length() > 256
          || block.getBlockId() == 0 || block.getGenerationStamp() <= 0
          || block.getNumBytes() <= 0 || epoch <= 0 || operation == null
          || contractDigest == null || contractDigest.length != 32
          || checksumDigest == null || checksumDigest.length != 32) {
        throw new IOException("Invalid async sealed-block identity");
      }
      try {
        if (!UUID.fromString(operation).toString().equals(operation)) {
          throw new IllegalArgumentException("Noncanonical operation UUID");
        }
      } catch (IllegalArgumentException invalid) {
        throw new IOException("Invalid async seal operation UUID", invalid);
      }
      this.fileId = fileId;
      this.block = new ExtendedBlock(block);
      this.epoch = epoch;
      this.operation = operation;
      this.contractDigest = contractDigest.clone();
      this.checksumDigest = checksumDigest.clone();
    }

    boolean same(Identity other) {
      return other != null && fileId == other.fileId && epoch == other.epoch
          && block.getBlockPoolId().equals(other.block.getBlockPoolId())
          && block.getBlockId() == other.block.getBlockId()
          && block.getGenerationStamp() == other.block.getGenerationStamp()
          && block.getNumBytes() == other.block.getNumBytes() && operation.equals(other.operation)
          && Arrays.equals(contractDigest, other.contractDigest)
          && Arrays.equals(checksumDigest, other.checksumDigest);
    }

    public ExtendedBlock getBlock() {
      return new ExtendedBlock(block);
    }
    public long getFileId() {
      return fileId;
    }
    public long getEpoch() {
      return epoch;
    }
    public String getOperationId() {
      return operation;
    }
    public byte[] getChecksumDigest() {
      return checksumDigest.clone();
    }
  }

  /**
   * Server-owned fact AFTER native authenticated receipt and storage validation.
   * This class does not deserialize network receipts or authenticate a caller.
   */
  public static final class Evidence {
    private final Identity identity;
    private final Replica replica;

    public Evidence(Identity identity, String uuid, String storage, String rack,
        String datacenter, long grantEpoch, boolean synced) throws IOException {
      if (identity == null || !label(uuid) || !label(storage) || !label(datacenter)
          || rack == null || !rack.startsWith("/") || NodeBase.normalize(rack).isEmpty()
          || rack.length() > 1024 || grantEpoch < identity.epoch) {
        throw new IOException("Invalid async replica evidence");
      }
      this.identity = identity;
      replica = Replica.newBuilder().setDatanodeUuid(uuid).setStorageId(storage)
          .setRack(NodeBase.normalize(rack)).setDatacenter(datacenter)
          .setGrantEpoch(grantEpoch).setSynced(synced).build();
    }
  }

  /**
   * Current eligible FINALIZED exact-version inventory from native BM, without
   * network IO. Includes registered current topology; null means unknown/missing.
   */
  @FunctionalInterface
  public interface Inventory {
    Location locate(Identity version, String datanodeUuid, String storageId) throws IOException;
  }

  /** Current registered topology, not the historical rack persisted in a receipt. */
  public static final class Location {
    private final String datacenter;
    private final String rack;

    public Location(String datacenter, String rack) throws IOException {
      if (!label(datacenter) || rack == null || !rack.startsWith("/")
          || NodeBase.normalize(rack).isEmpty() || rack.length() > 1024) {
        throw new IOException("Invalid current async replica location");
      }
      this.datacenter = datacenter;
      this.rack = NodeBase.normalize(rack);
    }

    public String getDatacenter() {
      return datacenter;
    }
  }

  private final DatacenterAsyncContract contract;
  private final Identity identity;
  private final int replication;
  private final boolean syncRequired;
  private final List<Replica> local;
  private final Map<String, Replica> delivered;
  private final long authorityEpoch;
  private final boolean cancelled;
  private final Durability durability;
  private final DatacenterAsyncBacklog.Reservation reservation;

  @SuppressWarnings("checkstyle:parameternumber")
  private DatacenterAsyncBlockRecord(DatacenterAsyncContract contract, Identity identity,
      int replication, boolean syncRequired, List<Replica> local,
      Map<String, Replica> delivered, long authorityEpoch, boolean cancelled) throws IOException {
    this(contract, identity, replication, syncRequired, local, delivered, authorityEpoch,
        cancelled, null);
  }

  @SuppressWarnings("checkstyle:parameternumber")
  private DatacenterAsyncBlockRecord(DatacenterAsyncContract contract, Identity identity,
      int replication, boolean syncRequired, List<Replica> local,
      Map<String, Replica> delivered, long authorityEpoch, boolean cancelled, Durability retained)
      throws IOException {
    this(contract, identity, replication, syncRequired, local, delivered, authorityEpoch,
        cancelled, retained, null);
  }

  @SuppressWarnings("checkstyle:parameternumber")
  private DatacenterAsyncBlockRecord(DatacenterAsyncContract contract, Identity identity,
      int replication, boolean syncRequired, List<Replica> local,
      Map<String, Replica> delivered, long authorityEpoch, boolean cancelled, Durability retained,
      DatacenterAsyncBacklog.Reservation allocation) throws IOException {
    if (contract == null || identity == null || authorityEpoch < identity.epoch
        || !Arrays.equals(digest(contract), identity.contractDigest)) {
      throw new IOException("Async record contract/identity/authority mismatch");
    }
    contract.validateReplication(replication, 1);
    try {
      Math.multiplyExact(identity.block.getNumBytes(), replication);
    } catch (ArithmeticException overflow) {
      throw new IOException("Async record accounting overflows", overflow);
    }
    this.contract = contract;
    this.identity = identity;
    this.replication = replication;
    this.syncRequired = syncRequired || contract.isHflushLocalSync();
    this.local = Collections.unmodifiableList(new ArrayList<>(local));
    this.delivered = Collections.unmodifiableMap(new LinkedHashMap<>(delivered));
    this.authorityEpoch = authorityEpoch;
    this.cancelled = cancelled;
    this.durability = retained;
    this.reservation = allocation;
    if (retained != null && (retained.length > identity.block.getNumBytes()
        || (isLocalBarrierSynced() && retained.length != identity.block.getNumBytes())
        || (retained.length == 0 && !Arrays.equals(retained.digest,
            DatacenterAsyncPrefixRecord.emptyDigest()))
        || (retained.length == identity.block.getNumBytes()
            && !Arrays.equals(retained.digest, identity.checksumDigest)))) {
      throw new IOException("Sealed durability conflicts with local receipts/content");
    }
    validateLocal();
    if (allocation != null) {
      allocation.requireCoveredSeal(this);
      var intent = allocation.getPipelineIntent();
      if (intent == null || intent.getMembers().size() != local.size()) {
        throw new IOException("Bound seal requires its original native pipeline intent");
      }
      for (int i = 0; i < local.size(); i++) {
        var member = intent.getMembers().get(i);
        var source = local.get(i);
        if (!member.getDatanodeUuid().equals(source.getDatanodeUuid())
            || !member.getStorageId().equals(source.getStorageId())) {
          throw new IOException("Seal sources change the reserved pipeline order/storage");
        }
      }
    }
    for (Replica target : delivered.values()) {
      if (!target.getSynced() || target.getGrantEpoch() > authorityEpoch
          || !knownSite(target.getDatacenter())) {
        throw new IOException("Invalid committed async delivery fact");
      }
    }
  }

  /** Caller must journal and sync this proposed record BEFORE acknowledging a barrier. */
  public static DatacenterAsyncBlockRecord seal(DatacenterAsyncContract contract, Identity identity,
      int replication, int nativeMinimum, boolean requireSync, List<Evidence> verifiedLocal)
      throws IOException {
    if (contract == null || identity == null || verifiedLocal == null) {
      throw new IOException("Missing async seal requirements");
    }
    contract.validateReplication(replication, nativeMinimum);
    List<Replica> local = new ArrayList<>();
    for (Evidence fact : verifiedLocal) {
      if (fact == null || !identity.same(fact.identity)
          || fact.replica.getGrantEpoch() != identity.epoch) {
        throw new IOException("Local evidence belongs to another block/operation/epoch");
      }
      local.add(fact.replica);
    }
    DatacenterAsyncBlockRecord record = new DatacenterAsyncBlockRecord(contract, identity,
        replication, requireSync, local, Collections.emptyMap(), identity.epoch, false);
    record.toBytes();
    return record;
  }

  private void validateLocal() throws IOException {
    Set<String> uuids = new HashSet<>();
    Set<String> racks = new HashSet<>();
    if (local.size() != contract.getLocalMinimum()) {
      throw new IOException("Async seal requires exactly the local pipeline floor");
    }
    for (Replica source : local) {
      if (!contract.getPrimaryDatacenter().equals(source.getDatacenter())
          || source.getGrantEpoch() != identity.epoch || !uuids.add(source.getDatanodeUuid())
          || (syncRequired && !source.getSynced())) {
        throw new IOException("Async seal lacks unique primary ACKs or required local sync");
      }
      racks.add(source.getRack());
    }
    if (racks.size() < contract.getLocalRackMinimum()) {
      throw new IOException("Async seal lacks distinct primary racks");
    }
  }

  boolean isInitialSeal() {
    return !cancelled && delivered.isEmpty() && authorityEpoch == identity.epoch;
  }

  public boolean sameSeal(DatacenterAsyncBlockRecord other) throws IOException {
    return other != null && identity.same(other.identity) && replication == other.replication
        && syncRequired == other.syncRequired && local.equals(other.local)
        && getDurablePrefix() == other.getDurablePrefix()
        && Arrays.equals(getDurableDigest(), other.getDurableDigest())
        && Arrays.equals(reservation == null ? null : reservation.toBytes(),
            other.reservation == null ? null : other.reservation.toBytes())
        && Arrays.equals(contract.toBytes(), other.contract.toBytes());
  }

  /** Strengthen durability while preserving seal identity, placement and delivery state. */
  public DatacenterAsyncBlockRecord withDurabilityEvidence(long epoch, List<Evidence> evidence)
      throws IOException {
    List<Replica> replicas = new ArrayList<>();
    for (Evidence item : evidence) {
      if (!identity.same(item.identity)) {
        throw new IOException("Durability evidence changes the sealed identity");
      }
      replicas.add(item.replica);
    }
    var next = new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        replicas, delivered, epoch, cancelled,
        new Durability(identity.block.getNumBytes(), identity.checksumDigest), reservation);
    if (!isDurabilitySuccessor(next)) {
      throw new IOException("Invalid durability-only sealed record successor");
    }
    return next;
  }

  public boolean isDurabilitySuccessor(DatacenterAsyncBlockRecord next) throws IOException {
    if (next == null || !identity.same(next.identity) || cancelled || next.cancelled
        || replication != next.replication || syncRequired != next.syncRequired
        || !contract.equals(next.contract) || !delivered.equals(next.delivered)
        || next.authorityEpoch < authorityEpoch || next.local.size() != local.size()
        || !next.isLocalBarrierSynced() || next.getDurablePrefix() < getDurablePrefix()
        || next.getDurablePrefix() != identity.block.getNumBytes()
        || !Arrays.equals(next.getDurableDigest(), identity.checksumDigest)
        || !Arrays.equals(reservation == null ? null : reservation.toBytes(),
            next.reservation == null ? null : next.reservation.toBytes())) {
      return false;
    }
    for (int i = 0; i < local.size(); i++) {
      Replica old = local.get(i);
      Replica proposed = next.local.get(i);
      if (proposed.getGrantEpoch() < old.getGrantEpoch() || !old.toBuilder().setSynced(true)
          .setGrantEpoch(proposed.getGrantEpoch()).build().equals(proposed)) {
        return false;
      }
    }
    return true;
  }

  DatacenterAsyncBlockRecord initialSeal() throws IOException {
    return new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        local, Collections.emptyMap(), identity.epoch, false, durability, reservation);
  }

  public DatacenterAsyncBlockRecord advanceAuthority(long epoch) throws IOException {
    if (epoch < authorityEpoch) {
      throw new IOException("Async authority cannot regress");
    }
    return new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        local, delivered, epoch, cancelled, durability, reservation);
  }

  public DatacenterAsyncBlockRecord delivered(Evidence verified) throws IOException {
    if (cancelled || verified == null || !identity.same(verified.identity)
        || verified.replica.getGrantEpoch() != authorityEpoch || !verified.replica.getSynced()
        || !knownSite(verified.replica.getDatacenter())) {
      throw new IOException("Obsolete, unsynced or wrong-scope async delivery evidence");
    }
    Map<String, Replica> next = new LinkedHashMap<>(delivered);
    next.put(verified.replica.getDatanodeUuid(), verified.replica);
    DatacenterAsyncBlockRecord result = new DatacenterAsyncBlockRecord(contract, identity,
        replication, syncRequired, local, next, authorityEpoch, false, durability, reservation);
    result.toBytes();
    return result;
  }

  public DatacenterAsyncBlockRecord cancel() throws IOException {
    return new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        local, delivered, authorityEpoch, true, durability, reservation);
  }

  /** Historical receipts never substitute for fresh current-generation inventory. */
  public Accounting accounting(Inventory inventory) throws IOException {
    if (cancelled) {
      return new Accounting(0, Collections.emptyMap());
    }
    if (inventory == null) {
      throw new IOException("Current inventory required for async accounting");
    }
    Map<String, Location> observed = new HashMap<>();
    List<Replica> facts = new ArrayList<>(local);
    facts.addAll(delivered.values());
    for (Replica fact : facts) {
      Location current = inventory.locate(identity, fact.getDatanodeUuid(), fact.getStorageId());
      if (current != null && knownSite(current.datacenter)) {
        Location previous = observed.putIfAbsent(fact.getDatanodeUuid(), current);
        if (previous != null && (!previous.datacenter.equals(current.datacenter)
            || !previous.rack.equals(current.rack))) {
          throw new IOException("Contradictory current inventory for one DataNode");
        }
      }
    }
    int primary = 0;
    Set<String> primaryRacks = new HashSet<>();
    Set<String> sites = new HashSet<>();
    for (Location location : observed.values()) {
      sites.add(location.datacenter);
      if (contract.getPrimaryDatacenter().equals(location.datacenter)) {
        primary++;
        primaryRacks.add(location.rack);
      }
    }
    Map<String, Integer> minima = new LinkedHashMap<>();
    int deficit = Math.max(Math.max(0, contract.getLocalMinimum() - primary),
        Math.max(0, contract.getLocalRackMinimum() - primaryRacks.size()));
    minima.put(contract.getPrimaryDatacenter(), deficit);
    for (String required : contract.getRemoteDatacenters()) {
      int missing = sites.contains(required) ? 0 : 1;
      minima.put(required, missing);
      deficit += missing;
    }
    return new Accounting(Math.max(Math.max(0, replication - observed.size()), deficit), minima);
  }

  /** One consistent inventory snapshot for global/site accounting and optional RF slots. */
  public final class Accounting {
    private final int copies;
    private final Map<String, Integer> minima;

    private Accounting(int copies, Map<String, Integer> minima) {
      this.copies = copies;
      this.minima = Collections.unmodifiableMap(new LinkedHashMap<>(minima));
    }

    public long getPendingBytes() {
      return Math.multiplyExact(identity.block.getNumBytes(), copies);
    }

    public Map<String, Long> getRemoteUpperBounds() {
      int minimum = minima.values().stream().mapToInt(Integer::intValue).sum();
      int unassigned = Math.max(0, copies - minimum);
      Map<String, Long> bytes = new LinkedHashMap<>();
      if (!cancelled) {
        for (String dc : contract.getRemoteDatacenters()) {
          bytes.put(dc, Math.multiplyExact(identity.block.getNumBytes(),
              (long) minima.getOrDefault(dc, 0) + unassigned));
        }
      }
      return Collections.unmodifiableMap(bytes);
    }
  }

  public int copiesRequired(Inventory inventory) throws IOException {
    return accounting(inventory).copies;
  }

  public long pendingBytes(Inventory inventory) throws IOException {
    return accounting(inventory).getPendingBytes();
  }

  public DatacenterAsyncContract getContract() {
    return contract;
  }

  public int getReplication() {
    return replication;
  }

  public boolean isCancelled() {
    return cancelled;
  }

  public boolean isSyncRequired() {
    return syncRequired;
  }

  public boolean isLocalBarrierSynced() {
    return local.stream().allMatch(Replica::getSynced);
  }

  public DatacenterAsyncBacklog.Reservation getReservation() {
    return reservation;
  }

  /** Attach immutable historical allocation, never live DN readiness. */
  public DatacenterAsyncBlockRecord withReservation(DatacenterAsyncBacklog.Reservation allocation)
      throws IOException {
    if (!isInitialSeal() || allocation == null || (reservation != null
        && !Arrays.equals(reservation.toBytes(), allocation.toBytes()))) {
      throw new IOException("Seal cannot replace its original allocation");
    }
    return new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        local, delivered, authorityEpoch, cancelled, durability, allocation);
  }

  public long getDurablePrefix() {
    return durability == null ? (isLocalBarrierSynced() ? identity.block.getNumBytes() : 0)
        : durability.length;
  }

  public byte[] getDurableDigest() {
    return durability == null ? (isLocalBarrierSynced() ? identity.checksumDigest.clone()
        : DatacenterAsyncPrefixRecord.emptyDigest()) : durability.digest.clone();
  }

  /** Preserve an already authenticated prefix; this method does not authenticate evidence. */
  public DatacenterAsyncBlockRecord withDurablePrefix(long length, byte[] digest)
      throws IOException {
    if (!isInitialSeal() || length < getDurablePrefix()
        || (length == getDurablePrefix() && !Arrays.equals(digest, getDurableDigest()))) {
      throw new IOException("Durable prefix cannot weaken an existing seal");
    }
    return new DatacenterAsyncBlockRecord(contract, identity, replication, syncRequired,
        local, delivered, authorityEpoch, cancelled, new Durability(length, digest), reservation);
  }

  public long getAuthorityEpoch() {
    return authorityEpoch;
  }

  public Identity getIdentity() {
    return identity;
  }

  public byte[] toBytes() throws IOException {
    DatacenterAsyncBlockRecordProto.Builder out = DatacenterAsyncBlockRecordProto.newBuilder()
        .setFormatVersion(durability == null && reservation == null ? VERSION : 2)
        .setContract(ByteString.copyFrom(contract.toBytes()))
        .setFileId(identity.fileId).setBlockPoolId(identity.block.getBlockPoolId())
        .setBlockId(identity.block.getBlockId())
        .setGenerationStamp(identity.block.getGenerationStamp())
        .setLength(identity.block.getNumBytes()).setReplication(replication)
        .setSealEpoch(identity.epoch).setOperationId(identity.operation)
        .setChecksumDigest(ByteString.copyFrom(identity.checksumDigest))
        .setSyncRequired(syncRequired).addAllLocal(local).addAllDelivered(delivered.values())
        .setAuthorityEpoch(authorityEpoch).setCancelled(cancelled);
    if (durability != null || reservation != null) {
      out.setDurableLength(getDurablePrefix())
          .setDurableDigest(ByteString.copyFrom(getDurableDigest()));
    }
    if (reservation != null) {
      out.setReservation(ByteString.copyFrom(reservation.toBytes()));
    }
    byte[] bytes = out.build().toByteArray();
    if (bytes.length > MAX_ENCODED_LENGTH) {
      throw new IOException("Async block record exceeds bounded metadata size");
    }
    return bytes;
  }

  public static DatacenterAsyncBlockRecord fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized async block record");
    }
    DatacenterAsyncBlockRecordProto in = DatacenterAsyncBlockRecordProto.parseFrom(bytes);
    if ((in.getFormatVersion() != VERSION && in.getFormatVersion() != 2)
        || (in.getFormatVersion() == 2) != (in.hasDurableLength() && in.hasDurableDigest())
        || (in.getFormatVersion() == VERSION && (in.hasDurableLength() || in.hasDurableDigest()
            || in.hasReservation()))
        || !in.getUnknownFields().asMap().isEmpty()
        || !in.getBlockPoolIdBytes().isValidUtf8() || !in.getOperationIdBytes().isValidUtf8()) {
      throw new IOException("Unsupported async block record format");
    }
    DatacenterAsyncContract contract = DatacenterAsyncContract.fromBytes(
        in.getContract().toByteArray());
    Identity id = new Identity(in.getFileId(), new ExtendedBlock(in.getBlockPoolId(),
        in.getBlockId(), in.getLength(), in.getGenerationStamp()), in.getSealEpoch(),
        in.getOperationId(), digest(contract), in.getChecksumDigest().toByteArray());
    List<Replica> local = new ArrayList<>();
    Map<String, Replica> remote = new LinkedHashMap<>();
    for (Replica source : in.getLocalList()) {
      local.add(validateReplica(id, source));
    }
    for (Replica target : in.getDeliveredList()) {
      Replica valid = validateReplica(id, target);
      if (remote.putIfAbsent(valid.getDatanodeUuid(), valid) != null) {
        throw new IOException("Duplicate committed async target DataNode");
      }
    }
    return new DatacenterAsyncBlockRecord(contract, id, in.getReplication(), in.getSyncRequired(),
        local, remote, in.getAuthorityEpoch(), in.getCancelled(), in.getFormatVersion() == 2
            ? new Durability(in.getDurableLength(), in.getDurableDigest().toByteArray()) : null,
        in.hasReservation() ? DatacenterAsyncBacklog.Reservation.fromBytes(
            in.getReservation().toByteArray()) : null);
  }

  private static Replica validateReplica(Identity id, Replica value) throws IOException {
    if (!value.getUnknownFields().asMap().isEmpty() || !value.getDatanodeUuidBytes().isValidUtf8()
        || !value.getStorageIdBytes().isValidUtf8() || !value.getRackBytes().isValidUtf8()
        || !value.getDatacenterBytes().isValidUtf8()) {
      throw new IOException("Invalid async replica metadata");
    }
    return new Evidence(id, value.getDatanodeUuid(), value.getStorageId(), value.getRack(),
        value.getDatacenter(), value.getGrantEpoch(), value.getSynced()).replica;
  }

  private boolean knownSite(String dc) {
    return contract.getPrimaryDatacenter().equals(dc)
        || contract.getRemoteDatacenters().contains(dc);
  }

  public static byte[] digest(DatacenterAsyncContract contract) throws IOException {
    if (contract == null) {
      throw new IOException("Missing async contract");
    }
    try {
      return MessageDigest.getInstance("SHA-256").digest(contract.toBytes());
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IOException("SHA-256 required for async contracts", unavailable);
    }
  }

  private static boolean label(String value) {
    return value != null && !value.isEmpty() && value.length() <= 256
        && value.equals(value.trim());
  }
}
