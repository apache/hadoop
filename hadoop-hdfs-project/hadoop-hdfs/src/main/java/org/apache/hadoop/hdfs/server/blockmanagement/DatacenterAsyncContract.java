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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterFilePolicyProto;
import org.apache.hadoop.net.NodeBase;

/**
 * Preparatory immutable async format. No inode attachment or admission path.
 * Native DatacenterFilePolicy.fromBytes intentionally rejects this format.
 * Successful decoding is never authority to allocate, ACK, recover or publish.
 */
@InterfaceAudience.Private
public final class DatacenterAsyncContract {
  public static final int FORMAT_VERSION = 2;
  public static final String ENABLED_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_ENABLED;
  public static final String LOCAL_RACK_MINIMUM_KEY =
      "dfs.namenode.datacenter.async.local-rack-minimum";
  public static final String HFLUSH_SYNC_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_HFLUSH_SYNC;
  public static final String BACKLOG_BYTES_KEY = DatacenterConfigKeys.NAMENODE_ASYNC_BACKLOG_BYTES;
  public static final String BACKLOG_BLOCKS_KEY =
      DatacenterConfigKeys.NAMENODE_ASYNC_BACKLOG_BLOCKS;

  public enum Strategy {
    CONFIRMED_PREFIX, ROLLOVER, SEAL_ON_FLUSH
  }

  private final DatacenterFilePolicy placement;
  private final int localRackMinimum;
  private final Strategy strategy;
  private final long rolloverBytes;
  private final long rolloverMillis;
  private final boolean hflushLocalSync;

  private DatacenterAsyncContract(DatacenterFilePolicy placement, int racks, Strategy strategy,
      long rolloverBytes, long rolloverMillis, boolean hflushLocalSync) throws IOException {
    if (placement == null || racks < 1 || racks > placement.getLocalMinimum()
        || strategy == null || rolloverBytes < 0 || rolloverMillis < 0
        || (strategy == Strategy.ROLLOVER ? rolloverBytes == 0 && rolloverMillis == 0
            : rolloverBytes != 0 || rolloverMillis != 0)) {
      throw new IOException("Invalid immutable async contract requirements/strategy");
    }
    this.placement = placement;
    this.localRackMinimum = racks;
    this.strategy = strategy;
    this.rolloverBytes = rolloverBytes;
    this.rolloverMillis = rolloverMillis;
    this.hflushLocalSync = hflushLocalSync;
  }

  public static DatacenterAsyncContract create(DatacenterFilePolicy placement, int racks,
      Strategy strategy, long rolloverBytes, long rolloverMillis, boolean hflushLocalSync)
      throws IOException {
    DatacenterAsyncContract contract = new DatacenterAsyncContract(placement, racks, strategy,
        rolloverBytes, rolloverMillis, hflushLocalSync);
    contract.toBytes();
    return contract;
  }

  public byte[] toBytes() throws IOException {
    byte[] bytes = DatacenterFilePolicyProto.newBuilder().setFormatVersion(FORMAT_VERSION)
        .setMode(DatacenterFilePolicyProto.Mode.LOCAL_ASYNC)
        .setPrimaryDatacenter(placement.getPrimaryDatacenter())
        .setLocalMinimum(placement.getLocalMinimum())
        .addAllRemoteDatacenters(placement.getRemoteDatacenters())
        .setLocalRackMinimum(localRackMinimum)
        .setDeliveryStrategy(DatacenterFilePolicyProto.DeliveryStrategy.valueOf(strategy.name()))
        .setRolloverBytes(rolloverBytes).setRolloverMillis(rolloverMillis)
        .setHflushLocalSync(hflushLocalSync).build().toByteArray();
    if (bytes.length > DatacenterFilePolicy.MAX_ENCODED_LENGTH) {
      throw new IOException("Async contract exceeds bounded profile size");
    }
    return bytes;
  }

  public static DatacenterAsyncContract fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0
        || bytes.length > DatacenterFilePolicy.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized async contract");
    }
    DatacenterFilePolicyProto proto = DatacenterFilePolicyProto.parseFrom(bytes);
    if (proto.getFormatVersion() != FORMAT_VERSION
        || proto.getMode() != DatacenterFilePolicyProto.Mode.LOCAL_ASYNC
        || !proto.hasLocalRackMinimum() || !proto.hasDeliveryStrategy()
        || !proto.hasRolloverBytes() || !proto.hasRolloverMillis() || !proto.hasHflushLocalSync()
        || !proto.getUnknownFields().asMap().isEmpty()
        || !proto.getPrimaryDatacenterBytes().isValidUtf8()) {
      throw new IOException("Unsupported or incomplete async contract");
    }
    List<String> remotes = new ArrayList<>();
    for (int i = 0; i < proto.getRemoteDatacentersCount(); i++) {
      if (!proto.getRemoteDatacentersBytes(i).isValidUtf8()) {
        throw new IOException("Invalid async contract UTF-8");
      }
      remotes.add(proto.getRemoteDatacenters(i));
    }
    DatacenterFilePolicy placement = DatacenterFilePolicy.synchronous(
        proto.getPrimaryDatacenter(), proto.getLocalMinimum(), remotes);
    return create(placement, proto.getLocalRackMinimum(),
        Strategy.valueOf(proto.getDeliveryStrategy().name()), proto.getRolloverBytes(),
        proto.getRolloverMillis(), proto.getHflushLocalSync());
  }

  /** Shape/native floor only; no remote liveness or implicit RF increase. */
  public void validateReplication(int replication, int nativeMinimum) throws IOException {
    if (nativeMinimum < 1 || nativeMinimum > Short.MAX_VALUE
        || placement.getLocalMinimum() < nativeMinimum) {
      throw new IOException("Async local ACK cannot undercut native minimum replication");
    }
    placement.validateReplication(replication);
  }

  /** Configured topology only. Eligible local DN floor is a separate runtime gate. */
  public void validateTopology(int replication, Map<String, String> rackMap) throws IOException {
    if (rackMap == null) {
      throw new IOException("Async contract requires explicit configured rack membership");
    }
    try {
      new DatacenterReplicaRequirements(placement.getPrimaryDatacenter(), replication,
          placement.getLocalMinimum(), placement.getRemoteDatacenters(), rackMap);
      Set<String> primaryRacks = new HashSet<>();
      for (Map.Entry<String, String> entry : rackMap.entrySet()) {
        if (placement.getPrimaryDatacenter().equals(entry.getValue().trim())) {
          primaryRacks.add(NodeBase.normalize(entry.getKey()));
        }
      }
      if (primaryRacks.size() < localRackMinimum) {
        throw new IllegalArgumentException("Insufficient configured primary racks");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid topology for immutable async contract", invalid);
    }
  }

  public String getPrimaryDatacenter() {
    return placement.getPrimaryDatacenter();
  }
  public int getLocalMinimum() {
    return placement.getLocalMinimum();
  }
  public List<String> getRemoteDatacenters() {
    return placement.getRemoteDatacenters();
  }
  public int getLocalRackMinimum() {
    return localRackMinimum;
  }
  public Strategy getStrategy() {
    return strategy;
  }
  public long getRolloverBytes() {
    return rolloverBytes;
  }
  public long getRolloverMillis() {
    return rolloverMillis;
  }
  public boolean isHflushLocalSync() {
    return hflushLocalSync;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof DatacenterAsyncContract)) {
      return false;
    }
    DatacenterAsyncContract that = (DatacenterAsyncContract) other;
    return placement.equals(that.placement) && localRackMinimum == that.localRackMinimum
        && strategy == that.strategy && rolloverBytes == that.rolloverBytes
        && rolloverMillis == that.rolloverMillis && hflushLocalSync == that.hflushLocalSync;
  }

  @Override
  public int hashCode() {
    return Objects.hash(placement, localRackMinimum, strategy, rolloverBytes, rolloverMillis,
        hflushLocalSync);
  }
}
