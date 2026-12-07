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
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.net.Node;
import org.apache.hadoop.net.NodeBase;

/**
 * Select local storage for a fresh writer or a writer with surviving replicas.
 * The caller must reserve capacity and authenticate current DN capabilities
 * before issuing any writable block token. Ordinary allocation never calls here.
 */
final class DatacenterAsyncPipelinePlacement extends BlockPlacementPolicyDefault {
  private final DatacenterAsyncContract contract;
  private final Map<String, String> rackMap;

  DatacenterAsyncPipelinePlacement(DatacenterAsyncContract contract, Map<String, String> rackMap) {
    this.contract = contract;
    this.rackMap = rackMap;
  }

  @Override
  protected int[] getMaxNodesPerRack(int chosen, int additional) {
    // Native balancing sees remote racks, which cannot participate in this
    // pipeline. Explicit K below enforces diversity; permit L on one rack if K=1.
    return new int[]{additional, contract.getLocalMinimum()};
  }

  private boolean local(DatanodeDescriptor node) {
    return contract.getPrimaryDatacenter().equals(
        rackMap.get(NodeBase.normalize(node.getNetworkLocation())));
  }

  DatanodeStorageInfo[] replace(String src, List<DatanodeStorageInfo> retained, Set<Node> excluded,
      long size, BlockStoragePolicy policy, Predicate<DatanodeDescriptor> ready)
      throws IOException {
    if (retained == null || retained.isEmpty() || retained.size() >= contract.getLocalMinimum()) {
      throw new IOException("Replacement requires surviving storage and a vacant position");
    }
    return select(src, null, excluded, size, policy, EnumSet.noneOf(AddBlockFlag.class),
        ready, retained);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  DatanodeStorageInfo[] select(String src, Node writer, Set<Node> excluded, long size,
      BlockStoragePolicy policy, EnumSet<AddBlockFlag> flags,
      Predicate<DatanodeDescriptor> ready, List<DatanodeStorageInfo> retained)
      throws IOException {
    if (ready == null || policy == null || flags == null || size <= 0) {
      throw new IOException("Missing async local pipeline admission inputs");
    }
    Set<Node> rejected = excluded == null ? new HashSet<>() : new HashSet<>(excluded);
    for (Node node : clusterMap.getLeaves(NodeBase.ROOT)) {
      DatanodeDescriptor dn = (DatanodeDescriptor) node;
      // Do not query readiness of a remote node: remote availability is not
      // an allocation dependency. This predicate is server-owned, never client evidence.
      if (!local(dn) || !dn.isAlive() || !dn.isInService() || !ready.test(dn)) {
        rejected.add(dn);
      }
    }
    List<DatanodeStorageInfo> result = new ArrayList<>(retained);
    Set<String> racks = new HashSet<>();
    for (DatanodeStorageInfo target : result) {
      if (target == null || rejected.contains(target.getDatanodeDescriptor())) {
        throw new IOException("Replacement requires eligible retained storage");
      }
      var dn = target.getDatanodeDescriptor();
      if (!clusterMap.contains(dn) || dn.getStorageInfo(target.getStorageID()) != target) {
        throw new IOException("Replacement retained storage is no longer registered");
      }
      racks.add(NodeBase.normalize(dn.getNetworkLocation()));
    }
    validateLocalStorages(result, ready);
    if (!retained.isEmpty() && contract.getLocalRackMinimum() - racks.size()
        > contract.getLocalMinimum() - retained.size()) {
      throw new IOException("Replacement cannot restore local rack diversity");
    }
    while (result.size() < contract.getLocalMinimum()) {
      Set<Node> step = new HashSet<>(rejected);
      if (racks.size() < contract.getLocalRackMinimum()) {
        for (Node node : clusterMap.getLeaves(NodeBase.ROOT)) {
          if (racks.contains(NodeBase.normalize(node.getNetworkLocation()))) {
            step.add(node);
          }
        }
      }
      DatanodeStorageInfo[] selected = super.chooseTarget(src, 1, writer, result, false,
          step, size, policy, flags);
      if (selected.length != 1) {
        throw new IOException("Insufficient eligible local DN/racks for async pipeline");
      }
      result.add(selected[0]);
      racks.add(NodeBase.normalize(selected[0].getDatanodeDescriptor().getNetworkLocation()));
    }
    validateLocalStorages(result, ready);
    if (racks.size() < contract.getLocalRackMinimum()) {
      throw new IOException("Async pipeline lost its local rack floor");
    }
    if (!retained.isEmpty()) {
      return result.toArray(DatanodeStorageInfo.EMPTY_ARRAY);
    }
    Node start = writer instanceof DatanodeDescriptor ? writer
        : result.get(0).getDatanodeDescriptor();
    return getPipeline(start, result.toArray(DatanodeStorageInfo.EMPTY_ARRAY));
  }

  private void validateLocalStorages(List<DatanodeStorageInfo> storages,
      Predicate<DatanodeDescriptor> ready) throws IOException {
    Set<String> identities = new HashSet<>();
    for (DatanodeStorageInfo target : storages) {
      DatanodeDescriptor dn = target.getDatanodeDescriptor();
      if (!local(dn) || !dn.isAlive() || !dn.isInService() || !ready.test(dn)
          || dn.getDatanodeUuid() == null || !identities.add(dn.getDatanodeUuid())
          || target.getState() != DatanodeStorage.State.NORMAL
          || target.getStorageType() == StorageType.PROVIDED
          || target.getStorageType().isTransient()) {
        throw new IOException("Async pipeline lost its eligible local DN floor");
      }
    }
  }
}
