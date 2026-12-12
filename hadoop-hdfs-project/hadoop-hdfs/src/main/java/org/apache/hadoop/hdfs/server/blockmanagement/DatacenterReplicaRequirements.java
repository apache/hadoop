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

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.net.NodeBase;

/**
 * Immutable requirements for a proposed replicated-block datacenter profile.
 * This verifier does not select targets, authorize ACKs or enable async writes.
 * The caller must supply eligible live replicas of the same block generation.
 */
final class DatacenterReplicaRequirements {
  private final String primary;
  private final int replication;
  private final int localMinimum;
  private final int localRackMinimum;
  private final Map<String, Integer> minimumByDatacenter;
  private final Map<String, String> datacenterByRack;

  DatacenterReplicaRequirements(String primary, int replication, int localMinimum,
      Collection<String> remoteDatacenters, Map<String, String> rackMapping) {
    this(primary, replication, localMinimum, 1, remoteDatacenters, rackMapping);
  }

  DatacenterReplicaRequirements(String primary, int replication, int localMinimum,
      int localRackMinimum, Collection<String> remoteDatacenters, Map<String, String> rackMapping) {
    if (localRackMinimum < 1 || localRackMinimum > localMinimum) {
      throw new IllegalArgumentException("Invalid primary rack minimum");
    }
    this.localRackMinimum = localRackMinimum;
    this.primary = label(primary);
    this.replication = replication;
    this.localMinimum = localMinimum;
    Map<String, Integer> minimum = minimums(this.primary, replication, localMinimum,
        remoteDatacenters);
    Map<String, String> normalized = new HashMap<>();
    for (Map.Entry<String, String> entry : rackMapping.entrySet()) {
      String rack = rack(entry.getKey());
      String dc = label(entry.getValue());
      String previous = normalized.putIfAbsent(rack, dc);
      if (previous != null && !previous.equals(dc)) {
        throw new IllegalArgumentException("Conflicting datacenters for rack " + rack);
      }
    }
    if (!new HashSet<>(normalized.values()).containsAll(minimum.keySet())) {
      throw new IllegalArgumentException(
          "Every required datacenter needs an explicit rack mapping");
    }
    minimumByDatacenter = Collections.unmodifiableMap(minimum);
    datacenterByRack = Collections.unmodifiableMap(normalized);
  }

  /** Shared shape validation; topology membership is validated separately. */
  static Map<String, Integer> minimums(String primary, int replication, int localMinimum,
      Collection<String> remoteDatacenters) {
    if (replication < 1 || replication > Short.MAX_VALUE || localMinimum < 1) {
      throw new IllegalArgumentException("Invalid replication or primary-local minimum");
    }
    Map<String, Integer> minimum = new LinkedHashMap<>();
    minimum.put(label(primary), localMinimum);
    for (String remote : remoteDatacenters) {
      String dc = label(remote);
      if (minimum.putIfAbsent(dc, 1) != null) {
        throw new IllegalArgumentException("Duplicate/primary remote datacenter " + dc);
      }
    }
    long required = (long) localMinimum + minimum.size() - 1;
    if (replication < required) {
      throw new IllegalArgumentException("RF=" + replication + " cannot cover primary minimum="
          + localMinimum + " and " + (minimum.size() - 1) + " remote datacenters; minimum RF="
          + required + ". Replication is never raised implicitly");
    }
    return minimum;
  }

  private static String label(String value) {
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Empty datacenter label");
    }
    return value.trim();
  }

  private static String rack(String value) {
    if (value == null || value.isEmpty() || !value.startsWith("/")) {
      throw new IllegalArgumentException("Rack must be an absolute topology path");
    }
    String result = NodeBase.normalize(value);
    if (result.isEmpty() || result.equals("/")) {
      throw new IllegalArgumentException("Topology root is not a rack");
    }
    return result;
  }

  private Map<String, Integer> countEligibleReplicas(DatanodeInfo[] replicas) {
    Map<String, String> observedRacks = new HashMap<>();
    Map<String, Integer> counts = new HashMap<>();
    for (DatanodeInfo node : replicas) {
      if (node == null || node.getDatanodeUuid() == null
          || node.getDatanodeUuid().isEmpty()) {
        throw new IllegalArgumentException("Replica must have a registered DataNode UUID");
      }
      String rack = rack(node.getNetworkLocation());
      String previous = observedRacks.putIfAbsent(node.getDatanodeUuid(), rack);
      if (previous != null) {
        if (!previous.equals(rack)) {
          throw new IllegalArgumentException("Conflicting racks for DataNode "
              + node.getDatanodeUuid());
        }
        continue; // Multiple storages on one DN are not independent replicas.
      }
      String dc = datacenterByRack.get(rack);
      if (dc != null) {
        counts.merge(dc, 1, Integer::sum);
      }
    }
    return counts;
  }

  BlockPlacementStatus verify(DatanodeInfo[] eligibleReplicas) {
    Map<String, Integer> counts = countEligibleReplicas(eligibleReplicas);
    java.util.Set<String> primaryRacks = new HashSet<>();
    for (DatanodeInfo node : eligibleReplicas) {
      String rack = rack(node.getNetworkLocation());
      if (primary.equals(datacenterByRack.get(rack))) {
        primaryRacks.add(rack);
      }
    }
    Map<String, Integer> missing = new LinkedHashMap<>();
    int siteDeficit = 0;
    for (Map.Entry<String, Integer> requirement : minimumByDatacenter.entrySet()) {
      int deficit = Math.max(0, requirement.getValue()
          - counts.getOrDefault(requirement.getKey(), 0));
      if (primary.equals(requirement.getKey())) {
        deficit = Math.max(deficit, Math.max(0, localRackMinimum - primaryRacks.size()));
      }
      if (deficit > 0) {
        missing.put(requirement.getKey(), deficit);
        siteDeficit += deficit;
      }
    }
    int knownReplicas = counts.values().stream().mapToInt(Integer::intValue).sum();
    int needed = Math.max(Math.max(0, replication - knownReplicas), siteDeficit);
    String error = needed == 0 ? null : "Datacenter placement requires " + needed
        + " additional eligible replicas; RF=" + replication + ", observed=" + counts
        + ", primary racks=" + primaryRacks.size() + "/" + localRackMinimum
        + ", missing=" + missing + "; unmapped racks do not count";
    return new BlockPlacementStatus() {
      @Override
      public boolean isPlacementPolicySatisfied() {
        return needed == 0;
      }

      @Override
      public String getErrorDescription() {
        return error;
      }

      @Override
      public int getAdditionalReplicasRequired() {
        return needed;
      }
    };
  }

  /** A local-count fact only: never treat it as a durable or authorized ACK. */
  boolean hasPrimaryMinimum(DatanodeInfo[] eligibleReplicas) {
    return countEligibleReplicas(eligibleReplicas).getOrDefault(primary, 0) >= localMinimum;
  }

  /** A removal is safe for this profile only if the remaining set satisfies it. */
  boolean canRemove(DatanodeInfo[] eligibleReplicas, String datanodeUuid) {
    if (datanodeUuid == null) {
      throw new IllegalArgumentException("Missing DataNode UUID to remove");
    }
    // Validate the original facts, including contradictory duplicate UUIDs.
    countEligibleReplicas(eligibleReplicas);
    return verify(java.util.Arrays.stream(eligibleReplicas)
        .filter(node -> !datanodeUuid.equals(node.getDatanodeUuid()))
        .toArray(DatanodeInfo[]::new)).isPlacementPolicySatisfied();
  }
}
