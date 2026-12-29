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

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;

/**
 * A block placement policy for erasure-coded (striped) block groups.
 * <p>
 * An erasure coding scheme is a maximum-distance-separable code: a block group
 * with {@code d} internal blocks that tolerates the loss of up to {@code N} of
 * them can be reconstructed from any {@code d - N} survivors. Data and parity
 * internal blocks are interchangeable for this purpose, so this policy tracks
 * neither separately and applies a single durability rule to all of them:
 * after any one failure domain is lost, enough internal blocks must remain to
 * reconstruct the group.
 * <p>
 * Expressed per failure domain, the rule is that no domain may hold more than
 * {@code N} internal blocks that exist <em>only</em> within it, where {@code N}
 * is the number of internal blocks the scheme can lose (its parity count).
 * Repair copies at-risk indices to other racks; excess deletion preserves
 * copies until they can be reclaimed without weakening the placement.
 * <p>
 * This policy is opt-in through {@code dfs.block.placement.ec.classname}.
 * Index-aware repair applies only when the cluster meets the EC policy's
 * documented minimum rack count. Smaller topologies retain location-only
 * placement checks, without requiring permanent copies to obtain rack safety.
 * <p>
 * Target selection is inherited from {@link
 * BlockPlacementPolicyRackFaultTolerant}, which spreads internal blocks across
 * as many domains as possible; the durability guarantee itself is enforced by
 * the index-aware {@link #verifyBlockPlacement} below together with the
 * durability-aware excess-block handling in the block manager.
 */
@InterfaceAudience.Private
public class BlockPlacementPolicyErasureCoding
    extends BlockPlacementPolicyRackFaultTolerant {

  @Override
  public boolean isEcRackFaultToleranceEnabled(ErasureCodingPolicy ecPolicy) {
    int parity = ecPolicy.getNumParityUnits();
    int width = ecPolicy.getNumDataUnits() + parity;
    return clusterMap.getNumOfNonEmptyRacks() >= (width + parity - 1) / parity;
  }

  @Override
  public BlockPlacementStatus verifyBlockPlacement(DatanodeInfo[] locs,
      byte[] indices, int totalInternalBlocks, ErasureCodingPolicy ecPolicy) {
    if (!isEcRackFaultToleranceEnabled(ecPolicy)) {
      return verifyBlockPlacement(locs, totalInternalBlocks);
    }
    return verifyBlockPlacement(locs, indices, totalInternalBlocks,
        ecPolicy.getNumParityUnits());
  }

  /**
   * Evaluate the rack-loss model using the internal block index each location
   * holds. The public entry point checks topology eligibility first.
   * <p>
   * This enforces both a rack-spreading requirement (the group occupies as many
   * failure domains as it can) and a per-failure-domain durability requirement.
   * For the latter,
   * for every internal-block index the set of failure domains that hold a copy
   * is collected. An index counts against a domain only when that domain holds
   * the sole copy of it; an index that has been duplicated into a second domain
   * can no longer be lost by the failure of either one and so counts against
   * neither. The durability requirement is met when no domain holds more than
   * {@code maxLossesPerDomain} such sole-copy internal blocks.
   *
   * @param locs the locations holding internal blocks of the group
   * @param blockIndices the reported internal-block index at the corresponding
   *          position in {@code locs}
   * @param totalInternalBlocks the number of internal blocks in the group,
   *          used for the inherited rack-spreading check
   * @param maxLossesPerDomain the number of internal blocks the scheme can lose,
   *          i.e. the parity count, which is the most a single failure domain
   *          may hold uniquely
   */
  BlockPlacementStatusErasureCoding verifyBlockPlacement(
      DatanodeInfo[] locs, byte[] blockIndices, int totalInternalBlocks,
      int maxLossesPerDomain) {
    String[] domains = locs == null ? new String[0] : reportedDomains(locs);
    return verifyPlacement(domains, blockIndices, totalInternalBlocks,
        maxLossesPerDomain);
  }

  /**
   * {@link #verifyBlockPlacement(DatanodeInfo[], byte[], int, int)} for a
   * placement given as the failure domain of each location.
   */
  BlockPlacementStatusErasureCoding verifyPlacement(String[] domains,
      byte[] blockIndices, int totalInternalBlocks, int maxLossesPerDomain) {
    Map<Byte, Set<String>> domainsPerIndex =
        observedDomainsPerIndex(domains, blockIndices);
    if (domainsPerIndex == null) {
      return BlockPlacementStatusErasureCoding.unverifiable(
          "Cannot verify EC placement: locations and reported indices are invalid");
    }
    if (!clusterMap.hasClusterEverBeenMultiRack()) {
      // With a single failure domain no placement can survive its loss, so
      // neither requirement can be improved; report it as satisfied to avoid
      // endless reconstruction, matching the convention of other policies.
      return new BlockPlacementStatusErasureCoding(
          new BlockPlacementStatusDefault(1, 1, 1), new HashMap<>(),
          maxLossesPerDomain);
    }
    final BlockPlacementStatus rackSpreadStatus =
        verifyRackSpread(domains, totalInternalBlocks);

    return new BlockPlacementStatusErasureCoding(rackSpreadStatus,
        soleCopiesPerDomain(domainsPerIndex),
        maxLossesPerDomain);
  }

  /**
   * For each failure domain, the number of internal blocks whose copies are
   * all within it, given the domains holding each internal block.
   */
  static Map<String, Integer> soleCopiesPerDomain(
      Map<Byte, Set<String>> domainsPerIndex) {
    Map<String, Integer> soleCopies = new HashMap<>();
    for (Set<String> domains : domainsPerIndex.values()) {
      if (domains.size() == 1) {
        soleCopies.merge(domains.iterator().next(), 1, Integer::sum);
      }
    }
    return soleCopies;
  }

  /**
   * Whether an observed placement has lost protection relative to another:
   * fewer distinct internal blocks are available, fewer required racks are
   * occupied, or a rack loss leaves a larger deficit of surviving indices.
   * Missing indices consume the parity budget just as indices lost with a
   * rack do. Duplicate copies count only once towards availability.
   *
   * This comparison accepts only reported internal-block indices. Proposed
   * targets are planning estimates and must not authorize deletion. Its
   * per-rack deficits are not a repair-copy count: reconstructing one missing
   * index can improve several racks at once.
   */
  @Override
  public boolean isPlacementLessSafe(DatanodeInfo[] locs, byte[] indices,
      DatanodeInfo[] otherLocs, byte[] otherIndices, int totalInternalBlocks,
      int maxLossesPerDomain) {
    return isPlacementLessSafe(reportedDomains(locs), indices,
        reportedDomains(otherLocs), otherIndices, totalInternalBlocks,
        maxLossesPerDomain);
  }

  boolean isPlacementLessSafe(String[] domains, byte[] indices,
      String[] otherDomains, byte[] otherIndices, int totalInternalBlocks,
      int maxLossesPerDomain) {
    Map<Byte, Set<String>> current = observedDomainsPerIndex(domains, indices);
    Map<Byte, Set<String>> other =
        observedDomainsPerIndex(otherDomains, otherIndices);
    if (current == null || other == null) {
      return true;
    }
    int missing = totalInternalBlocks - current.size();
    int otherMissing = totalInternalBlocks - other.size();
    if (missing < 0 || otherMissing < 0) {
      LOG.warn("Refusing EC placement change: more distinct indices than the "
          + "expected {} internal blocks (before {}, after {})",
          totalInternalBlocks, other.size(), current.size());
      return true;
    }
    if (missing > otherMissing
        || verifyRackSpread(domains, totalInternalBlocks)
            .getAdditionalReplicasRequired()
            > verifyRackSpread(otherDomains, totalInternalBlocks)
                .getAdditionalReplicasRequired()) {
      return true;
    }
    Map<String, Integer> sole = soleCopiesPerDomain(current);
    Map<String, Integer> otherSole = soleCopiesPerDomain(other);
    for (Map.Entry<String, Integer> entry : sole.entrySet()) {
      int deficit = Math.max(0,
          missing + entry.getValue() - maxLossesPerDomain);
      int otherDeficit = Math.max(0,
          otherMissing + otherSole.getOrDefault(entry.getKey(), 0)
              - maxLossesPerDomain);
      if (deficit > otherDeficit) {
        return true;
      }
    }
    return false;
  }

  private static Map<Byte, Set<String>> observedDomainsPerIndex(
      String[] domains, byte[] indices) {
    if (domains == null || indices == null || domains.length != indices.length) {
      LOG.warn("Cannot evaluate EC placement: each location must have a "
          + "reported internal-block index");
      return null;
    }
    Map<Byte, Set<String>> result = new HashMap<>();
    for (int i = 0; i < indices.length; i++) {
      if (indices[i] < 0 || domains[i] == null) {
        LOG.warn("Cannot evaluate EC placement: invalid reported index {} or "
            + "rack {} at location {}", indices[i], domains[i], i);
        return null;
      }
      result.computeIfAbsent(indices[i], k -> new HashSet<>()).add(domains[i]);
    }
    return result;
  }

  /** Null indicates a location whose rack cannot be established. */
  private static String[] reportedDomains(DatanodeInfo[] locs) {
    if (locs == null) {
      return null;
    }
    String[] domains = new String[locs.length];
    for (int i = 0; i < locs.length; i++) {
      if (locs[i] == null) {
        return null;
      }
      domains[i] = locs[i].getNetworkLocation();
    }
    return domains;
  }

  /** The failure domain of each of {@code storages}. */
  static String[] domainsOf(List<DatanodeStorageInfo> storages) {
    final String[] domains = new String[storages.size()];
    for (int i = 0; i < domains.length; i++) {
      domains[i] = storages.get(i).getDatanodeDescriptor().getNetworkLocation();
    }
    return domains;
  }

  /** The internal-block index of {@code block} each of {@code storages} holds. */
  static byte[] indicesOf(BlockInfoStriped block,
      List<DatanodeStorageInfo> storages) {
    final byte[] indices = new byte[storages.size()];
    for (int i = 0; i < indices.length; i++) {
      indices[i] = (byte) block.getStorageBlockIndex(storages.get(i));
    }
    return indices;
  }

  /**
   * The rack-spreading requirement: the group should occupy as many failure
   * domains as it can, i.e. {@code min(totalInternalBlocks, racks)}. The
   * additional replicas reported are the number of domains still missing, so a
   * group that occupies 2 of 3 racks needs exactly one more copy, not one per
   * internal block it would take to fill every rack.
   */
  private BlockPlacementStatus verifyRackSpread(String[] domains,
      int totalInternalBlocks) {
    Set<String> racks = new HashSet<>(Arrays.asList(domains));
    final int totalRacks = clusterMap.getNumOfNonEmptyRacks();
    final int requiredRacks = Math.min(totalInternalBlocks, totalRacks);
    return new BlockPlacementStatusDefault(racks.size(), requiredRacks,
        totalRacks);
  }
}
