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

import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.util.StripedBlockUtil;
import org.apache.hadoop.net.Node;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

class ErasureCodingWork extends BlockReconstructionWork {
  private final byte[] liveBlockIndices;
  private final byte[] liveBusyBlockIndices;
  private final byte[] excludeReconstructedIndices;
  private final String blockPoolId;
  // Whether to prefer EC reconstruction over copying individual internal
  // blocks when decommissioning or entering-maintenance nodes hold the
  // replicas of a striped block group.
  private final boolean preferEcReconstruct;
  private List<DatanodeStorageInfo> placementStorages;

  public ErasureCodingWork(String blockPoolId, BlockInfo block,
      BlockCollection bc,
      DatanodeDescriptor[] srcNodes,
      List<DatanodeDescriptor> containingNodes,
      List<DatanodeStorageInfo> liveReplicaStorages,
      int additionalReplRequired, int priority,
      byte[] liveBlockIndices, byte[] liveBusyBlockIndices,
      byte[] excludeReconstrutedIndices, boolean preferEcReconstruct) {
    super(block, bc, srcNodes, containingNodes,
        liveReplicaStorages, additionalReplRequired, priority);
    this.blockPoolId = blockPoolId;
    this.liveBlockIndices = liveBlockIndices;
    this.liveBusyBlockIndices = liveBusyBlockIndices;
    this.excludeReconstructedIndices = excludeReconstrutedIndices;
    this.preferEcReconstruct = preferEcReconstruct;
    LOG.debug("Creating an ErasureCodingWork to {} reconstruct ",
        block);
  }

  byte[] getLiveBlockIndices() {
    return liveBlockIndices;
  }

  /** Use the same reported copies as placement verification when choosing relief. */
  void setPlacementStorages(List<DatanodeStorageInfo> storages) {
    placementStorages = storages;
  }

  @Override
  void chooseTargets(BlockPlacementPolicy blockplacement,
      BlockStoragePolicySuite storagePolicySuite,
      Set<Node> excludedNodes) {
    // TODO: new placement policy for EC considering multiple writers
    DatanodeStorageInfo[] chosenTargets = null;
    // HDFS-14720. If the block is deleted, the block size will become
    // BlockCommand.NO_ACK (LONG.MAX_VALUE) . This kind of block we don't need
    // to send for replication or reconstruction
    if (!getBlock().isDeleted()) {
      chosenTargets = blockplacement.chooseTarget(
          getSrcPath(), getAdditionalReplRequired(), getSrcNodes()[0],
          getLiveReplicaStorages(), false, excludedNodes, getBlockSize(),
          storagePolicySuite.getPolicy(getStoragePolicyID()), null);
    } else {
      LOG.warn("ErasureCodingWork could not need choose targets for {}", getBlock());
    }
    setTargets(chosenTargets);
  }

  /**
   * @return true if the current source nodes cover all the internal blocks.
   * I.e., we only need to have more racks.
   */
  private boolean hasAllInternalBlocks() {
    final BlockInfoStriped block = (BlockInfoStriped) getBlock();
    if (liveBlockIndices.length
        + liveBusyBlockIndices.length < block.getRealTotalBlockNum()) {
      return false;
    }
    BitSet bitSet = new BitSet(block.getTotalBlockNum());
    for (byte index : liveBlockIndices) {
      bitSet.set(index);
    }
    for (byte busyIndex: liveBusyBlockIndices) {
      bitSet.set(busyIndex);
    }
    for (int i = 0; i < block.getRealDataBlockNum(); i++) {
      if (!bitSet.get(i)) {
        return false;
      }
    }
    for (int i = block.getDataBlockNum(); i < block.getTotalBlockNum(); i++) {
      if (!bitSet.get(i)) {
        return false;
      }
    }
    return true;
  }

  /**
   * We have all the internal blocks but not enough racks. Thus we do not need
   * to do decoding but only simply make an extra copy of an internal block. In
   * this scenario, use this method to choose the source datanode for simple
   * replication.
   * @return The index of the source datanode.
   */
  private int chooseSource4SimpleReplication() {
    Map<String, List<Integer>> map = new HashMap<>();
    for (int i = 0; i < getSrcNodes().length; i++) {
      final String rack = getSrcNodes()[i].getNetworkLocation();
      List<Integer> dnList = map.get(rack);
      if (dnList == null) {
        dnList = new ArrayList<>();
        map.put(rack, dnList);
      }
      dnList.add(i);
    }
    List<Integer> max = null;
    for (Map.Entry<String, List<Integer>> entry : map.entrySet()) {
      if (max == null || entry.getValue().size() > max.size()) {
        max = entry.getValue();
      }
    }
    assert max != null;
    return max.get(0);
  }

  /**
   * Assign an index to each useful target, updating the planned placement after
   * every assignment. A copy must relieve an over-budget rack or occupy a rack
   * the group does not yet use. Targets that cannot improve placement are unused.
   */
  private DatanodeStorageInfo[] addPlacementRelievingCopies(
      DatanodeStorageInfo[] targets, BlockInfoStriped block) {
    Map<Byte, Set<String>> domainsPerIndex = new HashMap<>();
    for (DatanodeStorageInfo storage : placementStorages) {
      byte index = block.getStorageBlockIndex(storage);
      if (index >= 0) {
        domainsPerIndex.computeIfAbsent(index, k -> new HashSet<>())
            .add(storage.getDatanodeDescriptor().getNetworkLocation());
      }
    }
    List<DatanodeStorageInfo> used = new ArrayList<>();
    for (DatanodeStorageInfo target : targets) {
      String rack = target.getDatanodeDescriptor().getNetworkLocation();
      Set<String> occupied = new HashSet<>();
      domainsPerIndex.values().forEach(occupied::addAll);
      Map<String, Integer> soleCopies =
          BlockPlacementPolicyErasureCoding.soleCopiesPerDomain(domainsPerIndex);
      int bestSource = -1;
      int bestScore = 0;
      for (int i = 0; i < getSrcNodes().length; i++) {
        Set<String> domains = domainsPerIndex.get(liveBlockIndices[i]);
        if (domains == null || domains.contains(rack)) {
          continue;
        }
        int score = 0;
        if (domains.size() == 1) {
          int exposure = soleCopies.get(domains.iterator().next());
          if (exposure > block.getParityBlockNum()) {
            score = 2 + exposure;
          } else if (!occupied.contains(rack) && exposure > 1) {
            score = 2;
          }
        }
        if (score == 0 && !occupied.contains(rack)) {
          score = 1;
        }
        if (score > bestScore || (score > 0 && score == bestScore
            && !getSrcNodes()[bestSource].isInService()
            && getSrcNodes()[i].isInService())) {
          bestScore = score;
          bestSource = i;
        }
      }
      if (bestSource >= 0) {
        createReplicationWork(bestSource, target);
        used.add(target);
        domainsPerIndex.get(liveBlockIndices[bestSource]).add(rack);
      }
    }
    return used.toArray(new DatanodeStorageInfo[0]);
  }

  @Override
  boolean addTaskToDatanode(NumberReplicas numberReplicas) {
    final DatanodeStorageInfo[] targets = getTargets();
    assert targets.length > 0;
    BlockInfoStriped stripedBlk = (BlockInfoStriped) getBlock();
    boolean flag = true;

    // Some branches below give work to only some of the chosen targets; the
    // targets are trimmed to those so that pending reconstruction only waits
    // for copies that were actually requested.
    if (hasNotEnoughRack()) {
      if (placementStorages != null) {
        setTargets(addPlacementRelievingCopies(targets, stripedBlk));
        flag = getTargets().length > 0;
      } else {
        // Location-only policies need one copy on an additional rack.
        int sourceIndex = chooseSource4SimpleReplication();
        createReplicationWork(sourceIndex, targets[0]);
        setTargets(Arrays.copyOf(targets, 1));
      }
    } else if ((numberReplicas.decommissioning() > 0 ||
        numberReplicas.liveEnteringMaintenanceReplicas() > 0) &&
        hasAllInternalBlocks()) {
      // All the internal blocks are available, but some of them are on
      // decommissioning or entering-maintenance nodes. Prefer scheduling a
      // full EC reconstruction using only the in-service nodes, so that the
      // leaving-service nodes do not become the bottleneck of the data
      // recovery. Fall back to copying the individual internal blocks from
      // the leaving-service nodes if the in-service nodes do not hold
      // enough distinct blocks for reconstruction.
      if (preferEcReconstruct &&
          reconstructFromInServiceNodes(stripedBlk, targets)) {
        setTargets(Arrays.copyOf(targets, 1));
      } else {
        List<Integer> leavingServiceSources = findLeavingServiceSources();
        // Each eligible leaving-service source uses at most one target.
        final int num = Math.min(leavingServiceSources.size(), targets.length);
        if (num == 0) {
          flag = false;
        }
        for (int i = 0; i < num; i++) {
          createReplicationWork(leavingServiceSources.get(i), targets[i]);
        }
        setTargets(Arrays.copyOf(targets, num));
      }
    } else {
      targets[0].getDatanodeDescriptor().addBlockToBeErasureCoded(
          new ExtendedBlock(blockPoolId, stripedBlk), getSrcNodes(), targets,
          liveBlockIndices, excludeReconstructedIndices, stripedBlk.getErasureCodingPolicy());
    }
    return flag;
  }

  /**
   * Try to schedule a full EC reconstruction task for the given striped
   * block group using only the in-service source nodes.
   *
   * @return true if the reconstruction task has been scheduled; false if
   *         the distinct blocks held by in-service nodes are not enough
   *         for reconstruction, in which case the caller should fall back
   *         to replicating individual internal blocks from the
   *         leaving-service nodes.
   */
  private boolean reconstructFromInServiceNodes(BlockInfoStriped stripedBlk,
      DatanodeStorageInfo[] targets) {
    final int minRequiredBlocks = stripedBlk.getRealDataBlockNum();
    final Map<Byte, DatanodeDescriptor> inServiceNodes =
        getUniqueInServiceNodesMap();
    if (inServiceNodes.size() < minRequiredBlocks) {
      LOG.info("Cannot reconstruct block group {} from in-service nodes: " +
          "only {} in-service blocks available but {} required, falling " +
          "back to replication from leaving-service nodes.",
          stripedBlk, inServiceNodes.size(), minRequiredBlocks);
      return false;
    }
    final byte[] indicesForReconstruct = new byte[inServiceNodes.size()];
    final DatanodeDescriptor[] inServiceSrcNodes =
        new DatanodeDescriptor[inServiceNodes.size()];
    int idx = 0;
    for (Map.Entry<Byte, DatanodeDescriptor> entry
        : inServiceNodes.entrySet()) {
      indicesForReconstruct[idx] = entry.getKey();
      inServiceSrcNodes[idx] = entry.getValue();
      idx++;
    }
    LOG.info("Scheduling EC reconstruction for block group {} using " +
        "in-service nodes only: sources={}, indices={}, target={}",
        stripedBlk, Arrays.toString(inServiceSrcNodes),
        Arrays.toString(indicesForReconstruct),
        targets[0].getDatanodeDescriptor());
    targets[0].getDatanodeDescriptor().addBlockToBeErasureCoded(
        new ExtendedBlock(blockPoolId, stripedBlk), inServiceSrcNodes,
        targets, indicesForReconstruct, excludeReconstructedIndices,
        stripedBlk.getErasureCodingPolicy());
    return true;
  }

  /**
   * @return a map from the distinct internal block indices held by
   *         in-service source nodes to the nodes holding them.
   */
  private Map<Byte, DatanodeDescriptor> getUniqueInServiceNodesMap() {
    final Map<Byte, DatanodeDescriptor> map = new HashMap<>();
    for (int i = 0; i < getSrcNodes().length; i++) {
      final DatanodeDescriptor dn = getSrcNodes()[i];
      if (dn.isInService()) {
        final byte index = liveBlockIndices[i];
        final DatanodeDescriptor prev = map.putIfAbsent(index, dn);
        if (prev != null) {
          LOG.warn("Block index {} of block group {} is held by both {} " +
              "and {}; ignoring the duplicate node.",
              index, getBlock(), prev, dn);
        }
      }
    }
    return map;
  }

  private void createReplicationWork(int sourceIndex,
      DatanodeStorageInfo target) {
    BlockInfoStriped stripedBlk = (BlockInfoStriped) getBlock();
    final byte blockIndex = liveBlockIndices[sourceIndex];
    final DatanodeDescriptor source = getSrcNodes()[sourceIndex];
    final long internBlkLen = StripedBlockUtil.getInternalBlockLength(
        stripedBlk.getNumBytes(), stripedBlk.getCellSize(),
        stripedBlk.getDataBlockNum(), blockIndex);
    final Block targetBlk = new Block(stripedBlk.getBlockId() + blockIndex,
        internBlkLen, stripedBlk.getGenerationStamp());
    source.addECBlockToBeReplicated(targetBlk,
        new DatanodeStorageInfo[] {target});
    LOG.debug("Add replication task from source {} to "
        + "target {} for EC block {}", source, target, targetBlk);
  }

  private List<Integer> findLeavingServiceSources() {
    // Mark the block in normal node.
    BlockInfoStriped block = (BlockInfoStriped)getBlock();
    BitSet bitSet = new BitSet(block.getRealTotalBlockNum());
    for (int i = 0; i < getSrcNodes().length; i++) {
      if (getSrcNodes()[i].isInService()) {
        bitSet.set(liveBlockIndices[i]);
      }
    }
    // If the block is on the node which is decommissioning or
    // entering_maintenance, and it doesn't exist on other normal nodes,
    // we just add the node into source list.
    List<Integer> srcIndices = new ArrayList<>();
    for (int i = 0; i < getSrcNodes().length; i++) {
      if ((getSrcNodes()[i].isDecommissionInProgress() ||
          (getSrcNodes()[i].isEnteringMaintenance() &&
          getSrcNodes()[i].isAlive())) &&
          !bitSet.get(liveBlockIndices[i])) {
        srcIndices.add(i);
      }
    }
    return srcIndices;
  }
}
