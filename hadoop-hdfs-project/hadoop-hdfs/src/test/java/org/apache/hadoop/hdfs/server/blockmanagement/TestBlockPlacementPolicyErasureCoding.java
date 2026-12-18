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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.BlockType;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.net.NetworkTopology;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests topology eligibility and the index-aware rack-loss model separately.
 * Production verification applies the model only when the topology meets the
 * EC schema's nominal rack requirement. The model counts distinct internal
 * blocks confined to each rack, rather than counting physical copies.
 */
public class TestBlockPlacementPolicyErasureCoding {

  // RS-6-3.
  private static final int DATA_UNITS = 6;
  private static final int PARITY_UNITS = 3;

  private BlockPlacementPolicyErasureCoding policy;
  private NetworkTopology topology;
  private int nextHost;

  @BeforeEach
  public void setup() {
    topology = new NetworkTopology();
    policy = new BlockPlacementPolicyErasureCoding();
    policy.clusterMap = topology;
    nextHost = 0;
  }

  /**
   * Collects a placement (locations + the internal-block index each one holds)
   * for a block group as it is built up across failure domains.
   */
  private final class Placement {
    private final List<DatanodeInfo> locs = new ArrayList<>();
    private final List<Byte> indices = new ArrayList<>();

    /** Place each of {@code blockIndices} on a distinct node in {@code rack}. */
    Placement on(String rack, int... blockIndices) {
      for (int index : blockIndices) {
        DatanodeInfo dn = newNode(rack);
        locs.add(dn);
        indices.add((byte) index);
      }
      return this;
    }

    /** Add {@code count} proposed extra copies (unknown index) in {@code rack}. */
    Placement relief(String rack, int count) {
      for (int i = 0; i < count; i++) {
        locs.add(newNode(rack));
        indices.add((byte) -1);
      }
      return this;
    }

    String[] domains() {
      String[] d = new String[locs.size()];
      for (int i = 0; i < d.length; i++) {
        d[i] = locs.get(i).getNetworkLocation();
      }
      return d;
    }

    byte[] indices() {
      byte[] idx = new byte[indices.size()];
      for (int i = 0; i < idx.length; i++) {
        idx[i] = indices.get(i);
      }
      return idx;
    }

    /** Positions of the copies of internal block {@code index}. */
    int[] copiesOf(int index) {
      List<Integer> positions = new ArrayList<>();
      for (int i = 0; i < indices.size(); i++) {
        if (indices.get(i) == index) {
          positions.add(i);
        }
      }
      int[] p = new int[positions.size()];
      for (int i = 0; i < p.length; i++) {
        p[i] = positions.get(i);
      }
      return p;
    }

    /** Evaluate the rack-loss model independently of topology eligibility. */
    BlockPlacementStatusErasureCoding verify(int totalInternalBlocks,
        int maxLossesPerDomain) {
      byte[] idx = new byte[indices.size()];
      for (int i = 0; i < idx.length; i++) {
        idx[i] = indices.get(i);
      }
      return policy.verifyBlockPlacement(
          locs.toArray(new DatanodeInfo[0]), idx, totalInternalBlocks,
          maxLossesPerDomain);
    }

    boolean lessSafeThan(Placement other, int totalInternalBlocks,
        int maxLossesPerDomain) {
      return policy.isPlacementLessSafe(locs.toArray(new DatanodeInfo[0]),
          indices(), other.locs.toArray(new DatanodeInfo[0]), other.indices(),
          totalInternalBlocks, maxLossesPerDomain);
    }
  }

  private DatanodeInfo newNode(String rack) {
    DatanodeDescriptor dn = DFSTestUtil.getDatanodeDescriptor(
        "1.2.3." + (++nextHost), rack);
    // Register the node so the topology records that the cluster spans multiple
    // failure domains; the EC verify short-circuits to "satisfied" otherwise.
    topology.add(dn);
    return dn;
  }

  @Test
  public void testMissingIndexConsumesRackLossBudget() {
    Placement withSource = new Placement().on("/a", 0, 1, 2)
        .on("/b", 0, 3, 4).on("/c", 5, 6, 7);
    Placement withoutSource = new Placement().on("/a", 1, 2)
        .on("/b", 0, 3, 4).on("/c", 5, 6, 7);
    assertTrue(withoutSource.lessSafeThan(withSource, 9, 3));
    // The repair estimator remains separate from observed rack-loss safety.
    assertEquals(0, withoutSource.verify(9, 3).getAdditionalReplicasRequired());
  }

  @Test
  public void testTwoMissingIndicesConsumeRackLossBudget() {
    Placement withSource = new Placement().on("/a", 0, 1)
        .on("/b", 0, 2).on("/c", 3, 4).on("/d", 5, 6);
    Placement withoutSource = new Placement().on("/a", 1)
        .on("/b", 0, 2).on("/c", 3, 4).on("/d", 5, 6);
    assertTrue(withoutSource.lessSafeThan(withSource, 9, 3));
  }

  @Test
  public void testSameRackDuplicateCanBeRemovedWhileIncomplete() {
    Placement withCopy = new Placement().on("/a", 0, 1, 2)
        .on("/b", 3, 4, 4).on("/c", 5, 6, 7);
    Placement withoutCopy = new Placement().on("/a", 0, 1, 2)
        .on("/b", 3, 4).on("/c", 5, 6, 7);
    assertFalse(withoutCopy.lessSafeThan(withCopy, 9, 3));
  }

  @Test
  public void testCrossRackCopyCanBeRemovedWithinRemainingBudget() {
    Placement withCopy = new Placement().on("/a", 0, 1)
        .on("/b", 0, 2).on("/c", 3, 4).on("/d", 5, 6, 7);
    Placement withoutCopy = new Placement().on("/a", 1)
        .on("/b", 0, 2).on("/c", 3, 4).on("/d", 5, 6, 7);
    assertFalse(withoutCopy.lessSafeThan(withCopy, 9, 3));
  }

  @Test
  public void testShortenedGroupUsesDistinctNoncontiguousIndices() {
    Placement withCopy = new Placement().on("/a", 0, 1)
        .on("/b", 0, 6, 7);
    Placement withoutCopy = new Placement().on("/a", 1)
        .on("/b", 0, 6, 7);
    assertTrue(withoutCopy.lessSafeThan(withCopy, 5, 3));
  }

  @Test
  public void testLosingLastAvailableIndexIsLessSafe() {
    Placement withCopy = new Placement().on("/a", 0)
        .on("/b", 1, 2).on("/c", 3, 4);
    Placement withoutCopy = new Placement().on("/b", 1, 2).on("/c", 3, 4);
    assertTrue(withoutCopy.lessSafeThan(withCopy, 9, 3));
  }

  @Test
  public void testLosingRequiredRackIsLessSafe() {
    Placement withCopy = new Placement().on("/a", 0, 1, 2)
        .on("/b", 0, 1, 2).on("/c", 0);
    Placement withoutCopy = new Placement().on("/a", 0, 1, 2)
        .on("/b", 0, 1, 2);
    assertTrue(withoutCopy.lessSafeThan(withCopy, 3, 2));
  }

  @Test
  public void testSafetyComparisonRejectsProposedTargets() {
    Placement reported = new Placement().on("/a", 0).on("/b", 1);
    Placement proposed = new Placement().on("/a", 0).on("/b", 1)
        .relief("/c", 1);
    assertTrue(proposed.lessSafeThan(reported, 9, 3));
    assertTrue(reported.lessSafeThan(proposed, 9, 3));
  }

  @Test
  public void testVerificationRejectsMismatchedIndices() {
    DatanodeInfo[] locations = {newNode("/a"), newNode("/b")};
    assertUnverifiable(policy.verifyBlockPlacement(locations, new byte[]{0}, 9, 3));
    assertUnverifiable(policy.verifyBlockPlacement(locations, new byte[]{0, 1, 2}, 9, 3));
    assertUnverifiable(policy.verifyBlockPlacement(locations, null, 9, 3));
  }

  @Test
  public void testSingleRackDoesNotHideMismatchedIndices() {
    DatanodeInfo[] locations = {newNode("/a")};
    assertUnverifiable(policy.verifyBlockPlacement(locations, new byte[0], 9, 3));
  }

  private static void assertUnverifiable(BlockPlacementStatus status) {
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
    assertNotNull(status.getErrorDescription());
  }

  @Test
  public void testInvalidSafetySnapshotsCannotAuthorizeDeletion() {
    DatanodeInfo[] locations = {newNode("/a"), newNode("/b")};
    byte[] indices = {0, 1};
    assertTrue(policy.isPlacementLessSafe(locations, null, locations, indices, 9, 3));
    assertTrue(policy.isPlacementLessSafe(locations, indices, locations,
        new byte[]{0}, 9, 3));
    assertTrue(policy.isPlacementLessSafe(locations, indices, locations, indices, 1, 1));
    DatanodeInfo[] unavailable = null;
    assertTrue(policy.isPlacementLessSafe(unavailable, indices, locations, indices, 9, 3));
    assertTrue(policy.isPlacementLessSafe(locations, indices,
        new DatanodeInfo[]{null, locations[1]}, indices, 9, 3));
  }

  @Test
  public void testNullLocationCannotEstablishPlacementSafety() {
    newNode("/a");
    newNode("/b");
    assertUnverifiable(policy.verifyBlockPlacement(
        new DatanodeInfo[]{null}, new byte[]{0}, 9, 3));
  }

  @Test
  public void testDefaultAndExplicitPolicySelection() {
    HdfsConfiguration conf = new HdfsConfiguration();
    assertEquals(BlockPlacementPolicyRackFaultTolerant.class,
        new BlockPlacementPolicies(conf, null, topology, null)
            .getPolicy(BlockType.STRIPED).getClass());
    conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        BlockPlacementPolicyErasureCoding.class, BlockPlacementPolicy.class);
    assertEquals(BlockPlacementPolicyErasureCoding.class,
        new BlockPlacementPolicies(conf, null, topology, null)
            .getPolicy(BlockType.STRIPED).getClass());
    conf.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        CustomPolicy.class, BlockPlacementPolicy.class);
    BlockPlacementPolicy custom = new BlockPlacementPolicies(conf, null,
        topology, null).getPolicy(BlockType.STRIPED);
    assertEquals(CustomPolicy.class, custom.getClass());
    assertFalse(custom.verifyBlockPlacement(new DatanodeInfo[0], new byte[0], 9,
        StripedFileTestUtil.getDefaultECPolicy()).isPlacementPolicySatisfied());
    assertFalse(custom.isEcRackFaultToleranceEnabled(
        StripedFileTestUtil.getDefaultECPolicy()));
  }

  public static class CustomPolicy extends BlockPlacementPolicyDefault {
    @Override
    public BlockPlacementStatus verifyBlockPlacement(DatanodeInfo[] locs,
        int replicas) {
      return new BlockPlacementStatusDefault(0, 1, 1);
    }
  }

  @Test
  public void testNominalRackThresholdAndTopologyChanges() {
    Placement placement = new Placement().on("/a", 0, 1, 2, 3, 4)
        .on("/b", 5, 6, 7, 8);
    assertTrue(policy.verifyBlockPlacement(
        placement.locs.toArray(new DatanodeInfo[0]), placement.indices(), 9,
        StripedFileTestUtil.getDefaultECPolicy()).isPlacementPolicySatisfied());
    assertFalse(policy.isEcRackFaultToleranceEnabled(
        StripedFileTestUtil.getDefaultECPolicy()));
    // Shortened groups do not enable the feature on an undersized topology.
    Placement shortened = new Placement().on("/a", 0, 6, 7).on("/b", 8);
    assertTrue(policy.verifyBlockPlacement(
        shortened.locs.toArray(new DatanodeInfo[0]), shortened.indices(), 4,
        StripedFileTestUtil.getDefaultECPolicy()).isPlacementPolicySatisfied());
    DatanodeDescriptor thirdRack = (DatanodeDescriptor) newNode("/c");
    assertTrue(policy.isEcRackFaultToleranceEnabled(
        StripedFileTestUtil.getDefaultECPolicy()));
    assertFalse(policy.verifyBlockPlacement(
        placement.locs.toArray(new DatanodeInfo[0]), placement.indices(), 9,
        StripedFileTestUtil.getDefaultECPolicy()).isPlacementPolicySatisfied());
    topology.remove(thirdRack);
    assertFalse(policy.isEcRackFaultToleranceEnabled(
        StripedFileTestUtil.getDefaultECPolicy()));
  }

  @Test
  public void testEvenlySpreadAcrossEnoughRacksIsSafe() {
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0, 1, 2)
        .on("/r2", 3, 4, 5)
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertTrue(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testOneInternalBlockPerRackIsSafe() {
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0).on("/r2", 1).on("/r3", 2).on("/r4", 3).on("/r5", 4)
        .on("/r6", 5).on("/r7", 6).on("/r8", 7).on("/r9", 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertTrue(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testRawRackLossExposureOfTwoRackSplit() {
    // The model exposes the risk even though public verification deliberately
    // retains legacy behavior on this undersized topology.
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0, 1, 2, 3, 4)
        .on("/r2", 5, 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(3, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testCrossRackDuplicatesReduceRawExposure() {
    // Indices 3,4,5 are duplicated onto both racks, so each rack now holds only
    // three sole-copy internal blocks.
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0, 1, 2, 3, 4, 5)
        .on("/r2", 3, 4, 5, 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertTrue(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testProposedTargetsCannotEstablishPlacementSafety() {
    Placement proposed = new Placement()
        .on("/r1", 0, 1, 2, 3, 4)
        .on("/r2", 5, 6, 7, 8)
        .relief("/r3", 3);
    assertUnverifiable(proposed.verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS));
  }

  @Test
  public void testDataAndParityTreatedSymmetrically() {
    // Four data blocks (0-3) alone on one rack is exactly as unsafe as four
    // parity-heavy blocks would be: it is the count, not the kind, that matters.
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0, 1, 2, 3)
        .on("/r2", 4, 5)
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(1, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testRedundantCopyThatProtectsNoDomainIsNotNeeded() {
    // /r1 is over budget (4 sole, budget 3). Index 4 is duplicated within /r2,
    // which protects no domain. Removing that redundant copy must not increase
    // the number of extra copies required, so excess handling is free to
    // reclaim it (to free capacity for the real fix on /r1).
    int withCopy = new Placement()
        .on("/r1", 0, 1, 2, 3)
        .on("/r2", 4, 5, 4) // index 4 duplicated within the same rack
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS)
        .getAdditionalReplicasRequired();
    int withoutCopy = new Placement()
        .on("/r1", 0, 1, 2, 3)
        .on("/r2", 4, 5)    // the redundant copy of index 4 removed
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS)
        .getAdditionalReplicasRequired();
    assertEquals(1, withCopy);
    assertEquals(withCopy, withoutCopy,
        "Removing a copy that protects no domain must not raise the requirement");
  }

  @Test
  public void testRedundantCopyThatRelievesADomainIsNeeded() {
    // Index 0 is duplicated from /r1 onto /r2, keeping /r1 within budget (3
    // sole). Removing that copy pushes /r1 to 4 sole, so it must be kept.
    int withCopy = new Placement()
        .on("/r1", 0, 1, 2, 3)
        .on("/r2", 4, 5, 0) // index 0 duplicated onto another rack -> relieves /r1
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS)
        .getAdditionalReplicasRequired();
    int withoutCopy = new Placement()
        .on("/r1", 0, 1, 2, 3)
        .on("/r2", 4, 5)    // the relieving copy of index 0 removed
        .on("/r3", 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS)
        .getAdditionalReplicasRequired();
    assertEquals(0, withCopy);
    assertTrue(withoutCopy > withCopy,
        "Removing a copy that relieves an over-concentrated domain must "
        + "raise the requirement");
  }

  @Test
  public void testMissingRackRequiresOneCopyPerMissingRack() {
    // Safe per domain (indices 3-5 are on both racks, leaving 3 sole copies
    // each) but the group occupies only 2 of the cluster's 3 racks. One copy
    // onto /r3 fixes it, so exactly one is required.
    newNode("/r3");
    BlockPlacementStatus status = new Placement()
        .on("/r1", 0, 1, 2, 3, 4, 5)
        .on("/r2", 3, 4, 5, 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(1, status.getAdditionalReplicasRequired());
  }

  @Test
  public void testRemovingAProtectiveCopyIsLessSafeEvenWhileARackIsMissing() {
    // The decommissioning case: /r1 holds no live copy, /r2 is over budget.
    // Copying an /r2 index onto /r3 relieves /r2. Removing that copy must be
    // seen as less safe even though the group is still missing /r1.
    newNode("/r1");
    BlockPlacementStatusErasureCoding withCopy = new Placement()
        .on("/r3", 0, 1)
        .on("/r2", 2, 3, 4, 5, 6, 7, 8)
        .on("/r3", 2)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    BlockPlacementStatusErasureCoding withoutCopy = new Placement()
        .on("/r3", 0, 1)
        .on("/r2", 2, 3, 4, 5, 6, 7, 8)
        .verify(DATA_UNITS + PARITY_UNITS, PARITY_UNITS);
    assertEquals(1, withCopy.getMissingRacks());
    assertEquals(3, withCopy.getDurabilityShortfall());
    assertEquals(4, withoutCopy.getDurabilityShortfall());
    assertTrue(withoutCopy.isLessSafeThan(withCopy));
    assertFalse(withCopy.isLessSafeThan(withoutCopy));
  }

  @Test
  public void testPartialLastStripe() {
    // A group whose real data width is 2 with 2 parity tolerates 2 losses.
    BlockPlacementStatus safe = new Placement()
        .on("/r1", 0, 1)
        .on("/r2", 2, 3)
        .verify(4, 2);
    assertTrue(safe.isPlacementPolicySatisfied());

    BlockPlacementStatus unsafe = new Placement()
        .on("/r1", 0, 1, 2)
        .on("/r2", 3)
        .verify(4, 2);
    assertFalse(unsafe.isPlacementPolicySatisfied());
    assertEquals(1, unsafe.getAdditionalReplicasRequired());
  }

  @Test
  public void testSingleRackClusterTreatedAsSatisfied() {
    NetworkTopology singleRack = new NetworkTopology();
    BlockPlacementPolicyErasureCoding singleRackPolicy =
        new BlockPlacementPolicyErasureCoding();
    singleRackPolicy.clusterMap = singleRack;

    List<DatanodeInfo> locs = new ArrayList<>();
    List<Byte> indices = new ArrayList<>();
    for (int i = 0; i < DATA_UNITS + PARITY_UNITS; i++) {
      DatanodeInfo dn = DFSTestUtil.getDatanodeDescriptor(
          "1.2.3." + (++nextHost), "/onlyrack");
      singleRack.add((DatanodeDescriptor) dn);
      locs.add(dn);
      indices.add((byte) i);
    }
    byte[] idx = new byte[indices.size()];
    for (int i = 0; i < idx.length; i++) {
      idx[i] = indices.get(i);
    }
    BlockPlacementStatus status = singleRackPolicy.verifyBlockPlacement(
        locs.toArray(new DatanodeInfo[0]), idx, DATA_UNITS + PARITY_UNITS,
        PARITY_UNITS);
    assertTrue(status.isPlacementPolicySatisfied());
  }
}
