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
package org.apache.hadoop.hdfs.server.balancer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.server.balancer.Dispatcher.DBlockStriped;
import org.apache.hadoop.hdfs.server.balancer.Dispatcher.DDatanode.StorageGroup;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfoStriped;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor;
import org.apache.hadoop.test.Whitebox;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@link ErasureCodingMoveChecker} preserves the group's rack-loss
 * safety, including the parity budget consumed by missing indices.
 */
public class TestErasureCodingMoveChecker {

  // RS-6-3.
  private static final int TOTAL = 9;
  private static final int PARITY = 3;

  private ErasureCodingMoveChecker checker;
  private int nextHost;
  private final List<DatanodeDescriptor> nodes = new ArrayList<>();
  private final List<Byte> indices = new ArrayList<>();

  @BeforeEach
  public void setup() {
    checker = new ErasureCodingMoveChecker(new HdfsConfiguration());
    nextHost = 0;
    nodes.clear();
    indices.clear();
  }

  private DatanodeDescriptor newNode(String rack) {
    return DFSTestUtil.getDatanodeDescriptor("1.2.3." + (++nextHost), rack);
  }

  /** Place each of {@code blockIndices} on a new node in {@code rack}. */
  private void on(String rack, int... blockIndices) {
    for (int index : blockIndices) {
      copy(newNode(rack), index);
    }
  }

  private DatanodeDescriptor copy(DatanodeDescriptor dn, int index) {
    nodes.add(dn);
    indices.add((byte) index);
    return dn;
  }

  /** The node holding the first copy of internal block {@code index}. */
  private DatanodeDescriptor holderOf(int index) {
    return nodes.get(indices.indexOf((byte) index));
  }

  /** Register every placement node and {@code extra} with the checker. */
  private void register(DatanodeDescriptor... extra) {
    for (DatanodeDescriptor dn : nodes) {
      checker.addDatanode(dn);
    }
    for (DatanodeDescriptor dn : extra) {
      checker.addDatanode(dn);
    }
  }

  private boolean isMovable(DatanodeDescriptor source,
      DatanodeDescriptor target) {
    return isMovable(source, target, TOTAL, PARITY);
  }

  private boolean isMovable(DatanodeDescriptor source,
      DatanodeDescriptor target, int total, int parity) {
    int position = nodes.indexOf(source);
    return isMovable(source, target, total, parity,
        position < 0 ? (byte) 0 : indices.get(position));
  }

  private boolean isMovable(DatanodeDescriptor source,
      DatanodeDescriptor target, int total, int parity, byte sourceIndex) {
    final String[] uuids = new String[nodes.size()];
    final byte[] idx = new byte[indices.size()];
    for (int i = 0; i < uuids.length; i++) {
      uuids[i] = nodes.get(i).getDatanodeUuid();
      idx[i] = indices.get(i);
    }
    return checker.isMovable(uuids, idx, total, parity, source, target,
        sourceIndex);
  }

  /**
   * A 3/3/3 group must not be moved onto a rack that already holds 3 sole
   * copies: the rack-count check allows it, but the NameNode reverts it.
   */
  @Test
  public void testRejectsMoveThatOverConcentratesADomain() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor newInA = newNode("/a");
    register(newInA);
    assertEquals(false, isMovable(holderOf(3), newInA));
  }

  @Test
  public void testAllowsMoveWithinADomain() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor newInB = newNode("/b");
    register(newInB);
    assertEquals(true, isMovable(holderOf(3), newInB));
  }

  @Test
  public void testAllowsMoveOntoANewDomain() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor inD = newNode("/d");
    register(inD);
    assertEquals(true, isMovable(holderOf(0), inD));
  }

  /** A move that fixes an over-concentrated domain is allowed. */
  @Test
  public void testAllowsMoveThatRelievesADomain() {
    on("/a", 0, 1, 2, 3);
    on("/b", 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor newInB = newNode("/b");
    register(newInB);
    assertEquals(true, isMovable(holderOf(3), newInB));
  }

  /**
   * A relief copy that keeps a domain within budget may move to another
   * domain, but not into the domain it protects.
   */
  @Test
  public void testRelief() {
    on("/a", 0, 1, 2, 3);
    final DatanodeDescriptor relief = copy(newNode("/b"), 3);
    on("/b", 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor newInA = newNode("/a");
    final DatanodeDescriptor newInC = newNode("/c");
    register(newInA, newInC);
    assertEquals(false, isMovable(relief, newInA));
    assertEquals(true, isMovable(relief, newInC));
  }

  /**
   * A copy on a decommissioning node does not protect the group for the
   * NameNode, so it must not make an otherwise unsafe move look safe.
   */
  @Test
  public void testIgnoresCopiesOnDecommissioningNodes() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor decommissioning = copy(newNode("/c"), 3);
    decommissioning.startDecommission();
    final DatanodeDescriptor newInA = newNode("/a");
    register(newInA);
    assertEquals(false, isMovable(holderOf(3), newInA));
  }

  /**
   * A copy on an in-service node counts even if the Balancer ignores that node
   * (for example because it is excluded): the NameNode still counts it.
   */
  @Test
  public void testCountsCopiesOnInServiceNodes() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    copy(newNode("/c"), 3);
    final DatanodeDescriptor newInA = newNode("/a");
    register(newInA);
    assertEquals(true, isMovable(holderOf(3), newInA));
  }

  @Test
  public void testDefersCrossDomainMoveWithDecommissioningIndex() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4);
    on("/c", 5, 6, 7);
    copy(newNode("/b"), 8).startDecommission();
    final DatanodeDescriptor newInB = newNode("/b");
    register(newInB);
    assertEquals(false, isMovable(holderOf(0), newInB));
  }

  @Test
  public void testAllowsSafeCrossDomainMoveWhileIncomplete() {
    on("/a", 0, 1);
    on("/b", 2, 3);
    on("/c", 4, 5);
    on("/d", 6, 7);
    final DatanodeDescriptor inE = newNode("/e");
    register(inE);
    assertEquals(true, isMovable(holderOf(0), inE));
  }

  @Test
  public void testAllowsSameDomainMoveWhileIncomplete() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4);
    on("/c", 5, 6, 7);
    final DatanodeDescriptor newInA = newNode("/a");
    register(newInA);
    assertEquals(true, isMovable(holderOf(0), newInA));
  }

  @Test
  public void testAllowsMovingDuplicateWhileIndexMissing() {
    on("/a", 0, 1);
    on("/b", 0, 2, 3);
    on("/c", 4, 5);
    on("/d", 6, 7);
    final DatanodeDescriptor inE = newNode("/e");
    register(inE);
    assertEquals(true, isMovable(holderOf(0), inE));
  }

  @Test
  public void testUnknownNodeDoesNotSupplyMissingIndex() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4);
    on("/c", 5, 6, 7, 8);
    final DatanodeDescriptor newInB = newNode("/b");
    for (DatanodeDescriptor dn : nodes) {
      if (dn != holderOf(8)) {
        checker.addDatanode(dn);
      }
    }
    checker.addDatanode(newInB);
    assertEquals(false, isMovable(holderOf(0), newInB));
  }

  @Test
  public void testAllowsCompleteShortenedGroup() {
    on("/a", 0, 1);
    on("/b", 6);
    on("/c", 7, 8);
    final DatanodeDescriptor inD = newNode("/d");
    register(inD);
    assertEquals(true, isMovable(holderOf(0), inD, 5, PARITY));
  }

  @Test
  public void testAllowsSafeIncompleteShortenedGroup() {
    on("/a", 0, 1);
    on("/b", 6);
    on("/c", 7);
    final DatanodeDescriptor inD = newNode("/d");
    register(inD);
    assertEquals(true, isMovable(holderOf(0), inD, 5, PARITY));
  }

  @Test
  public void testMissingIndexConsumesParityBudget() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4);
    on("/c", 5, 6, 7);
    final DatanodeDescriptor inD = newNode("/d");
    final DatanodeDescriptor newInB = newNode("/b");
    register(inD, newInB);
    assertEquals(true, isMovable(holderOf(0), inD));
    assertEquals(false, isMovable(holderOf(0), newInB),
        "With one missing index, a rack cannot hold three sole copies");
  }

  @Test
  public void testDuplicateCopiesDoNotSupplyMissingIndex() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4);
    on("/c", 5, 6, 7, 7);
    final DatanodeDescriptor newInB = newNode("/b");
    register(newInB);
    assertEquals(false, isMovable(holderOf(0), newInB));
  }

  @Test
  public void testRejectsDecommissioningSource() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    holderOf(0).startDecommission();
    final DatanodeDescriptor inD = newNode("/d");
    register(inD);
    assertEquals(false, isMovable(holderOf(0), inD));
  }

  @Test
  public void testRejectsDecommissioningTarget() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor inD = newNode("/d");
    inD.startDecommission();
    register(inD);
    assertEquals(false, isMovable(holderOf(0), inD));
  }

  @Test
  public void testUnknownSource() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    final DatanodeDescriptor stranger = newNode("/a");
    final DatanodeDescriptor newInB = newNode("/b");
    register(stranger, newInB);
    assertEquals(false, isMovable(stranger, newInB));
  }

  @Test
  public void testChecksTheSelectedIndexWhenSourceHoldsSeveralIndices() {
    DatanodeDescriptor source = copy(newNode("/a"), 0);
    copy(source, 1);
    on("/a", 2, 3);
    on("/b", 0, 4, 5);
    on("/c", 6, 7, 8);
    DatanodeDescriptor target = newNode("/c");
    register(target);

    assertEquals(true, isMovable(source, target, TOTAL, PARITY, (byte) 0));
    assertEquals(false, isMovable(source, target, TOTAL, PARITY, (byte) 1));
    assertEquals(false, isMovable(source, target, TOTAL, PARITY, (byte) 8));
  }

  @Test
  public void testPlacementSnapshotDoesNotAliasSchedulingArrays() {
    String[] uuids = {"dn0", "dn1"};
    byte[] idx = {0, 1};
    DBlockStriped block = new DBlockStriped(
        new Block(Long.MIN_VALUE + 16, 1024, 1), idx, (short) 6, 1024);
    block.setPlacement(uuids, idx, (short) PARITY);

    uuids[0] = "changed";
    idx[0] = 8;
    block.adjustIndices(Collections.singletonList(0));

    assertArrayEquals(new String[]{"dn0", "dn1"}, block.getPlacementDatanodeUuids());
    assertArrayEquals(new byte[]{0, 1}, block.getPlacementIndices());
    assertArrayEquals(new byte[]{1}, block.getIndices());
  }

  @Test
  public void testRealTotalBlockCountMatchesNameNodeAtCellBoundaries() {
    ErasureCodingPolicy policy = StripedFileTestUtil.getDefaultECPolicy();
    int cell = policy.getCellSize();
    long stripe = (long) cell * policy.getNumDataUnits();
    long[] lengths = {0, 1, cell - 1L, cell, cell + 1L,
        stripe - 1, stripe, stripe + 1, 2 * stripe, Long.MAX_VALUE};
    for (long length : lengths) {
      Block group = new Block(Long.MIN_VALUE + 16, length, 1);
      DBlockStriped block = new DBlockStriped(group, new byte[0],
          (short) policy.getNumDataUnits(), cell);
      block.setPlacement(new String[0], new byte[0], (short) policy.getNumParityUnits());
      assertEquals(new BlockInfoStriped(group, policy).getRealTotalBlockNum(),
          block.getRealTotalBlockNum(), "Group length " + length);
    }
  }

  @Test
  public void testDispatcherFallsBackWhenNameNodeOmitsParityCount() {
    on("/a", 0, 1, 2);
    on("/b", 3, 4, 5);
    on("/c", 6, 7, 8);
    DatanodeDescriptor targetNode = newNode("/a");
    register(targetNode);
    Dispatcher dispatcher = new Dispatcher(mock(NameNodeConnector.class),
        Collections.emptySet(), Collections.emptySet(), 1000, 1, 0, 1, 1,
        new HdfsConfiguration());
    try {
      Whitebox.setInternalState(dispatcher, "ecMoveChecker", checker);
      byte[] idx = new byte[nodes.size()];
      String[] uuids = new String[nodes.size()];
      DBlockStriped block = spy(new DBlockStriped(
          new Block(Long.MIN_VALUE + 16, 6 * 1024, 1), idx, (short) 6, 1024));
      doAnswer(call -> {
        assertTrue(Thread.holdsLock(block), "Read group width under the block lock");
        return call.callRealMethod();
      }).when(block).getRealTotalBlockNum();
      doAnswer(call -> {
        assertTrue(Thread.holdsLock(block), "Read parity count under the block lock");
        return call.callRealMethod();
      }).when(block).getParityBlockNum();
      StorageGroup source = null;
      for (int i = 0; i < nodes.size(); i++) {
        idx[i] = indices.get(i);
        uuids[i] = nodes.get(i).getDatanodeUuid();
        StorageGroup location = dispatcher.newDatanode(nodes.get(i))
            .addSource(StorageType.DISK, Long.MAX_VALUE, dispatcher);
        block.addLocation(location);
        if (idx[i] == 3) {
          source = location;
        }
      }
      StorageGroup target = dispatcher.newDatanode(targetNode)
          .addTarget(StorageType.DISK, Long.MAX_VALUE);
      block.setPlacement(uuids, idx, (short) PARITY);
      assertFalse(dispatcher.isGoodBlockCandidate(source, target,
          StorageType.DISK, block));

      block.setPlacement(uuids, idx, (short) 0);
      assertTrue(dispatcher.isGoodBlockCandidate(source, target,
          StorageType.DISK, block));
    } finally {
      dispatcher.shutdownNow();
    }
  }
}
