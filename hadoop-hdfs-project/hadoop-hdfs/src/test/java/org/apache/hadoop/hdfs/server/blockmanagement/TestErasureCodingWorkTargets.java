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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor.BlockTargetPair;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.hdfs.server.blockmanagement.NumberReplicas.StoredReplicaState.DECOMMISSIONING;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/** Tests that pending reconstruction receives only targets assigned a copy. */
public class TestErasureCodingWorkTargets {
  private ErasureCodingWork newWork(boolean leavingSource) {
    ErasureCodingPolicy policy = SystemErasureCodingPolicies.getByID(
        SystemErasureCodingPolicies.RS_6_3_POLICY_ID);
    BlockInfoStriped block = new BlockInfoStriped(new Block(
        Long.MIN_VALUE + 16, (long) policy.getCellSize() * 6, 1), policy);
    DatanodeDescriptor[] sources = new DatanodeDescriptor[9];
    byte[] indices = new byte[sources.length];
    List<DatanodeStorageInfo> storages = new ArrayList<>();
    for (int i = 0; i < sources.length; i++) {
      DatanodeStorageInfo storage = DFSTestUtil.createDatanodeStorageInfo(
          "source-" + i, "10.0.0." + (i + 1), "/rack1", "source-" + i);
      sources[i] = storage.getDatanodeDescriptor();
      indices[i] = (byte) i;
      storages.add(storage);
    }
    if (leavingSource) {
      sources[0].startDecommission();
    }
    ErasureCodingWork work = new ErasureCodingWork("bp", block,
        mock(BlockCollection.class), sources, Arrays.asList(sources), storages,
        3, 0, indices, new byte[0], new byte[0]);
    DatanodeStorageInfo[] targets = new DatanodeStorageInfo[3];
    for (int i = 0; i < targets.length; i++) {
      targets[i] = DFSTestUtil.createDatanodeStorageInfo(
          "target-" + i, "10.0.1." + (i + 1), "/rack2", "target-" + i);
    }
    work.setTargets(targets);
    return work;
  }

  @Test
  public void testOnlyLeavingServiceCopiesAreAwaited() {
    ErasureCodingWork work = newWork(true);
    DatanodeStorageInfo target = work.getTargets()[0];
    NumberReplicas replicas = new NumberReplicas();
    replicas.add(DECOMMISSIONING, 1);

    assertTrue(work.addTaskToDatanode(replicas));
    assertArrayEquals(new DatanodeStorageInfo[] {target}, work.getTargets());
    List<BlockTargetPair> tasks = work.getSrcNodes()[0]
        .getECReplicatedCommand(10);
    assertEquals(1, tasks.size());
    assertArrayEquals(work.getTargets(), tasks.get(0).targets);
  }

  @Test
  public void testNoWorkRetainsUnsuccessfulResult() {
    ErasureCodingWork work = newWork(false);
    NumberReplicas replicas = new NumberReplicas();
    replicas.add(DECOMMISSIONING, 1);

    assertFalse(work.addTaskToDatanode(replicas));
    assertEquals(0, work.getTargets().length);
    for (DatanodeDescriptor source : work.getSrcNodes()) {
      assertNull(source.getECReplicatedCommand(10));
    }
  }
}
