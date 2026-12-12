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
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.net.Node;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native placement algorithm with synthetic DN capabilities; no data ACK claim. */
public class TestDatacenterAsyncPipelinePlacement {
  private final BlockStoragePolicy disk = BlockStoragePolicySuite.createDefaultSuite()
      .getDefaultPolicy();
  private final EnumSet<AddBlockFlag> flags = EnumSet.noneOf(AddBlockFlag.class);
  private NetworkTopology topology;
  private DatanodeStorageInfo[] storage;

  private void nodes(String... racks) {
    topology = new NetworkTopology();
    storage = DFSTestUtil.createDatanodeStorageInfos(racks);
    for (DatanodeStorageInfo s : storage) {
      DatanodeDescriptor dn = s.getDatanodeDescriptor();
      dn.setAlive(true);
      dn.setDatacenterMovementGuardEnabled(true);
      for (DatanodeStorageInfo registered : dn.getStorageInfos()) {
        registered.setUtilizationForTesting(1024 * 1024, 0, 1024 * 1024, 0);
      }
      topology.add(dn);
    }
  }

  private BlockPlacementPolicyDatacenter policy(Configuration c) {
    BlockPlacementPolicyDatacenter p = new BlockPlacementPolicyDatacenter();
    p.initialize(c, null, topology, new Host2NodesMap());
    return p;
  }

  private DatacenterAsyncContract contract(int local, int racks, boolean three) throws IOException {
    return DatacenterAsyncContract.create(DatacenterFilePolicy.synchronous("dc1", local,
        three ? Arrays.asList("dc2", "dc3") : Collections.singletonList("dc2")), racks,
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0, false);
  }

  private DatanodeStorageInfo[] select(BlockPlacementPolicyDatacenter p,
      DatacenterAsyncContract c, int rf, Set<Node> excluded,
      Predicate<DatanodeDescriptor> ready) throws IOException {
    return p.chooseAsyncLocalTargets(c, rf, "/new-block", storage[storage.length - 1]
        .getDatanodeDescriptor(), excluded, 1024, disk, flags, ready);
  }

  private void check(DatanodeStorageInfo[] selected, int copies, int racks) {
    assertEquals(copies, selected.length);
    assertEquals(copies, Arrays.stream(selected).map(s -> s.getDatanodeDescriptor()
        .getDatanodeUuid()).distinct().count());
    assertTrue(Arrays.stream(selected).allMatch(s -> s.getDatanodeDescriptor()
        .getNetworkLocation().matches("/rack[12]")));
    assertTrue(Arrays.stream(selected).map(s -> s.getDatanodeDescriptor()
        .getNetworkLocation()).distinct().count() >= racks);
  }

  @Test
  public void testAsyncExcessRemovalPreservesSitesRacksAndIndependentNodes() throws Exception {
    nodes("/rack1", "/rack2", "/rack2", "/rack3", "/rack4");
    var all = Arrays.stream(storage).map(DatanodeStorageInfo::getDatanodeDescriptor)
        .toArray(org.apache.hadoop.hdfs.protocol.DatanodeInfo[]::new);
    for (boolean three : new boolean[] {false, true}) {
      var p = policy(TestBlockPlacementPolicyDatacenter.configuration(2, three));
      var c = contract(2, 2, three);
      int rf = three ? 4 : 3;
      assertTrue(p.canRemoveAsyncReplica(c, all, rf, all[1].getDatanodeUuid()));
      org.junit.jupiter.api.Assertions.assertFalse(p.canRemoveAsyncReplica(c, all, rf,
          all[0].getDatanodeUuid()), "the only primary rack1 must remain");
      assertEquals(!three, p.canRemoveAsyncReplica(c, all, rf, all[3].getDatanodeUuid()),
          "a unique required remote site must remain");
      org.junit.jupiter.api.Assertions.assertFalse(p.canRemoveAsyncReplica(c, all, rf,
          "not-a-holder"));
    }
    var p = policy(TestBlockPlacementPolicyDatacenter.configuration(2, true));
    var duplicate = new org.apache.hadoop.hdfs.protocol.DatanodeInfo[] {
        all[0], all[1], all[1], all[3], all[4]};
    org.junit.jupiter.api.Assertions.assertFalse(p.canRemoveAsyncReplica(contract(2, 2, true),
        duplicate, 4, all[1].getDatanodeUuid()), "two storages/entries are still one DN");
    var rf3 = new org.apache.hadoop.hdfs.protocol.DatanodeInfo[] {
        all[0], all[1], all[3], all[4]};
    assertTrue(p.canRemoveAsyncReplica(contract(1, 1, true), rf3, 3,
        all[0].getDatanodeUuid()), "RF3 remains valid for exactly 1+1+1");
  }

  @Test
  public void testTwoAndThreeDatacentersNoImplicitRfIncrease() throws Exception {
    nodes("/rack1", "/rack2", "/rack3", "/rack4");
    for (boolean three : new boolean[]{false, true}) {
      BlockPlacementPolicyDatacenter p = policy(
          TestBlockPlacementPolicyDatacenter.configuration(1, three));
      check(select(p, contract(1, 1, three), 3, null, dn -> true), 1, 1);
      check(select(p, contract(2, 2, three), three ? 4 : 3, null, dn -> true), 2, 2);
      if (three) {
        assertThrows(IOException.class,
            () -> select(p, contract(2, 2, true), 3, null, dn -> true));
      }
    }
  }

  @Test
  public void testRemoteOutageAndRemoteWriterNeverEnterLocalPipeline() throws Exception {
    nodes("/rack1", "/rack2", "/rack3", "/rack4");
    BlockPlacementPolicyDatacenter p = policy(
        TestBlockPlacementPolicyDatacenter.configuration(2, false));
    DatanodeStorageInfo[] ordinary = p.chooseTarget("/ordinary", 3,
        storage[3].getDatanodeDescriptor(), Collections.emptyList(), false,
        new HashSet<>(), 1024, disk, flags);
    assertEquals(3, ordinary.length);
    assertTrue(Arrays.stream(ordinary).anyMatch(s -> s.getDatanodeDescriptor()
        .getNetworkLocation().matches("/rack[34]")), "Ordinary pipeline includes remote");
    Predicate<DatanodeDescriptor> localReady = dn -> {
      assertTrue(dn.getNetworkLocation().matches("/rack[12]"),
          "Remote readiness must never be an admission dependency");
      return true;
    };
    check(select(p, contract(2, 2, false), 3, null, localReady), 2, 2);
    for (int i = 2; i < storage.length; i++) {
      storage[i].getDatanodeDescriptor().setAlive(false);
      topology.remove(storage[i].getDatanodeDescriptor());
    }
    check(select(p, contract(2, 2, false), 3, null, localReady), 2, 2);
  }

  @Test
  public void testExplicitOneRackFloorDoesNotInheritRemoteRackCap() throws Exception {
    nodes("/rack1", "/rack1", "/rack1", "/rack3");
    Configuration c = TestBlockPlacementPolicyDatacenter.configuration(3, false);
    BlockPlacementPolicyDatacenter p = policy(c);
    check(select(p, contract(3, 1, false), 4, null, dn -> true), 3, 1);
    assertThrows(IOException.class,
        () -> select(p, contract(3, 2, false), 4, null, dn -> true));
    BlockPlacementPolicyDefault ordinary = new BlockPlacementPolicyDefault();
    ordinary.initialize(c, null, topology, new Host2NodesMap());
    DatanodeStorageInfo[] capped = ordinary.chooseTarget("/native-restricted", 3, null,
        Collections.emptyList(), false,
        new HashSet<>(Collections.singleton(storage[3].getDatanodeDescriptor())),
        1024, disk, flags);
    assertTrue(capped.length < 3, "Negative control: native remote-rack cap underfills local-only");
  }

  @Test
  public void testLocalCapabilityAndStorageFailuresRefuseRemoteSubstitute() throws Exception {
    nodes("/rack1", "/rack2", "/rack3", "/rack4");
    BlockPlacementPolicyDatacenter p = policy(
        TestBlockPlacementPolicyDatacenter.configuration(2, false));
    DatacenterAsyncContract c = contract(2, 2, false);
    Set<Node> excluded = new HashSet<>(Collections.singleton(storage[0].getDatanodeDescriptor()));
    assertThrows(IOException.class, () -> select(p, c, 3, excluded, dn -> true));
    assertEquals(1, excluded.size());
    assertThrows(IOException.class, () -> select(p, c, 3, null,
        dn -> dn != storage[0].getDatanodeDescriptor()));
    storage[0].getDatanodeDescriptor().startDecommission();
    assertThrows(IOException.class, () -> select(p, c, 3, null, dn -> true));
    storage[0].getDatanodeDescriptor().stopDecommission();
    for (DatanodeStorageInfo slot : storage[0].getDatanodeDescriptor().getStorageInfos()) {
      slot.setUtilizationForTesting(1024 * 1024, 1024 * 1024, 0, 1024 * 1024);
    }
    assertThrows(IOException.class, () -> select(p, c, 3, null, dn -> true));
  }

  @Test
  public void testReplacementRetainsSourceAndRestoresRackFloor() throws Exception {
    nodes("/rack1", "/rack2", "/rack1", "/rack2", "/rack3", "/rack2");
    var p = policy(TestBlockPlacementPolicyDatacenter.configuration(2, false));
    var c = contract(2, 2, false);
    var source = storage[0].getDatanodeDescriptor().getStorageInfo(storage[0].getStorageID());
    var lost = storage[1].getDatanodeDescriptor();
    var spare = storage[3].getDatanodeDescriptor();
    var notReady = storage[5].getDatanodeDescriptor();
    Set<Node> excluded = new HashSet<>(Set.of(lost));
    List<DatanodeStorageInfo> retained = List.of(source);
    Predicate<DatanodeDescriptor> ready = dn -> {
      assertTrue(dn != storage[4].getDatanodeDescriptor());
      return dn != notReady;
    };
    var replacement = p.chooseAsyncReplacementTargets(c, 3, "/recovery", retained, excluded,
        1024, disk, ready);
    check(replacement, 2, 2);
    assertEquals(source, replacement[0]);
    assertEquals(spare.getStorageInfo(storage[3].getStorageID()), replacement[1]);
    assertEquals(Set.of(lost), excluded);

    var wider = p.chooseAsyncReplacementTargets(contract(3, 2, false), 4, "/recovery",
        List.of(replacement[1], source), excluded, 1024, disk, ready);
    check(wider, 3, 2);
    assertEquals(replacement[1], wider[0]);
    assertEquals(source, wider[1]);

    spare.startDecommission();
    assertThrows(IOException.class, () -> p.chooseAsyncReplacementTargets(c, 3, "/recovery",
        retained, excluded, 1024, disk, ready));
    spare.stopDecommission();
    assertThrows(IOException.class, () -> p.chooseAsyncReplacementTargets(c, 3, "/recovery",
        List.of(), excluded, 1024, disk, ready));
    assertThrows(IOException.class, () -> p.chooseAsyncReplacementTargets(contract(3, 2, false),
        4, "/recovery", List.of(source, source), excluded, 1024, disk, ready));

    topology.remove(source.getDatanodeDescriptor());
    assertThrows(IOException.class, () -> p.chooseAsyncReplacementTargets(c, 3, "/recovery",
        retained, excluded, 1024, disk, ready));
  }

  @Test
  public void testDisabledBadTopologyAndNativeFloorRefuseBeforeSelection() throws Exception {
    nodes("/rack1", "/rack2", "/rack3", "/rack4");
    Configuration c = TestBlockPlacementPolicyDatacenter.configuration(1, true);
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    assertThrows(IOException.class, () -> select(policy(c), contract(1, 1, true), 3,
        null, dn -> {
          throw new AssertionError("Disabled path cannot query DN");
        }));
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    c.setInt(DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_KEY, 2);
    assertThrows(IOException.class, () -> select(policy(c), contract(1, 1, true), 3,
        null, dn -> true));
    c.setInt(DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_KEY, 1);
    BlockPlacementPolicyDatacenter enoughDiskReserve = policy(c);
    enoughDiskReserve.setMinBlocksForWrite(9);
    check(select(enoughDiskReserve, contract(1, 1, true), 3, null, dn -> true), 1, 1);
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack1=dc1,/rack2=dc1,/rack3=dc2");
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    assertThrows(IOException.class, () -> select(policy(c), contract(1, 1, true), 3,
        null, dn -> true));
  }
}
