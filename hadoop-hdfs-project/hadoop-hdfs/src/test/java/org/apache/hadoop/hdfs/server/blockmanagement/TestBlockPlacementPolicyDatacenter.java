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
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.net.NetworkTopologyWithNodeGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TestBlockPlacementPolicyDatacenter {
  private Configuration conf;
  private DatanodeStorageInfo[] storage;
  private NetworkTopology topology;
  private final BlockStoragePolicy disk = BlockStoragePolicySuite.createDefaultSuite()
      .getDefaultPolicy();

  static Configuration configuration(int local, boolean threeSites) {
    Configuration c = new HdfsConfiguration();
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    c.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY, local);
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, threeSites ? "dc2,dc3" : "dc2");
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY,
        "/rack1=dc1,/rack2=dc1,/rack3=dc2,/rack4=" + (threeSites ? "dc3" : "dc2"));
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_CONSIDERLOAD_KEY, false);
    return c;
  }

  @BeforeEach
  public void prepare() {
    conf = configuration(1, true);
    topology = new NetworkTopology();
    storage = DFSTestUtil.createDatanodeStorageInfos(
        new String[]{"/rack1", "/rack2", "/rack3", "/rack4"});
    for (DatanodeStorageInfo s : storage) {
      s.getDatanodeDescriptor().setDatacenterMovementGuardEnabled(true);
      for (DatanodeStorageInfo registered : s.getDatanodeDescriptor().getStorageInfos()) {
        registered.setUtilizationForTesting(1024 * 1024, 0, 1024 * 1024, 0);
      }
      topology.add(s.getDatanodeDescriptor());
    }
  }

  private BlockPlacementPolicyDatacenter policy(Configuration c) {
    BlockPlacementPolicyDatacenter p = new BlockPlacementPolicyDatacenter();
    p.initialize(c, null, topology, new Host2NodesMap());
    return p;
  }

  private DatanodeStorageInfo[] choose(BlockPlacementPolicyDatacenter p, int rf) {
    return p.chooseTarget("/file", rf, storage[3].getDatanodeDescriptor(),
        Collections.emptyList(), false, new HashSet<>(), 1024, disk,
        EnumSet.noneOf(AddBlockFlag.class));
  }

  private DatanodeInfo[] nodes(DatanodeStorageInfo[] s) {
    return Arrays.stream(s).map(DatanodeStorageInfo::getDatanodeDescriptor)
        .toArray(DatanodeInfo[]::new);
  }

  @Test
  public void testThreeSitesRF3FromRemoteWriter() throws Exception {
    BlockPlacementPolicyDatacenter p = policy(conf);
    DatanodeStorageInfo[] selected = choose(p, 3);
    assertEquals(3, selected.length);
    p.validateNewBlockTargets(3, selected);
    assertTrue(p.verifyBlockPlacement(nodes(selected), 3).isPlacementPolicySatisfied());
    assertEquals(1, Arrays.stream(selected).filter(s ->
        s.getDatanodeDescriptor().getNetworkLocation().matches("/rack[12]")).count());
  }

  @Test
  public void testTwoSitesPrimaryQuotaOnSingleRack() throws Exception {
    topology = new NetworkTopology();
    storage = DFSTestUtil.createDatanodeStorageInfos(
        new String[]{"/rack1", "/rack1", "/rack3", "/rack3"});
    for (DatanodeStorageInfo slot : storage) {
      slot.getDatanodeDescriptor().setDatacenterMovementGuardEnabled(true);
      for (DatanodeStorageInfo registered : slot.getDatanodeDescriptor().getStorageInfos()) {
        registered.setUtilizationForTesting(1024 * 1024, 0, 1024 * 1024, 0);
      }
      topology.add(slot.getDatanodeDescriptor());
    }
    BlockPlacementPolicyDatacenter p = policy(configuration(2, false));
    DatanodeStorageInfo[] selected = choose(p, 3);
    assertEquals(3, selected.length);
    p.validateNewBlockTargets(3, selected);
    assertTrue(p.verifyBlockPlacement(nodes(selected), 3).isPlacementPolicySatisfied());
    assertEquals(2, Arrays.stream(selected)
        .filter(slot -> slot.getDatanodeDescriptor().getNetworkLocation().equals("/rack1"))
        .count());
    assertEquals(3, Arrays.stream(selected).map(slot ->
        slot.getDatanodeDescriptor().getDatanodeUuid())
        .distinct().count());
  }

  @Test
  public void testTwoSitesRF3LocalMinimumTwo() throws Exception {
    BlockPlacementPolicyDatacenter p = policy(configuration(2, false));
    DatanodeStorageInfo[] selected = choose(p, 3);
    p.validateNewBlockTargets(3, selected);
    assertEquals(2, Arrays.stream(selected).filter(s ->
        s.getDatanodeDescriptor().getNetworkLocation().matches("/rack[12]")).count());
  }

  @Test
  public void testStrongerThreeSiteMinimumRequiresRF4() throws Exception {
    BlockPlacementPolicyDatacenter p = policy(configuration(2, true));
    assertThrows(IOException.class, () -> p.validateNewBlockTargets(3, choose(p, 3)));
    p.validateNewBlockTargets(4, choose(p, 4));
  }

  @Test
  public void testUnavailableRemoteCannotBecomeSuccessfulNewBlock() {
    topology.remove(storage[3].getDatanodeDescriptor());
    BlockPlacementPolicyDatacenter p = policy(conf);
    DatanodeStorageInfo[] partial = choose(p, 3);
    assertTrue(partial.length < 3);
    assertThrows(IOException.class, () -> p.validateNewBlockTargets(3, partial));
  }

  @Test
  public void testPrimarySpaceAndDecommissionChecksStillApply() {
    for (DatanodeStorageInfo registered : storage[0].getDatanodeDescriptor().getStorageInfos()) {
      registered.setUtilizationForTesting(1024, 1024, 0, 1024);
    }
    storage[1].getDatanodeDescriptor().startDecommission();
    BlockPlacementPolicyDatacenter p = policy(conf);
    assertThrows(IOException.class, () -> p.validateNewBlockTargets(3, choose(p, 3)));
  }

  @Test
  public void testReconstructionTargetsMissingSite() {
    BlockPlacementPolicyDatacenter p = policy(conf);
    DatanodeStorageInfo[] selected = p.chooseTarget("/file", 1,
        storage[0].getDatanodeDescriptor(), Arrays.asList(storage[0], storage[1], storage[2]),
        false, new HashSet<>(), 1024, disk, EnumSet.noneOf(AddBlockFlag.class));
    assertEquals(1, selected.length);
    assertEquals(storage[3], selected[0]);
  }

  @Test
  public void testExcessDeletionCannotUseHintForLastRemoteCopy() {
    BlockPlacementPolicyDatacenter p = policy(conf);
    List<DatanodeStorageInfo> selected = p.chooseReplicasToDelete(Arrays.asList(storage),
        Arrays.asList(storage), 3, new ArrayList<>(Collections.singletonList(StorageType.DISK)),
        null, storage[3].getDatanodeDescriptor());
    assertEquals(1, selected.size());
    assertTrue(selected.get(0).equals(storage[0]) || selected.get(0).equals(storage[1]));
  }

  @Test
  public void testMovesPreserveRemoteSite() {
    BlockPlacementPolicyDatacenter p = policy(conf);
    List<DatanodeInfo> replicas = Arrays.asList(nodes(
        new DatanodeStorageInfo[]{storage[0], storage[2], storage[3]}));
    assertFalse(p.isMovable(replicas, storage[2].getDatanodeDescriptor(),
        storage[1].getDatanodeDescriptor()));
    assertTrue(p.isMovable(replicas, storage[0].getDatanodeDescriptor(),
        storage[1].getDatanodeDescriptor()));
  }

  @Test
  public void testDisabledIgnoresIncompleteProfileAndKeepsOrdinaryPolicy() throws Exception {
    Configuration c = new HdfsConfiguration();
    c.setBoolean(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_CONSIDERLOAD_KEY, false);
    BlockPlacementPolicyDatacenter p = policy(c);
    DatanodeStorageInfo[] selected = choose(p, 3);
    assertEquals(3, selected.length);
    p.validateNewBlockTargets(1, new DatanodeStorageInfo[0]); // default hook remains no-op
  }

  @Test
  public void testWebHdfsRoutingChoiceIsNotMistakenForRF1Allocation() {
    BlockPlacementPolicyDatacenter p = policy(conf);
    assertEquals(1, choose(p, 1).length);
    assertThrows(IOException.class, () -> p.validateNewBlockTargets(1, choose(p, 1)));
  }

  @Test
  public void testUnachievableExistingRFIsReportedWithoutAutomaticRFChange() {
    BlockPlacementPolicyDatacenter p = policy(configuration(2, true));
    BlockPlacementStatus status = p.verifyBlockPlacement(nodes(storage), 3);
    assertFalse(status.isPlacementPolicySatisfied());
    assertEquals(0, status.getAdditionalReplicasRequired());
    assertTrue(status.getErrorDescription().contains("minimum RF=4"));
  }

  @Test
  public void testNameserviceOverridesGlobalDefaults() throws Exception {
    conf.set("dfs.nameservice.id", "ns");
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY + ".ns", true);
    conf.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY + ".ns", 2);
    BlockPlacementPolicyDatacenter p = policy(conf);
    assertThrows(IOException.class, () -> p.validateNewBlockTargets(3, choose(p, 3)));
    p.validateNewBlockTargets(4, choose(p, 4));
  }

  @Test
  public void testNodeGroupTopologyRejectedWhenEnabled() {
    BlockPlacementPolicyDatacenter p = new BlockPlacementPolicyDatacenter();
    assertThrows(IllegalArgumentException.class,
        () -> p.initialize(conf, null, new NetworkTopologyWithNodeGroup(), new Host2NodesMap()));
  }

  @Test
  public void testMultipleExcessRemovalsConsumeTypeSlotsAndPreserveSites() {
    DatanodeStorageInfo extra = DFSTestUtil.createDatanodeStorageInfo(
        "extra", "10.0.0.99", "/rack1", "extra-host");
    List<DatanodeStorageInfo> all = new ArrayList<>(Arrays.asList(storage));
    all.add(extra);
    List<StorageType> types = new ArrayList<>(Arrays.asList(StorageType.DISK, StorageType.DISK));
    List<DatanodeStorageInfo> deleted = policy(conf).chooseReplicasToDelete(all, all, 3,
        types, null, extra.getDatanodeDescriptor());
    assertEquals(2, deleted.size());
    assertTrue(types.isEmpty());
    all.removeAll(deleted);
    assertTrue(policy(conf).verifyBlockPlacement(nodes(all.toArray(new DatanodeStorageInfo[0])), 3)
        .isPlacementPolicySatisfied());
  }

  @Test
  public void testProfileRecordingRequiresPlacementAndSupportsNameserviceOverride()
      throws Exception {
    conf.set("dfs.nameservice.id", "ns");
    assertNull(policy(conf).getNewFileProfile(3));
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY + ".ns", true);
    assertNotNull(policy(conf).getNewFileProfile(3));
    assertThrows(IOException.class, () -> policy(conf).getNewFileProfile(1));
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    assertThrows(IllegalArgumentException.class, () -> policy(conf));
  }

  @Test
  public void testBoundProfileOverridesGlobalPrimaryAndUsesBoundedCache() throws Exception {
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc1");
    BlockPlacementPolicyDatacenter owner = policy(conf);
    DatacenterFilePolicy saved = DatacenterFilePolicy.synchronous("dc1", 2,
        Collections.singletonList("dc2"));
    BlockPlacementPolicy view = owner.forFilePolicy(saved);
    assertSame(view, owner.forFilePolicy(DatacenterFilePolicy.fromBytes(saved.toBytes())));
    DatanodeStorageInfo[] selected = view.chooseTarget("/renamed", 3,
        storage[3].getDatanodeDescriptor(), Collections.emptyList(), false, new HashSet<>(),
        1024, disk, EnumSet.noneOf(AddBlockFlag.class));
    assertEquals(3, selected.length);
    assertEquals(2, Arrays.stream(selected).filter(s ->
        s.getDatanodeDescriptor().getNetworkLocation().matches("/rack[12]")).count());
    view.validateNewBlockTargets(3, selected);
    owner.setMinBlocksForWrite(9);
    assertEquals(9, view.getMinBlocksForWrite()); // no cache lookup/rebind required
    owner.setExcludeSlowNodesEnabled(true);
    assertTrue(view.getExcludeSlowNodesEnabled());
    owner.setMinBlocksForWrite(1024 * 1024);
    assertEquals(0, view.chooseTarget("/renamed", 3, null, Collections.emptyList(), false,
        new HashSet<>(), 1024, disk, EnumSet.noneOf(AddBlockFlag.class)).length);
  }

  @Test
  public void testPartialPipelineRepairStillUsesSavedLocalMinimum() throws Exception {
    DatacenterFilePolicy saved = DatacenterFilePolicy.synchronous("dc1", 2,
        Collections.singletonList("dc2"));
    BlockPlacementPolicy view = policy(conf).forFilePolicy(saved);
    DatanodeStorageInfo[] replacement = view.chooseTarget("/file", 1,
        storage[0].getDatanodeDescriptor(), Collections.singletonList(storage[0]), false,
        new HashSet<>(), 1024, disk, EnumSet.noneOf(AddBlockFlag.class));
    assertEquals(1, replacement.length);
    assertEquals("/rack2", replacement[0].getDatanodeDescriptor().getNetworkLocation());
  }

  @Test
  public void testUnsupportedOrDisabledEngineCannotIgnoreSavedProfile() throws Exception {
    DatacenterFilePolicy saved = DatacenterFilePolicy.synchronous("dc1", 1,
        Collections.singletonList("dc2"));
    assertThrows(IOException.class, () -> new BlockPlacementPolicyDefault().forFilePolicy(saved));
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, false);
    assertThrows(IOException.class, () -> policy(conf).forFilePolicy(saved));
  }

  @Test
  public void testSavedSiteMissingFromCurrentMapFailsClosed() throws Exception {
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc3");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack3=dc2,/rack4=dc3");
    DatacenterFilePolicy saved = DatacenterFilePolicy.synchronous("dc1", 1,
        Collections.singletonList("dc2"));
    assertThrows(IOException.class, () -> policy(conf).forFilePolicy(saved));
  }

  @Test
  public void testProvidedStorageCannotSubstituteForGeographicCopies() {
    DatanodeStorageInfo provided = DFSTestUtil.createDatanodeStorageInfo("provided", "10.0.0.91",
        "/rack1", "provided-host", StorageType.PROVIDED, null);
    BlockPlacementPolicyDatacenter p = policy(conf);
    IOException failure = assertThrows(IOException.class,
        () -> p.validateNewBlockTargets(3, new DatanodeStorageInfo[]{provided}));
    assertTrue(failure.getMessage().contains("PROVIDED"));
    assertTrue(p.chooseReplicasToDelete(Collections.singletonList(provided),
        Collections.singletonList(provided), 3, new ArrayList<>(), null, null).isEmpty());
  }

  @Test
  public void testConfigurationFailsClosed() {
    Configuration c = configuration(1, true);
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack1=dc1,/rack1=dc2");
    assertThrows(IllegalArgumentException.class, () -> policy(c));
    Configuration ec = configuration(1, true);
    ec.set(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class.getName());
    assertThrows(IllegalArgumentException.class, () -> policy(ec));
  }
}
