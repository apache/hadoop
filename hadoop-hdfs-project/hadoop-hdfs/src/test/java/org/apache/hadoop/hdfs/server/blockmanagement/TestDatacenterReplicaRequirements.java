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
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

public class TestDatacenterReplicaRequirements {
  private Map<String, String> racks() {
    Map<String, String> map = new HashMap<>();
    map.put("/rack1", "dc1");
    map.put("/rack2", "dc1");
    map.put("/rack3", "dc2");
    map.put("/rack4", "dc3");
    return map;
  }

  private DatanodeInfo dn(String id, String rack) {
    return new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(new DatanodeID("127.0.0.1", "localhost", id, 5000, 5001, 5002, 5003))
        .setNetworkLocation(rack).build();
  }

  private DatacenterReplicaRequirements threeSites(int rf, int local) {
    return new DatacenterReplicaRequirements("dc1", rf, local,
        Arrays.asList("dc2", "dc3"), racks());
  }

  @ParameterizedTest
  @CsvSource({"2,1", "3,1", "3,2", "4,2"})
  public void testTwoSitesPermitSufficientRF(int rf, int local) {
    assertDoesNotThrow(() -> new DatacenterReplicaRequirements("dc1", rf, local,
        Collections.singletonList("dc2"), racks()));
  }

  @Test
  public void testTwoSitesRF3RequiresConfiguredPrimaryMinimum() {
    DatacenterReplicaRequirements p = new DatacenterReplicaRequirements("dc1", 3, 2,
        Collections.singletonList("dc2"), racks());
    assertTrue(p.verify(new DatanodeInfo[]{dn("a", "/rack1"), dn("b", "/rack2"),
        dn("c", "/rack3")}).isPlacementPolicySatisfied());
    assertFalse(p.verify(new DatanodeInfo[]{dn("a", "/rack1"), dn("b", "/rack3"),
        dn("c", "/rack3")}).isPlacementPolicySatisfied());
  }

  @Test
  public void testThreeSitesRF3OneEach() {
    assertTrue(threeSites(3, 1).verify(new DatanodeInfo[]{
        dn("a", "/rack1"), dn("b", "/rack3"), dn("c", "/rack4")})
        .isPlacementPolicySatisfied());
  }

  @Test
  public void testStrongerLocalProtectionOptionalRF4() {
    assertThrows(IllegalArgumentException.class, () -> threeSites(3, 2));
    DatacenterReplicaRequirements p = threeSites(4, 2);
    assertTrue(p.verify(new DatanodeInfo[]{dn("a", "/rack1"), dn("b", "/rack2"),
        dn("c", "/rack3"), dn("d", "/rack4")}).isPlacementPolicySatisfied());
  }

  @Test
  public void testDifferentRacksAreNotDifferentDatacenters() {
    BlockPlacementStatus s = threeSites(3, 1).verify(new DatanodeInfo[]{
        dn("a", "/rack1"), dn("b", "/rack2"), dn("c", "/rack3")});
    assertFalse(s.isPlacementPolicySatisfied());
    assertEquals(1, s.getAdditionalReplicasRequired());
    assertTrue(s.getErrorDescription().contains("dc3=1"));
  }

  @Test
  public void testOneDNWithTwoStorageReportsCountsOnce() {
    assertEquals(1, threeSites(4, 2).verify(new DatanodeInfo[]{dn("a", "/rack1"),
        dn("a", "/rack1"), dn("c", "/rack3"), dn("d", "/rack4")})
        .getAdditionalReplicasRequired());
  }

  @Test
  public void testUnknownRackNeverSatisfiesPrimaryMinimum() {
    DatacenterReplicaRequirements p = threeSites(3, 1);
    DatanodeInfo[] locs = {dn("a", "/unknown"), dn("b", "/rack3"), dn("c", "/rack4")};
    assertFalse(p.hasPrimaryMinimum(locs));
    assertEquals(1, p.verify(locs).getAdditionalReplicasRequired());
  }

  @Test
  public void testGlobalAndSiteDeficitsAreNotDoubleCounted() {
    assertEquals(3, threeSites(3, 1).verify(new DatanodeInfo[0])
        .getAdditionalReplicasRequired());
    assertEquals(2, threeSites(3, 1).verify(new DatanodeInfo[]{dn("a", "/rack1")})
        .getAdditionalReplicasRequired());
  }

  @Test
  public void testReplicaRemovalPreservesRemoteAndPrimaryMinimum() {
    DatacenterReplicaRequirements p = threeSites(3, 1);
    DatanodeInfo[] locs = {dn("a", "/rack1"), dn("b", "/rack2"),
        dn("c", "/rack3"), dn("d", "/rack4")};
    assertTrue(p.canRemove(locs, "a"));
    assertFalse(p.canRemove(locs, "c"));
    assertFalse(threeSites(4, 2).canRemove(locs, "a"));
  }

  @Test
  public void testPrimaryRackMinimumAndRemoteDeficitsRemainIndependent() {
    DatacenterReplicaRequirements p = new DatacenterReplicaRequirements("dc1", 4, 2, 2,
        Arrays.asList("dc2", "dc3"), racks());
    DatanodeInfo[] missing = {dn("a", "/rack1"), dn("b", "/rack1"), dn("c", "/rack3")};
    assertEquals(2, p.verify(missing).getAdditionalReplicasRequired(),
        "a primary rack and a remote DC require different new replicas");
    DatanodeInfo[] complete = {dn("a", "/rack1"), dn("b", "/rack1"),
        dn("c", "/rack3"), dn("d", "/rack4"), dn("e", "/rack2")};
    assertTrue(p.verify(complete).isPlacementPolicySatisfied());
    assertTrue(p.canRemove(complete, "a"));
    assertFalse(p.canRemove(complete, "e"), "the last copy on the second primary rack is needed");
    assertFalse(p.canRemove(complete, "d"), "the last copy in a required remote DC is needed");
    assertEquals(1, p.verify(new DatanodeInfo[]{dn("a", "/rack1"), dn("a", "/rack1"),
        dn("c", "/rack3"), dn("d", "/rack4")}).getAdditionalReplicasRequired());
    assertThrows(IllegalArgumentException.class, () -> new DatacenterReplicaRequirements(
        "dc1", 4, 2, 3, Arrays.asList("dc2", "dc3"), racks()));
  }

  @Test
  public void testConflictingDNAndRackIdentitiesRejected() {
    assertThrows(IllegalArgumentException.class, () -> threeSites(3, 1)
        .verify(new DatanodeInfo[]{dn("a", "/rack1"), dn("a", "/rack3")}));
    Map<String, String> map = racks();
    map.put("/rack1/", "dc2");
    assertThrows(IllegalArgumentException.class, () -> new DatacenterReplicaRequirements(
        "dc1", 3, 1, Arrays.asList("dc2", "dc3"), map));
  }

  @Test
  public void testRequiredSitesAndInvalidCountsRejected() {
    assertThrows(IllegalArgumentException.class, () -> threeSites(0, 1));
    assertThrows(IllegalArgumentException.class, () -> threeSites(3, 0));
    assertThrows(IllegalArgumentException.class, () -> threeSites(32768, 1));
    assertThrows(IllegalArgumentException.class, () -> new DatacenterReplicaRequirements(
        "dc1", 3, 1, Arrays.asList("dc2", "dc2"), racks()));
    assertThrows(IllegalArgumentException.class, () -> new DatacenterReplicaRequirements(
        "dc1", 3, 1, Collections.singletonList("dc1"), racks()));
    Map<String, String> map = racks();
    map.remove("/rack4");
    assertThrows(IllegalArgumentException.class, () -> new DatacenterReplicaRequirements(
        "dc1", 3, 1, Arrays.asList("dc2", "dc3"), map));
  }
}
