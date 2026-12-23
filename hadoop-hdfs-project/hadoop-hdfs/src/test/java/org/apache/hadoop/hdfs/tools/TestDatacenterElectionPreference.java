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
package org.apache.hadoop.hdfs.tools;

import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.ServiceFailedException;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TestDatacenterElectionPreference {
  private final AtomicLong now = new AtomicLong(1000);

  private Configuration configuration() {
    Configuration conf = new Configuration(false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_ENABLED_KEY, true);
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + ".ns", "dc1");
    conf.setLong(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_KEY, 100);
    conf.set(HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns", "nn0,nn1,nn2");
    for (int i = 0; i < 3; i++) {
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + ".ns.nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    return conf;
  }

  private DatacenterElectionPreference policy(Configuration conf, String nn) {
    return new DatacenterElectionPreference(conf, "ns", nn, now::get);
  }

  @Test
  public void testDisabledIgnoresIncompleteTopology() throws Exception {
    policy(new Configuration(false), "absent").checkPromotion();
  }

  @Test
  public void testPrimaryNeverYields() throws Exception {
    policy(configuration(), "nn0").checkPromotion();
    policy(configuration(), "nn1").checkPromotion();
  }

  @Test
  public void testSecondaryBoundedWindow() throws Exception {
    DatacenterElectionPreference p = policy(configuration(), "nn2");
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1099);
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1100);
    p.checkPromotion();
    assertEquals(2, p.getDeferrals());
    now.set(1200);
    p.checkPromotion();
  }

  @Test
  public void testStableOtherOwnerRearmsOnlyOnce() throws Exception {
    DatacenterElectionPreference p = policy(configuration(), "nn2");
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1100);
    p.checkPromotion();
    p.standbyObserved();
    now.set(1200);
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1300);
    p.checkPromotion();
    p.checkPromotion(); // consumed observation cannot restart the window
  }

  @Test
  public void testBriefContenderAndDisconnectDoNotExtendWindow() throws Exception {
    DatacenterElectionPreference p = policy(configuration(), "nn2");
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1050);
    p.standbyObserved();
    now.set(1100);
    p.checkPromotion();
    p.standbyObserved();
    p.neutralObserved();
    now.set(1500);
    p.checkPromotion();
  }

  @Test
  public void testNameserviceDisableOverridesGlobalEnable() throws Exception {
    Configuration c = configuration();
    c.setBoolean(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_ENABLED_KEY + ".ns", false);
    c.unset(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + ".ns");
    policy(c, "nn2").checkPromotion();
  }

  @Test
  public void testNameservicePeriodOverride() throws Exception {
    Configuration c = configuration();
    c.setLong(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_KEY + ".ns", 200);
    DatacenterElectionPreference p = policy(c, "nn2");
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1100);
    assertThrows(ServiceFailedException.class, p::checkPromotion);
    now.set(1200);
    p.checkPromotion();
  }

  @Test
  public void testRejectsMissingPrimaryAndLocalIdentity() {
    Configuration c = configuration();
    c.unset(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + ".ns");
    assertThrows(IllegalArgumentException.class, () -> policy(c, "nn2"));
    assertThrows(IllegalArgumentException.class, () -> policy(configuration(), "missing"));
  }

  @Test
  public void testRejectsIncompleteAndUnrepresentedTopology() {
    Configuration c = configuration();
    c.unset(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + ".ns.nn0");
    assertThrows(IllegalArgumentException.class, () -> policy(c, "nn2"));
    Configuration other = configuration();
    other.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + ".ns", "absent");
    assertThrows(IllegalArgumentException.class, () -> policy(other, "nn2"));
  }

  @Test
  public void testRejectsUnboundedOrNonpositivePeriod() {
    for (long value : new long[]{-1, 0, 60001}) {
      Configuration c = configuration();
      c.setLong(DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_KEY, value);
      assertThrows(IllegalArgumentException.class, () -> policy(c, "nn2"));
    }
  }
}
