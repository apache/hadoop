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
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncContract;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** Volatile scheduling hints cannot discard or authorize a durable delivery. */
public class TestDatacenterAsyncDeliveryMonitor {
  @Test
  public void testDocumentedDefaultsKeepTheFeaturesOptIn() {
    var conf = new org.apache.hadoop.hdfs.HdfsConfiguration();
    assertEquals("false", conf.get(DatacenterAsyncContract.ENABLED_KEY));
    assertEquals("false", conf.get(DatacenterAsyncContract.HFLUSH_SYNC_KEY));
    assertEquals("false", conf.get("dfs.client.datacenter.async.enabled"));
    assertEquals("false", conf.get("dfs.namenode.standby.reads.enabled"));
    assertEquals("false", conf.get("dfs.client.failover.standby.reads.enabled"));
    assertEquals("false", conf.get("dfs.namenode.autonomous.reads.enabled"));
    assertEquals("false", conf.get("dfs.client.autonomous.reads.enabled"));
    assertEquals("true", conf.get(DatacenterAsyncDeliveryMonitor.ENABLED_KEY));
    assertEquals("false", conf.get(DatacenterAsyncDeliveryMonitor.PREFIX_ENABLED_KEY));
    assertEquals("1000", conf.get(DatacenterAsyncDeliveryMonitor.INTERVAL_KEY));
    assertEquals("30000", conf.get(DatacenterAsyncDeliveryMonitor.RPC_TIMEOUT_KEY));
  }

  @Test
  public void testDisabledLifecycleAndInvalidSchedulingConfiguration() throws Exception {
    var ns = mock(FSNamesystem.class);
    var conf = new Configuration(false);
    var globalOff = new DatacenterAsyncDeliveryMonitor(ns, conf);
    globalOff.start();
    assertFalse(globalOff.isRunning());
    globalOff.stop();
    conf.setBoolean(DatacenterAsyncContract.ENABLED_KEY, true);
    conf.setBoolean(DatacenterAsyncDeliveryMonitor.ENABLED_KEY, false);
    var localOff = new DatacenterAsyncDeliveryMonitor(ns, conf);
    localOff.start();
    assertFalse(localOff.isRunning());
    localOff.stop();
    verifyNoInteractions(ns);
    for (String key : new String[]{DatacenterAsyncDeliveryMonitor.SCAN_KEY,
        DatacenterAsyncDeliveryMonitor.RETRY_KEY, DatacenterAsyncDeliveryMonitor.MAX_RETRY_KEY,
        DatacenterAsyncDeliveryMonitor.ENTRIES_KEY, DatacenterAsyncDeliveryMonitor.BLOCK_KEY,
        DatacenterAsyncDeliveryMonitor.RATE_KEY}) {
      var invalid = new Configuration(false);
      invalid.setLong(key, -1);
      assertThrows(IOException.class, () -> new DatacenterAsyncDeliveryMonitor(null, invalid));
    }
    var invalid = new Configuration(false);
    invalid.setInt(DatacenterAsyncDeliveryMonitor.RETRY_KEY, 100);
    invalid.setInt(DatacenterAsyncDeliveryMonitor.MAX_RETRY_KEY, 99);
    assertThrows(IOException.class, () -> new DatacenterAsyncDeliveryMonitor(null, invalid));
  }

  @Test
  public void testFailedSlotDoesNotDelayOtherJobsAndEvictionLosesOnlyHint() {
    var schedule = new DatacenterAsyncDeliveryMonitor.Schedule(10, 40, 2, 0, 0);
    schedule.failed("a", 0);
    assertFalse(schedule.ready("a", 1025, 9));
    assertTrue(schedule.ready("b", 1025, 0));
    schedule.failed("a", 10);
    assertFalse(schedule.ready("a", 1025, 29));
    assertTrue(schedule.ready("b", 1025, 11));
    schedule.failed("b", 10);
    schedule.failed("c", 10);
    assertTrue(schedule.ready("a", 1025, 11)); // Evicted hint, not a completion.
    schedule.completed("b");
    assertTrue(schedule.ready("b", 1025, 11));
  }

  @Test
  public void testLogicalAdmissionPacingAndSizeDeferralDoNotDropJob() {
    var schedule = new DatacenterAsyncDeliveryMonitor.Schedule(10, 40, 2, 4096, 1000);
    assertFalse(schedule.ready("large", 4097, 0));
    assertFalse(schedule.ready("empty", 0, 0));
    assertTrue(schedule.ready("small", 1500, 0));
    schedule.admitted(1500, 0);
    assertFalse(schedule.ready("other", 1025, 1499));
    assertTrue(schedule.ready("other", 1025, 1500));
    schedule.admitted(1025, 1500);
    assertFalse(schedule.ready("small", 1500, 2524));
    assertTrue(schedule.ready("small", 1500, 2525));
    var overflow = new DatacenterAsyncDeliveryMonitor.Schedule(10, 40, 2, 0, 1);
    overflow.admitted(Long.MAX_VALUE, 1);
    assertFalse(overflow.ready("other", 1, 100));
    assertTrue(overflow.ready("other", 1, Long.MAX_VALUE));
  }
}
