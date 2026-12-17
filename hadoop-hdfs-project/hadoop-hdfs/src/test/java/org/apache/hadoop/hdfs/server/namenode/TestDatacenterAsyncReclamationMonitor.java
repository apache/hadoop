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

/** Scheduling hints never replace durable progress; real IO/lifecycle is checked with MiniDFS. */
public class TestDatacenterAsyncReclamationMonitor {
  @Test
  public void testAllThreeOptInsAreRequiredBeforeWorkerStart() throws Exception {
    var ns = mock(FSNamesystem.class);
    String[] flags = {DatacenterAsyncContract.ENABLED_KEY,
        DatacenterAsyncReclamationMonitor.DISPATCH_KEY,
        DatacenterAsyncReclamationMonitor.ENABLED_KEY};
    for (String missing : flags) {
      var conf = new Configuration(false);
      for (String key : flags) {
        conf.setBoolean(key, !key.equals(missing));
      }
      var monitor = new DatacenterAsyncReclamationMonitor(ns, conf);
      monitor.start();
      assertFalse(monitor.isRunning());
      assertEquals(0, monitor.attempts());
      assertEquals(0, monitor.completed());
      assertEquals(0, monitor.failures());
      monitor.stop();
    }
    verifyNoInteractions(ns);
  }

  @Test
  public void testRetryBackoffCapsBoundsMemoryAndNeverBecomesAuthority() {
    var retries = new DatacenterAsyncReclamationMonitor.RetrySchedule(10, 40, 2);
    assertTrue(retries.ready("a", 0));
    retries.failed("a", 0);
    assertFalse(retries.ready("a", 9));
    assertTrue(retries.ready("a", 10));
    retries.failed("a", 10);
    assertFalse(retries.ready("a", 29));
    retries.failed("a", 30);
    assertFalse(retries.ready("a", 69));
    retries.failed("a", 70);
    assertFalse(retries.ready("a", 109));
    assertTrue(retries.ready("a", 110));
    retries.failed("b", 70);
    retries.failed("c", 70);
    assertEquals(2, retries.size());
    assertTrue(retries.ready("a", 70)); // Only an evicted hint, not a forgotten durable job.
    retries.completed("b");
    assertEquals(1, retries.size());
    retries.failed("overflow", Long.MAX_VALUE - 1);
    assertFalse(retries.ready("overflow", Long.MAX_VALUE - 1));
    assertTrue(retries.ready("overflow", Long.MAX_VALUE));
  }

  @Test
  public void testInvalidIntervalsScanRetryMemoryAndSizeAreRejected() throws Exception {
    String[] keys = {DatacenterAsyncReclamationMonitor.INTERVAL_KEY,
        DatacenterAsyncReclamationMonitor.SCAN_KEY, DatacenterAsyncReclamationMonitor.RETRY_KEY,
        DatacenterAsyncReclamationMonitor.MAX_RETRY_KEY,
        DatacenterAsyncReclamationMonitor.ENTRIES_KEY,
        DatacenterAsyncReclamationMonitor.BLOCK_BYTES_KEY};
    for (String key : keys) {
      var conf = new Configuration(false);
      conf.setLong(key, -1);
      assertThrows(IOException.class, () -> new DatacenterAsyncReclamationMonitor(null, conf));
    }
    var conf = new Configuration(false);
    conf.setInt(DatacenterAsyncReclamationMonitor.RETRY_KEY, 100);
    conf.setInt(DatacenterAsyncReclamationMonitor.MAX_RETRY_KEY, 99);
    assertThrows(IOException.class, () -> new DatacenterAsyncReclamationMonitor(null, conf));
    conf.setInt(DatacenterAsyncReclamationMonitor.MAX_RETRY_KEY, 60001);
    assertThrows(IOException.class, () -> new DatacenterAsyncReclamationMonitor(null, conf));
    new DatacenterAsyncReclamationMonitor(null, new Configuration(false));
  }
}
