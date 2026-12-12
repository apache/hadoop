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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** Configuration/disabled lifecycle only; native progress is checked with MiniDFS elsewhere. */
public class TestDatacenterAsyncRetirementMonitor {
  @Test
  public void testDefaultOffAndGlobalAsyncOffNeverStartWorker() throws Exception {
    var ns = mock(FSNamesystem.class);
    var conf = new Configuration(false);
    conf.setBoolean(DatacenterAsyncContract.ENABLED_KEY, true);
    var disabled = new DatacenterAsyncRetirementMonitor(ns, conf);
    disabled.start();
    assertFalse(disabled.isRunning());
    disabled.stop();
    conf.setBoolean(DatacenterAsyncRetirementMonitor.ENABLED_KEY, true);
    conf.setBoolean(DatacenterAsyncContract.ENABLED_KEY, false);
    var globalOff = new DatacenterAsyncRetirementMonitor(ns, conf);
    globalOff.start();
    assertFalse(globalOff.isRunning());
    globalOff.stop();
    verifyNoInteractions(ns);
  }

  @Test
  public void testIntervalAndScanBoundsAreValidated() throws Exception {
    for (String key : new String[]{DatacenterAsyncRetirementMonitor.INTERVAL_KEY,
        DatacenterAsyncRetirementMonitor.SCAN_LIMIT_KEY}) {
      int low = key.equals(DatacenterAsyncRetirementMonitor.INTERVAL_KEY) ? 10 : 1;
      int high = key.equals(DatacenterAsyncRetirementMonitor.INTERVAL_KEY) ? 60000 : 1024;
      var conf = new Configuration(false);
      conf.setInt(key, low - 1);
      assertThrows(IOException.class, () -> new DatacenterAsyncRetirementMonitor(null, conf));
      conf.setInt(key, high + 1);
      assertThrows(IOException.class, () -> new DatacenterAsyncRetirementMonitor(null, conf));
      conf.setInt(key, low);
      new DatacenterAsyncRetirementMonitor(null, conf);
      conf.setInt(key, high);
      new DatacenterAsyncRetirementMonitor(null, conf);
    }
  }
}
