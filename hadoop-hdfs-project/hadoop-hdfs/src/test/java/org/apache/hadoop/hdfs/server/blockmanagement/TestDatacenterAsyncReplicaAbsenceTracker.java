/*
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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.junit.jupiter.api.Test;

public class TestDatacenterAsyncReplicaAbsenceTracker {
  @Test
  public void testDistinctReportsAndAuthorityBoundaries() throws Exception {
    var node = BlockManagerTestUtil.getLocalDatanodeDescriptor(true);
    var storage = node.getStorageInfos()[0];
    var id = new DatacenterAsyncBlockRecord.Identity(41,
        new ExtendedBlock("BP-test", 101, 513, 17), 7, UUID.randomUUID().toString(),
        new byte[32], new byte[32]);
    var tracker = new DatacenterAsyncReplicaAbsenceTracker();
    storage.recordAsyncFullReport(100);
    assertFalse(tracker.confirmed(id, storage, 7));
    storage.recordAsyncFullReport(101);
    assertFalse(tracker.confirmed(id, storage, 7));
    storage.recordAsyncFullReport(101); // Same report/retry is not new negative evidence.
    storage.recordAsyncFullReport(99); // Late pre-floor report is not new evidence either.
    assertFalse(tracker.confirmed(id, storage, 7));
    storage.recordAsyncFullReport(102);
    assertTrue(tracker.confirmed(id, storage, 7));
    tracker.reset(id, node.getDatanodeUuid(), storage.getStorageID()); // New physical receipt.
    assertFalse(tracker.confirmed(id, storage, 7));
    storage.recordAsyncFullReport(103);
    storage.recordAsyncFullReport(104);
    assertFalse(tracker.confirmed(id, storage, 8)); // New authority cannot inherit a floor.
    storage.recordAsyncFullReport(105);
    storage.recordAsyncFullReport(106);
    assertTrue(tracker.confirmed(id, storage, 8));
    storage.setBlockReportCount(0); // Registration, including report-ID stream restart.
    storage.recordAsyncFullReport(-10);
    assertFalse(tracker.confirmed(id, storage, 8));
    storage.recordAsyncFullReport(-9);
    storage.recordAsyncFullReport(-8);
    assertTrue(tracker.confirmed(id, storage, 8));
    tracker.clear();
    assertFalse(tracker.confirmed(id, storage, 8));
  }
}
