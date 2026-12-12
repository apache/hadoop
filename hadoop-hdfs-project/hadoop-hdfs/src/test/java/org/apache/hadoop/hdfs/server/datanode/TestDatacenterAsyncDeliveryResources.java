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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Outbound resource accounting is not a physical receipt or NN credit. */
public class TestDatacenterAsyncDeliveryResources {
  private static final class FakeClock implements DatacenterAsyncDeliveryResources.Clock {
    private long nanos;
    private long wallOffset;
    private boolean interrupt;
    public long wall() {
      return 1000 + nanos / 1000000 + wallOffset;
    }
    public long nano() {
      return nanos;
    }
    public void sleep(long pause) throws InterruptedException {
      if (interrupt) {
        throw new InterruptedException("test source cancellation");
      }
      nanos += pause;
    }
  }

  @Test
  public void testSharedFramedRateCountsChecksumHeaderAndOnlyCompletedWrites() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncDeliveryResources.RATE_KEY, 1000);
    var clock = new FakeClock();
    var resource = new DatacenterAsyncDeliveryResources(conf, clock);
    try (var first = resource.open(80, 31000); var second = resource.open(80, 31000)) {
      first.beforeChunk(80, 4); // 80 DATA +4 checksum +16 framing =100.
      first.chunkWritten(80, 4);
      first.succeeded();
      second.beforeChunk(80, 4); // Reserved but simulate failed socket before completion.
      assertEquals(200000000L, clock.nano());
      assertEquals(200L, resource.status().get("reservedFrameBytes"));
      assertEquals(100L, resource.status().get("completedFrameBytes"));
      assertEquals(80L, resource.status().get("completedPayloadBytes"));
      assertEquals(1L, resource.status().get("returnedReceipts"));
      assertThrows(IOException.class, () -> first.beforeChunk(1, 4));
    }
    assertEquals(0, resource.status().get("activeTransfers"));
  }

  @Test
  public void testServerScopeRetainsCapacityAndPayloadAdmissionDoesNotLeakPermit()
      throws Exception {
    var conf = new Configuration(false);
    conf.setInt(DatacenterAsyncDeliveryResources.CONCURRENT_KEY, 1);
    conf.setLong(DatacenterAsyncDeliveryResources.PAYLOAD_KEY, 8);
    var resource = new DatacenterAsyncDeliveryResources(conf, new FakeClock());
    assertThrows(IOException.class, () -> resource.open(9, 31000));
    var outstanding = resource.open(8, 31000);
    assertThrows(IOException.class, () -> resource.open(8, 31000));
    assertEquals(1, resource.status().get("activeTransfers"));
    assertEquals(1L, resource.status().get("busyRejected"));
    outstanding.close();
    outstanding.close(); // A late cleanup cannot release a second permit.
    assertEquals(0, resource.status().get("activeTransfers"));
    assertThrows(IOException.class, () -> outstanding.beforeChunk(8, 4));
    try (var next = resource.open(8, 31000)) {
      next.beforeChunk(8, 4); // Zero rate means no pacing, not no accounting.
      next.chunkWritten(8, 4);
    }
    assertEquals(28L, resource.status().get("completedFrameBytes"));
    assertThrows(IOException.class, () -> resource.open(8, 1000));
    assertEquals(0, resource.status().get("activeTransfers"));
  }

  @Test
  public void testVerifiedCutoffAndWallRollbackCannotExtendOriginalDeadline() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncDeliveryResources.RATE_KEY, 1000);
    var clock = new FakeClock();
    var resource = new DatacenterAsyncDeliveryResources(conf, clock);
    try (var scope = resource.open(80, 31000)) {
      scope.restrictDeadline(1050);
      assertThrows(IOException.class, () -> scope.beforeChunk(80, 4));
    }
    try (var scope = resource.open(80, 31000)) {
      clock.nanos = 31000000000L;
      clock.wallOffset = -40000;
      assertThrows(IOException.class, () -> scope.beforeChunk(80, 4));
    }
    assertEquals(0L, resource.status().get("completedFrameBytes"));
    assertEquals(0, resource.status().get("activeTransfers"));
  }

  @Test
  public void testThrottleCancellationAndInvalidLimitsFailClosed() throws Exception {
    for (String key : new String[]{DatacenterAsyncDeliveryResources.CONCURRENT_KEY,
        DatacenterAsyncDeliveryResources.RATE_KEY, DatacenterAsyncDeliveryResources.PAYLOAD_KEY}) {
      var bad = new Configuration(false);
      bad.setLong(key, -1);
      assertThrows(IllegalArgumentException.class,
          () -> new DatacenterAsyncDeliveryResources(bad));
    }
    var bad = new Configuration(false);
    bad.setInt(DatacenterAsyncDeliveryResources.CONCURRENT_KEY, 65);
    assertThrows(IllegalArgumentException.class, () -> new DatacenterAsyncDeliveryResources(bad));
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncDeliveryResources.RATE_KEY, 1000);
    var clock = new FakeClock();
    clock.interrupt = true;
    var resource = new DatacenterAsyncDeliveryResources(conf, clock);
    try (var scope = resource.open(80, 31000)) {
      assertThrows(IOException.class, () -> scope.beforeChunk(80, 4));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertEquals(0, resource.status().get("activeTransfers"));
    assertEquals(0L, resource.status().get("completedFrameBytes"));
  }
}
