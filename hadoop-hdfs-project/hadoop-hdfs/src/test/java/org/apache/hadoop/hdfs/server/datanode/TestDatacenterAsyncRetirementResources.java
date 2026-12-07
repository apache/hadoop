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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Deterministic read accounting, shared admission and fake-clock rate/deadline checks. */
public class TestDatacenterAsyncRetirementResources {
  private static final class FakeClock implements DatacenterAsyncRetirementResources.Clock {
    private long nanos;
    private boolean interrupt;
    private long wallOffset;
    public long wall() {
      return 1000 + nanos / 1000000 + wallOffset;
    }
    public long nano() {
      return nanos;
    }
    public void sleep(long delay) throws InterruptedException {
      if (interrupt) {
        throw new InterruptedException("test throttle interrupt");
      }
      nanos += delay;
    }
  }

  @Test
  public void testActualRepeatedReadAccountingAndPerRpcBudgetReset() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncRetirementResources.BUDGET_KEY, 100);
    var resource = new DatacenterAsyncRetirementResources(conf, new FakeClock());
    assertThrows(IOException.class, () -> resource.execute(31000, () -> {
      try (var in = DatacenterAsyncRetirementResources.track(new ByteArrayInputStream(
          new byte[80]))) {
        in.readNBytes(80);
      }
      DatacenterAsyncRetirementResources.charge(30); // A repeated pass counts again.
      return new byte[0];
    }));
    assertEquals(110L, resource.status().get("readBytes"));
    assertEquals(0, resource.status().get("activeRpcs"));
    assertEquals(1L, resource.status().get("budgetOrDeadlineRejected"));
    resource.execute(31000, () -> {
      DatacenterAsyncRetirementResources.charge(100);
      return new byte[0];
    });
    DatacenterAsyncRetirementResources.charge(1000); // No scope leak into unrelated operations.
    assertEquals(210L, resource.status().get("readBytes"));
    assertEquals(1L, resource.status().get("succeeded"));
  }

  @Test
  public void testSharedRateWaitAndDeadlineRefusalAreDeterministic() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncRetirementResources.RATE_KEY, 1000);
    var clock = new FakeClock();
    var resource = new DatacenterAsyncRetirementResources(conf, clock);
    for (int pass = 0; pass < 2; pass++) {
      resource.execute(31000, () -> {
        DatacenterAsyncRetirementResources.charge(100);
        return new byte[0];
      });
    }
    assertEquals(200000000L, clock.nano());
    assertEquals(200000000L, resource.status().get("throttleWaitNanos"));
    assertThrows(IOException.class, () -> resource.execute(clock.wall() + 50, () -> {
      DatacenterAsyncRetirementResources.charge(100);
      return new byte[0];
    }));
    assertEquals(0, resource.status().get("activeRpcs"));
    clock.interrupt = true;
    try {
      assertThrows(IOException.class, () -> resource.execute(31000, () -> {
        DatacenterAsyncRetirementResources.charge(1);
        return new byte[0];
      }));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertEquals(0, resource.status().get("activeRpcs"));
  }

  @Test
  public void testBusyRequestFailsWhileServerOperationStillOwnsSlot() throws Exception {
    var resource = new DatacenterAsyncRetirementResources(new Configuration(false));
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      var outstanding = executor.submit(() -> resource.execute(Long.MAX_VALUE, () -> {
        entered.countDown();
        try {
          if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
            throw new IOException("test admission release timed out");
          }
        } catch (InterruptedException failure) {
          Thread.currentThread().interrupt();
          throw new IOException(failure);
        }
        return new byte[0];
      }));
      assertTrue(entered.await(3, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(IOException.class, () -> resource.execute(Long.MAX_VALUE, () -> new byte[0]));
      assertEquals(1, resource.status().get("activeRpcs"));
      assertEquals(1L, resource.status().get("busyRejected"));
      release.countDown();
      outstanding.get(3, java.util.concurrent.TimeUnit.SECONDS);
      resource.execute(Long.MAX_VALUE, () -> new byte[0]);
      assertEquals(0, resource.status().get("activeRpcs"));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testInvalidLimitsAndExpiredScopeRejectWithoutLeakingPermit() throws Exception {
    for (String key : new String[]{DatacenterAsyncRetirementResources.CONCURRENT_KEY,
        DatacenterAsyncRetirementResources.RATE_KEY,
        DatacenterAsyncRetirementResources.BUDGET_KEY}) {
      var conf = new Configuration(false);
      conf.setLong(key, -1);
      assertThrows(IllegalArgumentException.class,
          () -> new DatacenterAsyncRetirementResources(conf));
    }
    var conf = new Configuration(false);
    conf.setInt(DatacenterAsyncRetirementResources.CONCURRENT_KEY, 65);
    assertThrows(IllegalArgumentException.class,
        () -> new DatacenterAsyncRetirementResources(conf));
    var clock = new FakeClock();
    var resource = new DatacenterAsyncRetirementResources(new Configuration(false), clock);
    assertThrows(IOException.class, () -> resource.execute(1000, () -> new byte[0]));
    assertThrows(IOException.class, () -> resource.execute(31000, () -> {
      clock.nanos = 31000000000L;
      clock.wallOffset = -40000; // Wall rollback cannot renew the monotonic RPC budget.
      DatacenterAsyncRetirementResources.charge(1);
      return new byte[0];
    }));
    assertEquals(0, resource.status().get("activeRpcs"));
  }
}
