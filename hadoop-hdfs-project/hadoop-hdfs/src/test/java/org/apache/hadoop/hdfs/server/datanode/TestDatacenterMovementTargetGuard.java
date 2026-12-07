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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Target exclusion is per DN and block identity, across generation changes. */
@Timeout(30)
public class TestDatacenterMovementTargetGuard {
  private static ExtendedBlock block(String pool, long id, long generation) {
    return new ExtendedBlock(pool, id, 1024, generation);
  }

  @Test
  public void testGenerationChangeCannotBypassOwner() {
    DatacenterMovementTargetGuard guard = new DatacenterMovementTargetGuard();
    try (DatacenterMovementTargetGuard.Lease lease =
        guard.acquire(block("pool", 1, 10))) {
      assertNotNull(lease);
      assertNull(guard.acquire(block("pool", 1, 11)));
      assertEquals(1, guard.pending());
    }
    try (DatacenterMovementTargetGuard.Lease retry =
        guard.acquire(block("pool", 1, 11))) {
      assertNotNull(retry);
    }
    assertEquals(0, guard.pending());
  }

  @Test
  public void testDifferentBlocksAndPoolsAreIndependent() {
    DatacenterMovementTargetGuard guard = new DatacenterMovementTargetGuard();
    try (DatacenterMovementTargetGuard.Lease first =
             guard.acquire(block("pool", 1, 10));
         DatacenterMovementTargetGuard.Lease second =
             guard.acquire(block("pool", 2, 10));
         DatacenterMovementTargetGuard.Lease third =
             guard.acquire(block("other-pool", 1, 10))) {
      assertNotNull(first);
      assertNotNull(second);
      assertNotNull(third);
      assertEquals(3, guard.pending());
    }
    assertEquals(0, guard.pending());
  }

  @Test
  public void testDifferentDataNodesAreIndependent() {
    DatacenterMovementTargetGuard first = new DatacenterMovementTargetGuard();
    DatacenterMovementTargetGuard second = new DatacenterMovementTargetGuard();
    try (DatacenterMovementTargetGuard.Lease a =
             first.acquire(block("pool", 1, 10));
         DatacenterMovementTargetGuard.Lease b =
             second.acquire(block("pool", 1, 10))) {
      assertNotNull(a);
      assertNotNull(b);
    }
    assertEquals(0, first.pending());
    assertEquals(0, second.pending());
  }

  @Test
  public void testClosingOldLeaseTwiceCannotReleaseNewOwner() {
    DatacenterMovementTargetGuard guard = new DatacenterMovementTargetGuard();
    DatacenterMovementTargetGuard.Lease old = guard.acquire(block("pool", 1, 10));
    assertNotNull(old);
    old.close();
    try (DatacenterMovementTargetGuard.Lease current =
        guard.acquire(block("pool", 1, 11))) {
      assertNotNull(current);
      old.close();
      assertNull(guard.acquire(block("pool", 1, 12)));
      assertEquals(1, guard.pending());
    }
    assertEquals(0, guard.pending());
  }

  @Test
  public void testConcurrentAttemptsHaveOneOwner() throws Exception {
    DatacenterMovementTargetGuard guard = new DatacenterMovementTargetGuard();
    ExecutorService workers = Executors.newFixedThreadPool(8);
    CyclicBarrier ready = new CyclicBarrier(8);
    List<Future<DatacenterMovementTargetGuard.Lease>> attempts = new ArrayList<>();
    List<DatacenterMovementTargetGuard.Lease> owners = new ArrayList<>();
    try {
      for (int i = 0; i < 8; i++) {
        attempts.add(workers.submit(() -> {
          ready.await(10, TimeUnit.SECONDS);
          return guard.acquire(block("pool", 1, 10));
        }));
      }
      // Keep the winner held until every contender has attempted acquisition.
      for (Future<DatacenterMovementTargetGuard.Lease> attempt : attempts) {
        DatacenterMovementTargetGuard.Lease lease = attempt.get(10, TimeUnit.SECONDS);
        if (lease != null) {
          owners.add(lease);
        }
      }
      assertEquals(1, owners.size());
      assertEquals(1, guard.pending());
    } finally {
      workers.shutdownNow();
      for (Future<DatacenterMovementTargetGuard.Lease> attempt : attempts) {
        if (attempt.isDone() && !attempt.isCancelled()) {
          DatacenterMovementTargetGuard.Lease lease = attempt.get();
          if (lease != null) {
            lease.close();
          }
        }
      }
    }
    assertEquals(0, guard.pending());
  }
}
