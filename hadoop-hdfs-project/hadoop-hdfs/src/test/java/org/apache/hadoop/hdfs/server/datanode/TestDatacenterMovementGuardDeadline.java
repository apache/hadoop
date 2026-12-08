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
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.ipc.RpcCallDeadline;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
public class TestDatacenterMovementGuardDeadline {
  @Test
  public void testPositiveTimeoutRequiredOnlyWhenGuardEnabled() {
    Configuration conf = new HdfsConfiguration();
    assertEquals(5000, new DNConf(new Configured(conf)).getDatacenterMovementGuardTimeoutMs());
    conf.setLong(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_TIMEOUT_MS_KEY, 0);
    assertDoesNotThrow(() -> new DNConf(new Configured(conf)));
    conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    assertThrows(IllegalArgumentException.class, () -> new DNConf(new Configured(conf)));
    conf.setLong(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_TIMEOUT_MS_KEY, -1);
    assertThrows(IllegalArgumentException.class, () -> new DNConf(new Configured(conf)));
  }

  @Test
  public void testGrantDenyAndOriginalFailure() throws Exception {
    assertDoesNotThrow(() -> DatacenterMovementGuard.requireAdmission(2000, () -> true));
    assertThrows(IOException.class,
        () -> DatacenterMovementGuard.requireAdmission(2000, () -> false));
    IOException failure = new IOException("unavailable NN");
    assertSame(failure, assertThrows(IOException.class,
        () -> DatacenterMovementGuard.requireAdmission(2000, () -> {
          throw failure;
        })));
    assertNull(RpcCallDeadline.current());
  }

  @Test
  public void testLatePositiveGrantCannotReachTransferContinuation() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch entered = new CountDownLatch(1);
    AtomicBoolean transferred = new AtomicBoolean();
    try {
      long start = System.nanoTime();
      assertThrows(SocketTimeoutException.class, () -> {
        DatacenterMovementGuard.requireAdmission(300, () -> {
          entered.countDown();
          assertTrue(release.await(10, TimeUnit.SECONDS));
          return true;
        });
        transferred.set(true);
      });
      assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 3000);
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      assertFalse(transferred.get());
    } finally {
      release.countDown();
    }
    GenericTestUtils.waitFor(() -> RpcCallDeadline.getMetrics().getActiveWorkers() == 0, 10, 3000);
    assertFalse(transferred.get());
    assertEquals(0, RpcCallDeadline.getMetrics().getOutstandingCalls());
    assertEquals(0, RpcCallDeadline.getMetrics().getPendingCancellationRegistrations());
  }

  @Test
  public void testCallerInterruptionFailsClosedAndPreservesInterrupt() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean expectedFailure = new AtomicBoolean();
    AtomicBoolean transferred = new AtomicBoolean();
    Thread caller = new Thread(() -> {
      try {
        DatacenterMovementGuard.requireAdmission(5000, () -> {
          entered.countDown();
          release.await(10, TimeUnit.SECONDS);
          return true;
        });
        transferred.set(true);
      } catch (InterruptedIOException failure) {
        expectedFailure.set(Thread.currentThread().isInterrupted());
      } catch (IOException unexpected) {
        throw new AssertionError(unexpected);
      }
    });
    try {
      caller.start();
      assertTrue(entered.await(2, TimeUnit.SECONDS));
      caller.interrupt();
      caller.join(2000);
      assertFalse(caller.isAlive());
      assertTrue(expectedFailure.get());
      assertFalse(transferred.get());
    } finally {
      release.countDown();
      caller.join(2000);
    }
    GenericTestUtils.waitFor(() -> RpcCallDeadline.getMetrics().getActiveWorkers() == 0, 10, 3000);
  }

  @Test
  public void testNestedScopeCannotReplaceGuardBudget() throws Throwable {
    AtomicBoolean queried = new AtomicBoolean();
    RpcCallDeadline.invoke(2000, () -> {
      assertThrows(IOException.class, () -> DatacenterMovementGuard.requireAdmission(100, () -> {
        queried.set(true);
        return true;
      }));
      return null;
    });
    assertFalse(queried.get());
  }
}
