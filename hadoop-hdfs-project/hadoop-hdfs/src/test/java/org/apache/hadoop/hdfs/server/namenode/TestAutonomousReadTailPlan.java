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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Stop/join while promotion holds GLOBAL must not deadlock on tail preparation. */
@Timeout(15)
public class TestAutonomousReadTailPlan {
  @Test
  public void testPreparationLockWaitCanBeInterruptedDuringPromotion() throws Exception {
    FSNamesystem namesystem = mock(FSNamesystem.class);
    ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    CountDownLatch entered = new CountDownLatch(1);
    AtomicReference<Throwable> result = new AtomicReference<>();
    when(namesystem.areAutonomousReadSessionsEnabled()).thenReturn(true);
    doAnswer(call -> {
      entered.countDown();
      lock.readLock().lock();
      return null;
    }).when(namesystem).readLock(RwLockMode.GLOBAL);
    doAnswer(call -> {
      entered.countDown();
      lock.readLock().lockInterruptibly();
      return null;
    }).when(namesystem).readLockInterruptibly(RwLockMode.GLOBAL);
    Thread tailer = new Thread(() -> {
      try {
        AutonomousReadTailPlan.begin(namesystem, new Configuration(false), 0);
        result.set(new AssertionError("Interrupted preparation unexpectedly returned"));
      } catch (Throwable failure) {
        result.set(failure);
      }
    }, "exact-cut-lock-wait");
    tailer.setDaemon(true);
    lock.writeLock().lock();
    try {
      tailer.start();
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      tailer.interrupt();
      tailer.join(3000);
      assertFalse(tailer.isAlive(), "Tailer stop must finish before releasing promotion lock");
      assertTrue(result.get() instanceof InterruptedException, String.valueOf(result.get()));
    } finally {
      lock.writeLock().unlock();
      tailer.interrupt();
      tailer.join(3000);
    }
  }
}
