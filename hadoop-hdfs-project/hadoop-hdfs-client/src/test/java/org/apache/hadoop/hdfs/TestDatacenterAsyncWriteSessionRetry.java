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
package org.apache.hadoop.hdfs;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.ipc.RetriableException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Retry only transient pending-sync authority admission, under one monotonic wait budget. */
public class TestDatacenterAsyncWriteSessionRetry {
  private static final class Clock implements DatacenterAsyncWriteSession.RetryClock {
    private long now;
    private boolean interrupt;
    public long now() {
      return now;
    }
    public void sleep(long pause) throws InterruptedException {
      if (interrupt) {
        throw new InterruptedException("test checkpoint wait interrupt");
      }
      now += pause;
    }
  }

  @Test
  public void testPendingSyncRetriesAndOrdinaryFailurePropagates() throws Exception {
    var clock = new Clock();
    var calls = new AtomicInteger();
    String result = DatacenterAsyncWriteSession.retryPendingSync(() -> {
      int count = calls.incrementAndGet();
      if (count == 1) {
        throw new RemoteException(RetriableException.class.getName(), "pending");
      }
      if (count == 2) {
        throw new RetriableException("pending again");
      }
      return "current revalidated authority";
    }, 1000, clock);
    assertEquals("current revalidated authority", result);
    assertEquals(3, calls.get());
    assertEquals(30, clock.now());
    var permanent = new IOException("ownership or invalid proof");
    assertSame(permanent, assertThrows(IOException.class,
        () -> DatacenterAsyncWriteSession.retryPendingSync(() -> {
          throw permanent;
        }, 1000, clock)));
    assertEquals(30, clock.now());
  }

  @Test
  public void testOriginalMonotonicWaitBudgetIsNotRenewed() {
    var clock = new Clock();
    var calls = new AtomicInteger();
    var pending = new RetriableException("still queued");
    assertSame(pending, assertThrows(IOException.class,
        () -> DatacenterAsyncWriteSession.retryPendingSync(() -> {
          calls.incrementAndGet();
          throw pending;
        }, 30, clock)));
    assertEquals(2, calls.get());
    assertEquals(30, clock.now());
  }

  @Test
  public void testInterruptedWaitPreservesFlagAndStopsRetry() {
    var clock = new Clock();
    clock.interrupt = true;
    try {
      assertThrows(InterruptedIOException.class,
          () -> DatacenterAsyncWriteSession.retryPendingSync(() -> {
            throw new RetriableException("queued");
          }, 1000, clock));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }
}
