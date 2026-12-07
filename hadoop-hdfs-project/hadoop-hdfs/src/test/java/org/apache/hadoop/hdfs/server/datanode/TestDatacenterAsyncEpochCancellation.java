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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real blocked socket abort, not an actual DataXceiver/pipeline fencing claim. */
@Timeout(30)
public class TestDatacenterAsyncEpochCancellation {
  @TempDir
  private Path temp;

  @Test
  public void testBlockedSocketExitsBeforePersistedEpochOpens() throws Exception {
    Path root = temp.resolve("socket-guard");
    ExecutorService threads = Executors.newSingleThreadExecutor();
    try (DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(
        Collections.singletonList(root), "BP-cancel", "dn-one", 3);
        ServerSocket listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        Socket client = new Socket(InetAddress.getLoopbackAddress(), listener.getLocalPort());
        Socket receiver = listener.accept()) {
      guard.installAuthority(3, 5000);
      CountDownLatch entered = new CountDownLatch(1);
      CountDownLatch exited = new CountDownLatch(1);
      AtomicInteger cancellations = new AtomicInteger();
      Future<Boolean> oldReceiver = threads.submit(() -> {
        try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(3, () -> {
          cancellations.incrementAndGet();
          receiver.close();
        })) {
          entered.countDown();
          try {
            receiver.getInputStream().read();
            return false; // No bytes/EOF/success ACK is allowed to satisfy this test.
          } catch (IOException cancelled) {
            assertThrows(IOException.class, lease::check);
            return true;
          }
        } finally {
          exited.countDown();
        }
      });
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      guard.installAuthority(7, 5000);
      assertTrue(receiver.isClosed());
      assertTrue(oldReceiver.get(5, TimeUnit.SECONDS));
      assertEquals(0, exited.getCount());
      assertEquals(1, cancellations.get());
      assertEquals(7, guard.getEpoch());
      try (DatacenterAsyncEpochGuard.Lease current = guard.acquireMutation(7)) {
        current.check();
      }
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
    } finally {
      threads.shutdownNow();
    }
    try (DatacenterAsyncEpochGuard reloaded = DatacenterAsyncEpochGuard.open(
        Collections.singletonList(root), "BP-cancel", "dn-one")) {
      assertEquals(7, reloaded.getEpoch());
      assertThrows(IOException.class, () -> reloaded.acquireMutation(7));
    }
  }

  @Test
  public void testFailedCancellationIsNotDrainOrPermissionToReleaseLocks() throws Exception {
    Path root = temp.resolve("failed-cancel-guard");
    DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(
        Collections.singletonList(root), "BP-cancel", "dn-one", 3);
    guard.installAuthority(3, 5000);
    AtomicInteger callbacks = new AtomicInteger();
    DatacenterAsyncEpochGuard.Lease outstanding = guard.acquireMutation(3, () -> {
      callbacks.incrementAndGet();
      throw new IOException("Injected native socket close failure");
    });
    try {
      IOException timeout = assertThrows(IOException.class, () -> guard.installAuthority(7, 20));
      assertTrue(timeout.getCause() != null);
      assertEquals(1, callbacks.get());
      assertEquals(3, guard.getEpoch());
      assertThrows(IOException.class, outstanding::check);
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
      assertThrows(IOException.class, guard::close);
      assertEquals(2, callbacks.get());
      assertThrows(IOException.class, () -> DatacenterAsyncEpochGuard.open(
          Collections.singletonList(root), "BP-cancel", "dn-one"));
    } finally {
      outstanding.close();
      guard.close();
    }
    try (DatacenterAsyncEpochGuard reloaded = DatacenterAsyncEpochGuard.open(
        Collections.singletonList(root), "BP-cancel", "dn-one")) {
      assertEquals(3, reloaded.getEpoch(), "Unfinished drain cannot persist the new floor");
      assertThrows(IOException.class, () -> reloaded.acquireMutation(3));
    }
  }
}
