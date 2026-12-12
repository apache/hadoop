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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real blocked socket cancellation and safe reuse of the source executor's thread. */
public class TestDatacenterAsyncDeliveryCancellation {
  @Test
  public void testAbortWakesNativeReadAndLateAbortCannotInterruptNextJob() throws Exception {
    var executor = Executors.newSingleThreadExecutor();
    var cancellation = new DatacenterAsyncDeliverySender.Cancellation();
    var ready = new CountDownLatch(1);
    var nextReady = new CountDownLatch(1);
    var nextRelease = new CountDownLatch(1);
    try (var listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      listener.setSoTimeout(5000);
      var blocked = executor.submit(() -> {
        cancellation.start();
        try (var socket = new Socket(listener.getInetAddress(), listener.getLocalPort())) {
          cancellation.attach(socket);
          socket.setSoTimeout(30000);
          ready.countDown();
          assertThrows(IOException.class, () -> socket.getInputStream().read());
        } finally {
          cancellation.finish();
        }
        return true;
      });
      try (var accepted = listener.accept()) {
        assertTrue(accepted.isConnected());
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        cancellation.close();
        assertTrue(blocked.get(5, TimeUnit.SECONDS));
      }
      var next = executor.submit(() -> {
        nextReady.countDown();
        try {
          return nextRelease.await(5, TimeUnit.SECONDS) && !Thread.currentThread().isInterrupted();
        } catch (InterruptedException wrongOwner) {
          return false;
        }
      });
      assertTrue(nextReady.await(5, TimeUnit.SECONDS));
      cancellation.close(); // The same executor thread now belongs to a different job.
      nextRelease.countDown();
      assertTrue(next.get(5, TimeUnit.SECONDS));
      var beforeStart = new DatacenterAsyncDeliverySender.Cancellation();
      beforeStart.close();
      assertThrows(IOException.class, beforeStart::start);
    } finally {
      nextRelease.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      assertTrue(executor.isTerminated());
    }
  }
}
