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

package org.apache.hadoop.ipc;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.SocketFactory;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Cancellation removes one pending RPC, not its shared TCP connection. */
@Timeout(30)
public class TestRpcCallDeadlineIPC {
  @Test
  public void testLateSuccessDoesNotBreakSharedConnection() throws Throwable {
    checkLateResponse(false);
  }

  @Test
  public void testLateErrorDoesNotBreakSharedConnection() throws Throwable {
    checkLateResponse(true);
  }

  private void checkLateResponse(boolean fail) throws Throwable {
    Configuration conf = new Configuration();
    UserGroupInformation.setConfiguration(conf);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch entered = new CountDownLatch(1);
    AtomicInteger completed = new AtomicInteger();
    Server server = new Server("127.0.0.1", 0, LongWritable.class, 4, conf) {
      @Override
      public Writable call(RPC.RpcKind kind, String protocol, Writable request,
          long received) throws IOException {
        if (((LongWritable) request).get() == 1) {
          entered.countDown();
          try {
            release.await();
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          }
          completed.incrementAndGet();
          if (fail) {
            throw new IOException("deliberate late error");
          }
        }
        return request;
      }
    };
    SocketFactory sockets = spy(NetUtils.getDefaultSocketFactory(conf));
    Client client = new Client(LongWritable.class, conf, sockets);
    server.start();
    Client.ConnectionId connection = Client.ConnectionId.getConnectionId(
        NetUtils.getConnectAddress(server), null, UserGroupInformation.getCurrentUser(),
        60000, null, conf);
    try {
      // Warm a single physical connection outside the short deadline.
      assertEquals(0, call(client, connection, 0));
      long cancelled = RpcCallDeadline.getMetrics().getCancelledPendingRpcs();
      assertThrows(SocketTimeoutException.class, () -> RpcCallDeadline.invoke(300,
          () -> call(client, connection, 1)));
      assertEquals(cancelled + 1, RpcCallDeadline.getMetrics().getCancelledPendingRpcs());
      assertEquals(0, RpcCallDeadline.getMetrics().getPendingCancellationRegistrations());
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      // The timed-out server handler is still blocked. Another request must
      // succeed concurrently on that very same TCP connection.
      assertEquals(2, call(client, connection, 2));
      release.countDown();
      GenericTestUtils.waitFor(() -> completed.get() == 1, 10, 2000);
      // Repeated traffic drains the late frame (success or error). No null-call
      // dereference, connection close or accidental response delivery to a peer.
      for (int i = 3; i < 8; i++) {
        assertEquals(i, call(client, connection, i));
      }
      verify(sockets, times(1)).createSocket();
    } finally {
      release.countDown();
      client.stop();
      server.stop();
    }
  }

  @Test
  public void testStalledSharedConnectionSetupOutlivesCallerWithoutLateRpc() throws Throwable {
    Configuration conf = new Configuration();
    UserGroupInformation.setConfiguration(conf);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicInteger requests = new AtomicInteger();
    Server server = new Server("127.0.0.1", 0, LongWritable.class, 2, conf) {
      @Override
      public Writable call(RPC.RpcKind kind, String protocol, Writable request,
          long received) {
        requests.incrementAndGet();
        return request;
      }
    };
    SocketFactory sockets = spy(NetUtils.getDefaultSocketFactory(conf));
    doAnswer(invocation -> {
      entered.countDown();
      release.await();
      return invocation.callRealMethod();
    }).when(sockets).createSocket();
    Client client = new Client(LongWritable.class, conf, sockets);
    server.start();
    Client.ConnectionId connection = Client.ConnectionId.getConnectionId(
        NetUtils.getConnectAddress(server), null, UserGroupInformation.getCurrentUser(),
        60000, null, conf);
    try {
      assertThrows(SocketTimeoutException.class, () -> RpcCallDeadline.invoke(300, () -> {
        try {
          return call(client, connection, 1);
        } finally {
          finished.countDown();
        }
      }));
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      // Deadline must return while createSocket is still blocked. It must not
      // interrupt the shared connector or send the expired RPC when released.
      assertEquals(1, finished.getCount());
      release.countDown();
      assertTrue(finished.await(3, TimeUnit.SECONDS));
      assertEquals(0, requests.get());
      assertEquals(2, call(client, connection, 2));
      assertEquals(1, requests.get());
      verify(sockets, times(1)).createSocket();
    } finally {
      release.countDown();
      client.stop();
      server.stop();
    }
  }

  @Test
  public void testConcurrentSerialCallsWithoutDeadlineOnLoopback() throws Exception {
    Configuration conf = new Configuration();
    UserGroupInformation.setConfiguration(conf);
    Server server = new Server("127.0.0.1", 0, LongWritable.class, 4, conf) {
      @Override
      public Writable call(RPC.RpcKind kind, String protocol, Writable request,
          long received) {
        return request;
      }
    };
    Client client = new Client(LongWritable.class, conf);
    java.util.concurrent.ExecutorService callers =
        java.util.concurrent.Executors.newFixedThreadPool(4);
    server.start();
    Client.ConnectionId connection = Client.ConnectionId.getConnectionId(
        NetUtils.getConnectAddress(server), null, UserGroupInformation.getCurrentUser(),
        5000, null, conf);
    try {
      java.util.List<java.util.concurrent.Future<?>> results = new java.util.ArrayList<>();
      for (int thread = 0; thread < 4; thread++) {
        final int offset = thread * 50;
        results.add(callers.submit(() -> {
          assertNull(RpcCallDeadline.current());
          for (int i = 0; i < 50; i++) {
            assertEquals(offset + i, call(client, connection, offset + i));
          }
          return null;
        }));
      }
      for (java.util.concurrent.Future<?> result : results) {
        result.get(10, TimeUnit.SECONDS);
      }
    } finally {
      callers.shutdownNow();
      client.stop();
      server.stop();
    }
  }

  private long call(Client client, Client.ConnectionId connection, long value)
      throws IOException {
    return ((LongWritable) client.call(RPC.RpcKind.RPC_BUILTIN,
        new LongWritable(value), connection, null)).get();
  }
}
