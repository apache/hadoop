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
package org.apache.hadoop.hdfs.client;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.ClientGSIContext;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcResponseHeaderProto;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Deterministic client selection/ownership tests; no server evidence is manufactured. */
@Timeout(15)
public class TestAutonomousReadRouting {
  private static final InetSocketAddress FIRST = new InetSocketAddress("127.0.0.1", 19001);
  private static final InetSocketAddress SECOND = new InetSocketAddress("127.0.0.1", 19002);
  private static final String BOOT = "00000000-0000-0000-0000-000000000001";
  private static final String HANDLE = "00000000-0000-0000-0000-000000000002";

  private Configuration config() {
    Configuration conf = new Configuration(false);
    conf.setInt(AutonomousReadRouter.STRICT_TIMEOUT_KEY, 1000);
    conf.setInt(AutonomousReadRouter.RPC_TIMEOUT_KEY, 100);
    return conf;
  }

  private AutonomousReadSession session() {
    return new AutonomousReadSession("pool", BOOT, HANDLE, 42, 7, 1000);
  }

  @Test
  public void testStrictSuccessAndPermissionFailureNeverSelectAutonomy() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    try (var router = new AutonomousReadRouter(config(), List.of(FIRST), new ClientGSIContext(),
        "dc2", (peer, timeout) -> {
          attempts.incrementAndGet();
          throw new IOException("must not connect");
        })) {
      LocatedBlocks blocks = new LocatedBlocks();
      var opened = router.open("/file", () -> blocks);
      assertSame(blocks, opened.getStrict());
      assertNull(opened.getAutonomous());
      assertThrows(AccessControlException.class, () -> router.open("/denied", () -> {
        throw new AccessControlException("denied");
      }));
      assertEquals(0, attempts.get());
    }
  }

  @Test
  public void testCandidateFailureThenServerAdmissionAndCloseOwnership() throws Exception {
    var first = mock(AutonomousReadSessionClient.class);
    var second = mock(AutonomousReadSessionClient.class);
    when(first.open(0, 0)).thenThrow(new IOException("server does not admit isolation"));
    var admitted = session();
    when(second.open(0, 0)).thenReturn(admitted);
    when(second.getBlock("/empty", 0, "dc2"))
        .thenReturn(new AutonomousReadBlock(admitted, 9, 0, 0, "dc2", null));
    ClientGSIContext causal = new ClientGSIContext();
    var router = new AutonomousReadRouter(config(), List.of(FIRST, SECOND), causal, "dc2",
        (peer, timeout) -> peer.equals(FIRST) ? first : second);
    var opened = router.open("/empty", () -> {
      throw new SocketTimeoutException("strict unavailable");
    });
    assertNull(opened.getStrict());
    assertEquals(-1, opened.getAutonomous().read());
    assertEquals(42, causal.getLastSeenStateId());
    verify(first).close();
    verify(second, never()).close();
    opened.getAutonomous().close();
    router.close();
    verify(second).close();
    assertThrows(IOException.class, () -> router.open("/empty", LocatedBlocks::new));
  }

  @Test
  public void testTimeoutAloneDoesNotAuthorizeAndStrictWorkerIsBounded() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger attempts = new AtomicInteger();
    try (var router = new AutonomousReadRouter(config(), List.of(FIRST, SECOND),
        new ClientGSIContext(), "dc2", (peer, timeout) -> {
          attempts.incrementAndGet();
          throw new IOException("server unavailable, no session");
        })) {
      try {
        IOException failure = assertThrows(IOException.class, () -> router.open("/file", () -> {
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          }
          return new LocatedBlocks();
        }));
        assertTrue(failure.getCause() instanceof SocketTimeoutException);
        assertEquals(2, attempts.get());
        assertEquals(2, failure.getSuppressed().length);
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  public void testCausalAndEpochFloorsSurviveFailedCandidateAndCloseAllStreams() throws Exception {
    var first = mock(AutonomousReadSessionClient.class);
    var second = mock(AutonomousReadSessionClient.class);
    when(first.open(0, 0)).thenReturn(session());
    when(first.getBlock("/empty", 0, "dc2")).thenThrow(new IOException("lost file grant reply"));
    var admitted = session();
    when(second.open(42, 7)).thenReturn(admitted);
    when(second.getBlock("/empty", 0, "dc2"))
        .thenReturn(new AutonomousReadBlock(admitted, 9, 0, 0, "dc2", null));
    ClientGSIContext causal = new ClientGSIContext();
    var router = new AutonomousReadRouter(config(), List.of(FIRST, SECOND), causal, "dc2",
        (peer, timeout) -> peer.equals(FIRST) ? first : second);
    var stream = router.open("/empty", () -> {
      throw new SocketTimeoutException("unavailable");
    }).getAutonomous();
    verify(first).close();
    verify(second).open(42, 7);
    ArgumentCaptor<LongSupplier> minimum = ArgumentCaptor.forClass(LongSupplier.class);
    ArgumentCaptor<LongSupplier> epoch = ArgumentCaptor.forClass(LongSupplier.class);
    verify(second).setMinimumSource(minimum.capture(), epoch.capture());
    causal.receiveResponseState(RpcResponseHeaderProto.newBuilder().setCallId(0)
        .setStatus(RpcResponseHeaderProto.RpcStatusProto.SUCCESS).setStateId(43).build());
    assertEquals(43, minimum.getValue().getAsLong());
    assertEquals(7, epoch.getValue().getAsLong());
    router.close();
    verify(second).close();
    assertThrows(IOException.class, stream::read);
  }

  @Test
  public void testBoundsAndOptInsAreExplicit() throws Exception {
    Configuration conf = config();
    assertFalse(conf.getBoolean(AutonomousReadSessionClient.ENABLED_KEY, false));
    assertThrows(IOException.class, () -> AutonomousReadSessionClient.requireSupportedClient(conf,
        UserGroupInformation.createRemoteUser("reader")));
    conf.setBoolean(AutonomousReadSessionClient.ENABLED_KEY, true);
    assertThrows(IOException.class, () -> AutonomousReadSessionClient.requireSupportedClient(conf,
        UserGroupInformation.createRemoteUser("reader")));
    conf.setBoolean(AutonomousReadSessionClient.STALE_AUTHORIZATION_KEY, true);
    UserGroupInformation token = UserGroupInformation.createRemoteUser("reader");
    token.setAuthenticationMethod(UserGroupInformation.AuthenticationMethod.TOKEN);
    assertThrows(IOException.class,
        () -> AutonomousReadSessionClient.requireSupportedClient(conf, token));
    conf.setInt(AutonomousReadRouter.RPC_TIMEOUT_KEY, 0);
    assertThrows(IOException.class, () -> new AutonomousReadRouter(conf, List.of(FIRST),
        new ClientGSIContext(), "dc2", (peer, timeout) -> null));
  }
}
