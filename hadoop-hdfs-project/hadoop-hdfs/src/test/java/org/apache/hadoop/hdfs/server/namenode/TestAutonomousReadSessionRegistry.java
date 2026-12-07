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

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Access;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Decision;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.FileState;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Reachability;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Caller;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Options;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecurityEvidence;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecurityGeneration;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecuritySource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Registry safety gates with synthetic group evidence; not offline authorization qualification. */
@Timeout(30)
public class TestAutonomousReadSessionRegistry {
  private static final String ALICE = "alice@REALM";
  private static final String BOB = "bob@REALM";

  private static final class Fixture {
    private final AtomicLong mono = new AtomicLong(1000);
    private final AtomicLong wall = new AtomicLong(100000);
    private final SecurityGeneration securityGeneration = new SecurityGeneration();
    private final AtomicInteger exports = new AtomicInteger();
    private final AutonomousReadProofReceiver receiver =
        new AutonomousReadProofReceiver("pool", 200, mono::get);
    private final AutonomousReadIsolationController controller =
        new AutonomousReadIsolationController(new Settings(true, 2, 50, 5000), mono::get);
    private final FSNamesystem namesystem = mock(FSNamesystem.class);
    private final AutonomousReadView view;
    private final AutonomousReadSessionRegistry registry;

    private Fixture() throws Exception {
      FSImage image = mock(FSImage.class);
      Object generation = new Object();
      when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
      when(namesystem.getState()).thenReturn(HAServiceState.STANDBY);
      when(namesystem.getFSImage()).thenReturn(image);
      when(image.getLastAppliedTxId()).thenReturn(3L);
      view = new AutonomousReadView(namesystem, receiver, generation, controller);
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      advance(50);
      controller.completeRound(controller.beginRound(), Reachability.UNAVAILABLE,
          Reachability.UNAVAILABLE);
      prove();
      registry = registry(new Options(true, 4, 2, 1000, 200, 10));
    }

    private void advance(long ms) {
      mono.addAndGet(ms);
      wall.addAndGet(ms);
    }

    private void prove() {
      AutonomousReadProofReceiver.Ticket request = receiver.begin(0);
      receiver.accept(request, new AutonomousReadBoundary("pool", request.getReceiverId(), 1, 3));
    }

    private Caller caller(String owner) {
      return new Caller(owner, wall.get() + 1000, "auth-int");
    }

    private SecuritySource security(String owner) {
      return (caller, node, maxAge) -> new SecurityEvidence(owner, node, 1050, 200,
          securityGeneration);
    }

    private AutonomousReadSessionRegistry registry(Options options) {
      return new AutonomousReadSessionRegistry(options, (minimum, epoch) -> {
        exports.incrementAndGet();
        return view.exportNodeEvidence(minimum, epoch);
      }, mono::get, wall::get);
    }

    private String open(String owner) throws IOException {
      return registry.open(caller(owner), true, 0, 0, 1000, 200, security(owner));
    }
  }

  private static AutonomousReadView.MetadataOperation<String> metadata(Runnable during) {
    return new AutonomousReadView.MetadataOperation<String>() {
      @Override
      public FileState fileState() {
        return FileState.CLOSED_REPLICATED;
      }

      @Override
      public Access access() {
        // Synthetic: production must use an attested group/provider permission checker.
        return new Access(true, true);
      }

      @Override
      public String materialize(Decision decision) {
        if (during != null) {
          during.run();
        }
        return "cut=" + decision.getAppliedTxId();
      }
    };
  }

  private static String read(Fixture f, String handle, String owner) throws IOException {
    return f.registry.read(handle, f.caller(owner), 0, metadata(null));
  }

  @Test
  public void testOptInFullOwnerUnknownBoundsAndExactSecurityCut() throws Exception {
    Fixture f = new Fixture();
    assertThrows(IOException.class, Caller::fromCurrentRpc);
    assertThrows(IOException.class, () -> f.registry.open(f.caller(ALICE), false,
        0, 0, 100, 200, f.security(ALICE)));
    assertThrows(IOException.class, () -> f.registry.open(new Caller(ALICE, 200000, "auth"),
        true, 0, 0, 100, 200, f.security(ALICE)));
    assertThrows(IOException.class, () -> f.registry.open(new Caller(ALICE, -1, "auth-int"),
        true, 0, 0, 100, 200, f.security(ALICE)));
    assertThrows(IOException.class, () -> f.registry.open(f.caller(ALICE), true,
        0, 0, 100, 200, null));
    assertEquals(0, f.exports.get());
    Fixture foreign = new Fixture();
    AutonomousReadNodeEvidence foreignNode = foreign.view.exportNodeEvidence(0, 0);
    assertTrue(foreignNode.belongsTo(foreign.namesystem));
    assertTrue(!foreignNode.belongsTo(f.namesystem));
    // Same numeric TXID/epoch/pool name is insufficient: view/witness identity differs.
    SecuritySource wrongCut = (caller, node, maxAge) ->
        new SecurityEvidence(ALICE, foreignNode, 1050, 200, new SecurityGeneration());
    assertThrows(IOException.class, () -> f.registry.open(f.caller(ALICE), true,
        0, 0, 100, 200, wrongCut));
    String handle = f.open(ALICE);
    assertEquals("cut=3", read(f, handle, ALICE));
    assertThrows(IOException.class, () -> read(f, handle, "alice@OTHER_REALM"));
    assertThrows(IOException.class, () -> f.registry.closeSession(handle, f.caller(BOB)));
    assertEquals("cut=3", read(f, handle, ALICE));
    AutonomousReadSessionRegistry disabled = f.registry(new Options(false, 4, 2, 100, 200, 10));
    int before = f.exports.get();
    assertThrows(IOException.class, () -> disabled.open(f.caller(ALICE), true,
        0, 0, 100, 200, f.security(ALICE)));
    assertEquals(before, f.exports.get());
  }

  @Test
  public void testRepeatedOpenAndReadsNeverRenewOriginalProof() throws Exception {
    Fixture f = new Fixture();
    f.advance(150);
    String first = f.open(ALICE);
    f.advance(49);
    assertEquals("cut=3", read(f, first, ALICE));
    f.registry.closeSession(first, f.caller(ALICE)); // Idempotent cleanup, no new grant.
    assertThrows(IOException.class, () -> f.registry.describe(first, f.caller(ALICE)));
    String second = f.open(ALICE);
    assertEquals("cut=3", read(f, second, ALICE));
    f.advance(1);
    assertThrows(IOException.class, () -> read(f, first, ALICE));
    assertThrows(IOException.class, () -> read(f, second, ALICE));
    assertThrows(IOException.class, () -> f.open(BOB));
    assertEquals(0, f.registry.size());
  }

  @Test
  public void testCredentialGroupRequestAndProofCapsUseOriginalDeadlines() throws Exception {
    Fixture f = new Fixture();
    Caller shortTicket = new Caller(ALICE, f.wall.get() + 50, "auth-int");
    String handle = f.registry.open(shortTicket, true, 0, 0, 1000, 200, f.security(ALICE));
    assertEquals(5, f.registry.describe(handle,
        new Caller(ALICE, f.wall.get() + 15, "auth-int")).getRemainingMs());
    assertEquals(3, f.registry.describe(handle, shortTicket).getTxId());
    f.advance(39);
    assertEquals(1, f.registry.describe(handle, f.caller(ALICE)).getRemainingMs());
    assertEquals("cut=3", read(f, handle, ALICE));
    f.advance(1); // A renewed caller does not extend the original ticket minus skew bound.
    assertThrows(IOException.class, () -> read(f, handle, ALICE));
    SecuritySource shortGroups = (caller, node, maxAge) ->
        new SecurityEvidence(ALICE, node, 1050, 60, new SecurityGeneration());
    String groups = f.registry.open(f.caller(ALICE), true, 0, 0, 1000, 200, shortGroups);
    f.advance(20);
    assertThrows(IOException.class, () -> read(f, groups, ALICE));
    String shortRequest = f.registry.open(f.caller(ALICE), true, 0, 0, 10, 200, f.security(ALICE));
    f.advance(10);
    assertThrows(IOException.class, () -> read(f, shortRequest, ALICE));
    f.advance(81); // Proof age151; a requested cap150 must refuse even at open.
    assertThrows(IOException.class, () -> f.registry.open(f.caller(ALICE), true,
        0, 0, 1000, 150, f.security(ALICE)));
  }

  @Test
  public void testMinimumCannotRegressOrPoisonAnotherSessionDuringRead() throws Exception {
    Fixture f = new Fixture();
    String alice = f.open(ALICE);
    String bob = f.open(BOB);
    assertThrows(IOException.class, () -> f.registry.read(alice, f.caller(ALICE), 0,
        metadata(() -> {
          assertThrows(IOException.class, () -> f.registry.read(alice, f.caller(ALICE), 9,
              metadata(null)));
        })));
    assertThrows(IOException.class, () -> read(f, alice, ALICE));
    assertEquals("cut=3", read(f, bob, BOB));
    assertEquals(3, f.receiver.getMinimumTxId());
  }

  @Test
  public void testCloseRevocationAndLateResultDoNotCloseSharedMonitor() throws Exception {
    Fixture f = new Fixture();
    String first = f.open(ALICE);
    assertThrows(IOException.class, () -> f.registry.read(first, f.caller(ALICE), 0,
        metadata(() -> {
          try {
            f.registry.closeSession(first, f.caller(ALICE));
          } catch (IOException error) {
            throw new AssertionError(error);
          }
        })));
    f.registry.closeSession(first, f.caller(ALICE)); // Idempotent cleanup, no new grant.
    assertThrows(IOException.class, () -> f.registry.describe(first, f.caller(ALICE)));
    String second = f.open(ALICE);
    assertEquals("cut=3", read(f, second, ALICE));
    f.registry.invalidate();
    assertThrows(IOException.class, () -> read(f, second, ALICE));
    String third = f.open(ALICE);
    f.securityGeneration.revoke();
    assertThrows(IOException.class, () -> read(f, third, ALICE));
    String fourth = f.open(ALICE);
    f.receiver.invalidate();
    assertThrows(IOException.class, () -> read(f, fourth, ALICE));
    f.prove();
    String fifth = f.open(ALICE);
    assertThrows(IOException.class, () -> f.registry.read(fifth, f.caller(ALICE), 0,
        metadata(f.registry::close)));
    assertThrows(IOException.class, () -> f.open(ALICE));
    // Closing a user registry never closes the node-owned view/monitor.
    assertEquals(3, f.view.exportNodeEvidence(0, 0).getTxId());
  }

  @Test
  public void testQuotasExpiryAndClockRollbackFailClosed() throws Exception {
    Fixture f = new Fixture();
    AutonomousReadSessionRegistry registry = f.registry(new Options(true, 2, 1, 10, 200, 10));
    registry.open(f.caller(ALICE), true, 0, 0, 100, 200, f.security(ALICE));
    int before = f.exports.get();
    assertThrows(IOException.class, () -> registry.open(f.caller(ALICE), true,
        0, 0, 100, 200, f.security(ALICE)));
    assertEquals(before, f.exports.get());
    registry.open(f.caller(BOB), true, 0, 0, 100, 200, f.security(BOB));
    assertThrows(IOException.class, () -> registry.open(f.caller("carol@REALM"), true,
        0, 0, 100, 200, f.security("carol@REALM")));
    f.advance(10);
    String fresh = registry.open(f.caller(ALICE), true, 0, 0, 100, 200, f.security(ALICE));
    assertEquals(1, registry.size());
    f.wall.decrementAndGet();
    assertThrows(IOException.class, () -> registry.read(fresh, f.caller(ALICE), 0, metadata(null)));
    f.advance(20);
    registry.invalidate(); // Lifecycle revoke cannot repair a poisoned clock.
    assertThrows(IOException.class, () -> registry.open(f.caller(ALICE), true,
        0, 0, 100, 200, f.security(ALICE)));
    Fixture mono = new Fixture();
    String original = mono.open(ALICE);
    mono.mono.decrementAndGet();
    assertThrows(IOException.class, () -> read(mono, original, ALICE));
  }

  @Test
  public void testLateExportCannotPublishAfterGenerationRevoke() throws Exception {
    Fixture f = new Fixture();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    AutonomousReadSessionRegistry registry = new AutonomousReadSessionRegistry(
        new Options(true, 2, 1, 100, 200, 10), (minimum, epoch) -> {
          entered.countDown();
          try {
            if (!release.await(5, TimeUnit.SECONDS)) {
              throw new IOException("fixture release timed out");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          }
          return f.view.exportNodeEvidence(minimum, epoch);
        }, f.mono::get, f.wall::get);
    try {
      Future<String> pending = worker.submit(() -> registry.open(f.caller(ALICE), true,
          0, 0, 100, 200, f.security(ALICE)));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      registry.invalidate(); // Must not wait for namespace export/allocation.
      release.countDown();
      ExecutionException rejected = assertThrows(ExecutionException.class,
          () -> pending.get(5, TimeUnit.SECONDS));
      assertInstanceOf(IOException.class, rejected.getCause());
      assertEquals(0, registry.size());
    } finally {
      release.countDown();
      worker.shutdownNow();
      registry.close();
    }
  }
}
