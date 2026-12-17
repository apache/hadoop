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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real local files/force/locks; leases are synthetic native mutation participants. */
@Timeout(30)
public class TestDatacenterAsyncEpochGuard {
  @TempDir
  private Path temp;

  private List<Path> roots(String suffix) throws IOException {
    return Arrays.asList(
        Files.createDirectories(temp.resolve(suffix + "-a")).toRealPath().resolve("guard"),
        Files.createDirectories(temp.resolve(suffix + "-b")).toRealPath().resolve("guard"));
  }

  private DatacenterAsyncEpochGuard create(List<Path> roots) throws IOException {
    return DatacenterAsyncEpochGuard.create(roots, "BP-guard", "dn-one", 3);
  }
  private DatacenterAsyncEpochGuard open(List<Path> roots) throws IOException {
    return DatacenterAsyncEpochGuard.open(roots, "BP-guard", "dn-one");
  }
  private boolean rejected(DatacenterAsyncEpochGuard.Lease lease) {
    try {
      lease.check();
      return false;
    } catch (IOException expected) {
      return true;
    }
  }

  private void child(List<Path> roots, String expected) throws Exception {
    String classpath = System.getProperty("surefire.test.class.path",
        System.getProperty("java.class.path"));
    Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java")
        .toString(), "-cp", classpath, getClass().getName(), expected,
        roots.get(0).toString(), roots.get(1).toString()).redirectErrorStream(true).start();
    try {
      assertTrue(process.waitFor(15, TimeUnit.SECONDS), "Epoch guard child timed out");
      String output = new String(process.getInputStream().readAllBytes(),
          java.nio.charset.StandardCharsets.UTF_8);
      assertEquals(0, process.exitValue(), output);
      assertTrue(output.contains("EPOCH_CHILD=" + expected), output);
    } finally {
      process.destroyForcibly();
    }
  }

  public static void main(String[] args) throws Exception {
    List<Path> paths = Arrays.asList(Path.of(args[1]), Path.of(args[2]));
    try (DatacenterAsyncEpochGuard guard =
        DatacenterAsyncEpochGuard.open(paths, "BP-guard", "dn-one")) {
      if (!args[0].equals("STARTUP_CLOSED") || guard.getEpoch() != 3) {
        throw new AssertionError("Unexpected child acquisition/epoch");
      }
      try (DatacenterAsyncEpochGuard.Lease ignored = guard.acquireMutation(3)) {
        throw new AssertionError("Child reopened mutation authority without bootstrap");
      } catch (IOException expected) {
        System.out.println("EPOCH_CHILD=STARTUP_CLOSED");
      }
    } catch (IOException failure) {
      boolean locked = false;
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        locked |= String.valueOf(cause.getMessage()).contains("owned by another process");
      }
      if (!args[0].equals("LOCKED") || !locked) {
        throw failure;
      }
      System.out.println("EPOCH_CHILD=LOCKED");
    }
  }

  @Test
  public void testRealJvmOwnershipSurvivesRejectedSameJvmOpen() throws Exception {
    List<Path> roots = roots("child");
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      guard.installAuthority(3, 1000);
      guard.requireOwnedRoot(roots.get(0));
      assertThrows(IOException.class, () -> guard.requireOwnedRoot(temp.resolve("unowned")));
      assertThrows(IOException.class, () -> open(roots));
      child(roots, "LOCKED");
    }
    child(roots, "STARTUP_CLOSED");
  }

  @Test
  public void testRestartBootstrapMonotonicFloorAndProcessOwnership() throws Exception {
    List<Path> roots = roots("restart");
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
      guard.installAuthority(3, 1000);
      try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(3)) {
        lease.check();
        assertThrows(IOException.class, () -> open(roots));
      }
      guard.installAuthority(4, 1000);
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
      guard.installAuthority(4, 1000);
    }
    try (DatacenterAsyncEpochGuard guard = open(roots)) {
      assertEquals(4, guard.getEpoch());
      assertThrows(IOException.class, () -> guard.acquireMutation(4));
      assertThrows(IOException.class, () -> guard.installAuthority(3, 1000));
      guard.installAuthority(4, 1000);
      DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(4);
      assertThrows(IOException.class, guard::close);
      assertThrows(IOException.class, () -> open(roots));
      assertThrows(IOException.class, lease::check);
      lease.close();
      lease.close();
      guard.close();
    }
    try (DatacenterAsyncEpochGuard guard = open(roots)) {
      assertEquals(4, guard.getEpoch());
      assertThrows(IOException.class, () -> guard.acquireMutation(4));
    }
  }

  @Test
  public void testBarrierDrainsAdmittedMutationBeforeDurableNewFloor() throws Exception {
    List<Path> roots = roots("drain");
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      guard.installAuthority(3, 1000);
      DatacenterAsyncEpochGuard.Lease old = guard.acquireMutation(3);
      ExecutorService threads = Executors.newSingleThreadExecutor();
      try {
        Future<?> update = threads.submit(() -> {
          guard.installAuthority(4, 5000);
          return null;
        });
        GenericTestUtils.waitFor(() -> rejected(old), 5, 5000);
        assertThrows(TimeoutException.class, () -> update.get(100, TimeUnit.MILLISECONDS));
        assertThrows(IOException.class, () -> guard.acquireMutation(3));
        assertThrows(IOException.class, () -> guard.acquireMutation(4));
        assertEquals(3, guard.getEpoch());
        old.close();
        update.get(5, TimeUnit.SECONDS);
        assertEquals(4, guard.getEpoch());
        assertThrows(IOException.class, old::check);
        try (DatacenterAsyncEpochGuard.Lease current = guard.acquireMutation(4)) {
          current.check();
        }
      } finally {
        old.close();
        threads.shutdownNow();
        assertTrue(threads.awaitTermination(5, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  public void testTimeoutAndInterruptNeverReopenOldEpoch() throws Exception {
    List<Path> roots = roots("timeout");
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      guard.installAuthority(3, 1000);
      DatacenterAsyncEpochGuard.Lease old = guard.acquireMutation(3);
      assertThrows(IOException.class, () -> guard.installAuthority(4, 10));
      assertThrows(IOException.class, old::check);
      old.close();
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
      assertThrows(IOException.class, () -> guard.acquireMutation(4));
      guard.installAuthority(4, 1000);
      DatacenterAsyncEpochGuard.Lease current = guard.acquireMutation(4);
      AtomicReference<Throwable> outcome = new AtomicReference<>();
      AtomicReference<Boolean> interrupted = new AtomicReference<>();
      Thread update = new Thread(() -> {
        try {
          guard.installAuthority(5, 5000);
        } catch (Throwable failure) {
          outcome.set(failure);
          interrupted.set(Thread.currentThread().isInterrupted());
        }
      });
      update.setDaemon(true);
      try {
        update.start();
        GenericTestUtils.waitFor(() -> rejected(current), 5, 5000);
        update.interrupt();
        update.join(5000);
        assertFalse(update.isAlive());
        assertTrue(outcome.get() instanceof IOException);
        assertEquals(Boolean.TRUE, interrupted.get());
        assertThrows(IOException.class, () -> guard.acquireMutation(4));
        assertThrows(IOException.class, () -> guard.acquireMutation(5));
      } finally {
        current.close();
        update.interrupt();
        update.join(5000);
      }
      guard.installAuthority(5, 1000);
      try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(5)) {
        lease.check();
      }
    }
  }

  @Test
  public void testPartialMultiVolumeCommitStaysClosedAndRecoversMaximumFloor() throws Exception {
    for (String phase : new String[]{"beforeWrite", "afterFileSync", "afterRename",
        "afterDirectorySync"}) {
      List<Path> roots = roots("partial-" + phase);
      try (DatacenterAsyncEpochGuard guard = create(roots)) {
        guard.installAuthority(3, 1000);
        DatacenterAsyncEpochGuard.Hook old =
            DatacenterAsyncEpochGuard.setHookForTests((root, at) -> {
              if (root.equals(roots.get(1)) && at.equals(phase)) {
                throw new IOException("Injected second-volume cut: " + phase);
              }
            });
        try {
          assertThrows(IOException.class, () -> guard.installAuthority(4, 1000));
          assertThrows(IOException.class, () -> guard.acquireMutation(3));
          assertThrows(IOException.class, () -> guard.acquireMutation(4));
          assertThrows(IOException.class, () -> guard.installAuthority(4, 1000));
        } finally {
          DatacenterAsyncEpochGuard.setHookForTests(old);
        }
      }
      try (DatacenterAsyncEpochGuard guard = open(roots)) {
        assertEquals(4, guard.getEpoch());
        assertThrows(IOException.class, () -> guard.acquireMutation(4));
        assertThrows(IOException.class, () -> guard.installAuthority(3, 1000));
        guard.installAuthority(4, 1000);
        assertArrayEquals(Files.readAllBytes(roots.get(0).resolve("epoch")),
            Files.readAllBytes(roots.get(1).resolve("epoch")));
        try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(4)) {
          lease.check();
        }
      }
    }
  }

  @Test
  public void testVerifiedNonceAndDeadlineAcrossDrainAndDiskCommit() throws Exception {
    org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager master =
        new org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager(
            100000, 60000, 0, 2, "BP-guard", null, true);
    org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager worker =
        new org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager(
            100000, 60000, "BP-guard", null, true);
    org.apache.hadoop.util.FakeTimer clock =
        new org.apache.hadoop.util.FakeTimer(System.currentTimeMillis());
    java.lang.reflect.Field timer = master.getClass().getDeclaredField("timer");
    timer.setAccessible(true);
    timer.set(master, clock);
    timer.set(worker, clock);
    worker.addKeys(master.exportKeys());
    List<Path> roots = roots("verified");
    byte[] first;
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      String nonce = guard.getBootstrapChallenge();
      first = master.generateDatacenterAsyncAuthorityProof("dn-one", nonce, 4, 13,
          clock.now() + 10000);
      var proof = worker.verifyDatacenterAsyncAuthorityProof(first);
      guard.installVerifiedAuthority(proof, 1000);
      assertFalse(nonce.equals(guard.getBootstrapChallenge()));
      assertThrows(IOException.class, () -> guard.installVerifiedAuthority(proof, 1000));
      try (DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(4)) {
        lease.check();
      }
    }
    try (DatacenterAsyncEpochGuard guard = open(roots)) {
      var old = worker.verifyDatacenterAsyncAuthorityProof(first);
      assertThrows(IOException.class, () -> guard.installVerifiedAuthority(old, 1000));
      guard.installVerifiedAuthority(worker.verifyDatacenterAsyncAuthorityProof(
          master.generateDatacenterAsyncAuthorityProof("dn-one", guard.getBootstrapChallenge(),
              4, 13, clock.now() + 10000)), 1000);
      DatacenterAsyncEpochGuard.Lease lease = guard.acquireMutation(4);
      var expiring = worker.verifyDatacenterAsyncAuthorityProof(
          master.generateDatacenterAsyncAuthorityProof("dn-one", guard.getBootstrapChallenge(),
              5, 14, clock.now() + 100));
      ExecutorService threads = Executors.newSingleThreadExecutor();
      try {
        Future<?> update = threads.submit(() -> {
          guard.installVerifiedAuthority(expiring, 5000);
          return null;
        });
        GenericTestUtils.waitFor(() -> rejected(lease), 5, 5000);
        clock.advance(101);
        lease.close();
        var failure = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> update.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof IOException);
        assertEquals(4, guard.getEpoch());
        assertThrows(IOException.class, () -> guard.acquireMutation(4));
      } finally {
        lease.close();
        threads.shutdownNow();
        assertTrue(threads.awaitTermination(5, TimeUnit.SECONDS));
      }
      guard.installVerifiedAuthority(worker.verifyDatacenterAsyncAuthorityProof(
          master.generateDatacenterAsyncAuthorityProof("dn-one", guard.getBootstrapChallenge(),
              5, 14, clock.now() + 10000)), 1000);
      var diskExpiry = worker.verifyDatacenterAsyncAuthorityProof(
          master.generateDatacenterAsyncAuthorityProof("dn-one", guard.getBootstrapChallenge(),
              6, 15, clock.now() + 100));
      DatacenterAsyncEpochGuard.Hook previous = DatacenterAsyncEpochGuard.setHookForTests(
          (root, phase) -> {
            if (root.equals(roots.get(1)) && phase.equals("afterDirectorySync")) {
              clock.advance(101);
            }
          });
      try {
        assertThrows(IOException.class, () -> guard.installVerifiedAuthority(diskExpiry, 1000));
        // Disk committed, but expired proof cannot open mutations.
        assertEquals(6, guard.getEpoch());
        assertThrows(IOException.class, () -> guard.acquireMutation(6));
      } finally {
        DatacenterAsyncEpochGuard.setHookForTests(previous);
      }
      guard.installVerifiedAuthority(worker.verifyDatacenterAsyncAuthorityProof(
          master.generateDatacenterAsyncAuthorityProof("dn-one", guard.getBootstrapChallenge(),
              6, 15, clock.now() + 10000)), 1000);
      try (DatacenterAsyncEpochGuard.Lease current = guard.acquireMutation(6)) {
        current.check();
      }
    }
  }

  @Test
  public void testMissingCorruptMixedOwnerAndActivationStateRefuse() throws Exception {
    List<Path> roots = roots("corrupt");
    try (DatacenterAsyncEpochGuard guard = create(roots)) {
      guard.installAuthority(3, 1000);
    }
    Path first = roots.get(0);
    byte[] goodEpoch = Files.readAllBytes(first.resolve("epoch"));
    byte[] goodIdentity = Files.readAllBytes(first.resolve("identity"));
    byte[] bad = goodEpoch.clone();
    bad[bad.length - 1] ^= 1;
    Files.write(first.resolve("epoch"), bad);
    assertThrows(IOException.class, () -> open(roots));
    Files.write(first.resolve("epoch"), goodEpoch);
    Files.delete(first.resolve("epoch"));
    assertThrows(IOException.class, () -> open(roots));
    Files.write(first.resolve("epoch"), goodEpoch);
    Files.delete(first.resolve("identity"));
    assertThrows(IOException.class, () -> open(roots));
    Files.write(first.resolve("identity"), goodIdentity);
    assertThrows(IOException.class,
        () -> DatacenterAsyncEpochGuard.open(roots, "BP-other", "dn-one"));
    assertThrows(IOException.class,
        () -> DatacenterAsyncEpochGuard.open(roots, "BP-guard", "dn-other"));
    Files.write(first.resolve("epoch"), new byte[2048]);
    assertThrows(IOException.class, () -> open(roots));
    Files.write(first.resolve("epoch"), goodEpoch);
    List<Path> other = roots("other-generation");
    try (DatacenterAsyncEpochGuard guard = create(other)) {
      guard.installAuthority(3, 1000);
    }
    Files.copy(other.get(0).resolve("epoch"), first.resolve("epoch"),
        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    assertThrows(IOException.class, () -> open(roots));
    Files.write(first.resolve("epoch"), goodEpoch);
    Files.delete(first.resolve("lock"));
    assertThrows(IOException.class, () -> open(roots));
    assertThrows(IOException.class, () -> create(roots));
  }
}
