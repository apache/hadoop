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
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.util.FakeTimer;
import org.apache.hadoop.util.DataChecksum;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Physical local metadata/force,synthetic prefix facts;not native pipeline evidence. */
@Timeout(30)
public class TestDatacenterAsyncReplicaState {
  @TempDir
  private Path temp;
  private FakeTimer clock;
  private BlockTokenSecretManager master;
  private BlockTokenSecretManager worker;
  private VerifiedAsyncProof grant;
  private Target target;
  private final String generation = "b066eb52-bc16-4fe8-86c3-6f33c0e93db4";

  @BeforeEach
  public void setup() throws Exception {
    clock = new FakeTimer(System.currentTimeMillis());
    master = new BlockTokenSecretManager(100000, 60000, 0, 2, "BP-state", null, true);
    worker = new BlockTokenSecretManager(100000, 60000, "BP-state", null, true);
    Field timer = BlockTokenSecretManager.class.getDeclaredField("timer");
    timer.setAccessible(true);
    timer.set(master, clock);
    timer.set(worker, clock);
    worker.addKeys(master.exportKeys());
    target = new Target("dn-one", "storage-one");
    grant = issue(17);
  }

  private VerifiedAsyncProof issue(long gs) throws IOException {
    return worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.writeGrant(41, new ExtendedBlock("BP-state", 101, 0, gs),
            4096, 7, "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", new byte[32],
            Collections.singletonList(target), false), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.LOCAL_WRITE_GRANT);
  }

  private DatacenterAsyncReplicaStateStore store(Path root, boolean create) throws IOException {
    return new DatacenterAsyncReplicaStateStore(root, "BP-state", "dn-one", "storage-one",
        generation, create);
  }

  @Test
  public void testOrphanAdoptionIntentDeniesAccessAndRefusesUsageUndercount() throws Exception {
    for (String suffix : new String[]{".writer-adoption", ".writer-adopted"}) {
      Path root = temp.resolve(suffix);
      var local = store(root, true);
      var initial = DatacenterAsyncReplicaState.allocated(grant, target,
          DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
      local.write(initial);
      Files.write(root.resolve("blk_101" + suffix), new byte[]{1, 2, 3});
      assertTrue(local.hasWriterTransition(101));
      assertTrue(local.hasPendingPublication(101));
      assertThrows(IOException.class, () -> local.read(101));
      assertThrows(IOException.class, () -> local.write(initial));
      assertThrows(IOException.class, () -> local.readWriterAdoptionPlan(101));
      assertThrows(IOException.class, () -> local.writerTransitionReplicaBytes(temp));
      var reloaded = store(root, false);
      assertTrue(reloaded.hasWriterTransition(101));
      assertThrows(IOException.class, () -> reloaded.read(101));
      assertThrows(IOException.class, () -> reloaded.writerTransitionReplicaBytes(temp));
      assertArrayEquals(new byte[]{1, 2, 3},
          Files.readAllBytes(root.resolve("blk_101" + suffix)));
    }
  }

  private byte[] hash(int length) throws IOException {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) 3);
    return DatacenterAsyncReplicaState.hash(bytes);
  }

  private DatacenterAsyncReplicaState prefix(DatacenterAsyncReplicaState old,
      int length, boolean sync, boolean finish) throws IOException {
    return old.confirm(grant, length, hash(length), sync, finish, UUID.randomUUID().toString());
  }

  private DatacenterAsyncReplicaState sealedRetirementCopy() throws Exception {
    return DatacenterAsyncReplicaState.importedFinalized(copyGrant(513, 17, 7, true),
        target, DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
  }

  private DatacenterAsyncRetirementTombstone tombstone(DatacenterAsyncReplicaState state,
      String operation, byte[] authorization) throws IOException {
    return new DatacenterAsyncRetirementTombstone(state, operation, authorization,
        DatacenterAsyncReplicaState.hash(state.toBytes()));
  }

  private DatacenterAsyncRetirementReclamation reclamationFixture(Path root) throws Exception {
    var state = sealedRetirementCopy();
    var local = store(root, true);
    local.write(state);
    var marker = tombstone(state, UUID.randomUUID().toString(), hash(2));
    local.beginRetirement(marker); // Raw test setup only; NOT a committed NN FINISH.
    var directory = local.retirementDirectory(marker);
    byte[] data = new byte[513];
    Arrays.fill(data, (byte) 3);
    byte[] meta = new byte[17];
    Arrays.fill(meta, (byte) 9); // Synthetic metadata, not a native CRC file.
    Files.write(directory.resolve("data"), data);
    Files.write(directory.resolve("meta"), meta);
    return new DatacenterAsyncRetirementReclamation(marker, hash(1), meta.length,
        DatacenterAsyncReplicaState.hash(meta), false);
  }

  @Test
  public void testRetiredUsageCountsPhysicalPiecesAndRefusesUntrustedMarkers() throws Exception {
    Path root = temp.resolve("retired-usage");
    var plan = reclamationFixture(root);
    var local = store(root, false);
    Path finalized = temp.resolve("retired-usage-finalized");
    Files.createDirectory(finalized);
    Path original = DatanodeUtil.idToBlockDir(finalized.toFile(), 101).toPath();
    Files.createDirectories(original);
    var directory = local.inspectRetirementDirectory(plan.getRetirement());
    Path data = original.resolve("blk_101");
    Path meta = original.resolve(DatanodeUtil.getMetaName("blk_101", 17));
    Files.move(directory.resolve("data"), data);
    Files.move(directory.resolve("meta"), meta);
    assertEquals(530, local.retiredReplicaBytes(finalized)); // Marker, inventory not yet withdrawn.
    Files.move(data, directory.resolve("data"));
    assertEquals(530, local.retiredReplicaBytes(finalized)); // DATA moved, META still native.
    Files.move(meta, directory.resolve("meta"));
    assertEquals(530, local.retiredReplicaBytes(finalized));
    Files.copy(directory.resolve("meta"), meta);
    // Count real duplicate bytes; this is not a health or replica-independence claim.
    assertEquals(547, local.retiredReplicaBytes(finalized));
    Files.delete(meta); // Fixture-only duplicate.
    // Fixture-only partial purge; accounting grants no destructive authority.
    Files.delete(directory.resolve("data"));
    assertEquals(17, local.retiredReplicaBytes(finalized));
    Files.createSymbolicLink(directory.resolve("data"), directory.resolve("meta"));
    assertThrows(IOException.class, () -> local.retiredReplicaBytes(finalized));
    Files.delete(directory.resolve("data")); // Fixture-only symlink.
    byte[] marker = Files.readAllBytes(root.resolve("blk_101.retirement"));
    byte[] corrupt = marker.clone();
    corrupt[0] ^= 1;
    Files.write(root.resolve("blk_101.retirement"), corrupt);
    assertThrows(IOException.class, () -> local.retiredReplicaBytes(finalized));
    Files.write(root.resolve("blk_101.retirement"), marker);
    Files.write(root.resolve("blk_102.retirement"), marker);
    assertThrows(IOException.class, () -> local.retiredReplicaBytes(finalized));
    Files.delete(root.resolve("blk_102.retirement")); // Fixture-only wrong marker path.
    Files.delete(directory.resolve("meta")); // Fixture-only completion.
    assertEquals(0, local.retiredReplicaBytes(finalized));
    assertTrue(local.hasRetirement(101));
    assertThrows(IOException.class, () -> local.read(101));
  }

  @Test
  public void testReclamationCodecCompletionRetryKeepsPermanentExclusion() throws Exception {
    Path root = temp.resolve("reclaim-complete");
    var plan = reclamationFixture(root);
    byte[] encoded = plan.toBytes();
    assertArrayEquals(encoded, DatacenterAsyncRetirementReclamation.fromBytes(encoded).toBytes());
    plan.getFinishDigest()[0] ^= 1;
    plan.getMetaHash()[0] ^= 1;
    assertArrayEquals(encoded, plan.toBytes());
    byte[] corrupt = encoded.clone();
    corrupt[0] ^= 1;
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementReclamation.fromBytes(corrupt));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementReclamation.fromBytes(
        Arrays.copyOf(encoded, encoded.length + 1)));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementReclamation(
        plan.getRetirement(), new byte[32], 17, hash(1), false));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementReclamation(
        plan.getRetirement(), hash(1), Long.MAX_VALUE, hash(1), false));
    var local = store(root, false);
    var directory = local.inspectRetirementDirectory(plan.getRetirement());
    byte[] marker = Files.readAllBytes(root.resolve("blk_101.retirement"));
    assertThrows(IOException.class, () -> local.prepareReclamation(plan.completed(), () -> { }));
    assertTrue(Files.exists(directory.resolve("data")));
    var completed = local.reclaimRetirement(plan, () -> { });
    assertTrue(completed.isComplete());
    assertEquals(530, completed.getPairLength()); // Logical N+meta, not allocated disk blocks.
    assertFalse(Files.exists(directory.resolve("data")));
    assertFalse(Files.exists(directory.resolve("meta")));
    var reopened = store(root, false);
    assertArrayEquals(completed.toBytes(), reopened.readReclamation(101).toBytes());
    assertArrayEquals(completed.toBytes(), reopened.reclaimRetirement(plan, () -> { }).toBytes());
    assertArrayEquals(completed.toBytes(), reopened.reclaimRetirement(completed,
        () -> { }).toBytes());
    assertArrayEquals(marker, Files.readAllBytes(root.resolve("blk_101.retirement")));
    assertThrows(IOException.class, () -> reopened.read(101));
    assertThrows(IOException.class, () -> reopened.write(plan.getRetirement().getState()));
    assertThrows(IOException.class,
        () -> reopened.beginPrefixPublication(plan.getRetirement().getState()));
    Files.write(directory.resolve("data"), new byte[513]);
    assertThrows(IOException.class, () -> reopened.reclaimRetirement(plan, () -> { }));
    assertTrue(Files.exists(directory.resolve("data"))); // Unknown resurrection is not deleted.
  }

  @Test
  public void testReclamationCrashBoundariesRetainPlanAndResumePartialUnlink() throws Exception {
    String[] points = {"beforeFileSync", "afterFileSync", "afterRename", "afterDirectorySync",
        "beforeReclamationDataDelete", "afterReclamationDataDelete", "afterReclamationMetaDelete",
        "afterReclamationDirectorySync", "beforeReclamationComplete", "afterReclamationComplete",
        "afterCompleteRename"};
    for (String point : points) {
      Path root = temp.resolve("reclaim-" + point);
      var plan = reclamationFixture(root);
      var local = store(root, false);
      var directory = local.inspectRetirementDirectory(plan.getRetirement());
      var hook = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
        if (!record.getFileName().toString().endsWith(".reclamation")) {
          return;
        }
        boolean completeRename = point.equals("afterCompleteRename") && phase.equals("afterRename")
            && DatacenterAsyncRetirementReclamation.fromBytes(Files.readAllBytes(record))
                .isComplete();
        if (phase.equals(point) || completeRename) {
          throw new IOException("Injected reclamation interruption: " + point);
        }
      });
      try {
        assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      boolean beforeDelete = Arrays.asList("beforeFileSync", "afterFileSync", "afterRename",
          "afterDirectorySync", "beforeReclamationDataDelete").contains(point);
      assertEquals(beforeDelete, Files.exists(directory.resolve("data")), point);
      assertEquals(beforeDelete || point.equals("afterReclamationDataDelete"),
          Files.exists(directory.resolve("meta")), point);
      var reopened = store(root, false);
      assertTrue(reopened.hasRetirement(101));
      assertThrows(IOException.class, () -> reopened.read(101));
      var forced = new AtomicBoolean();
      hook = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
        if (record.getFileName().toString().endsWith(".reclamation")
            && phase.equals("afterDirectorySync")) {
          forced.set(true);
        }
      });
      try {
        assertTrue(reopened.reclaimRetirement(plan, () -> { }).isComplete(), point);
        assertTrue(forced.get());
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      assertFalse(Files.exists(directory.resolve("data")));
      assertFalse(Files.exists(directory.resolve("meta")));
    }
  }

  @Test
  public void testReclamationRefusesUnknownChangedAndUnjournaledMissingPieces() throws Exception {
    Path root = temp.resolve("reclaim-refusals");
    var plan = reclamationFixture(root);
    var local = store(root, false);
    var directory = local.inspectRetirementDirectory(plan.getRetirement());
    byte[] data = Files.readAllBytes(directory.resolve("data"));
    byte[] meta = Files.readAllBytes(directory.resolve("meta"));
    Files.write(directory.resolve("extra"), new byte[]{1});
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    assertTrue(Files.exists(directory.resolve("data")));
    Files.delete(directory.resolve("extra")); // Fixture-only unexpected entry.
    byte[] damaged = meta.clone();
    damaged[0] ^= 1;
    Files.write(directory.resolve("meta"), damaged);
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    assertTrue(Files.exists(directory.resolve("data"))); // BOTH pieces checked before first unlink.
    Files.write(directory.resolve("meta"), meta);
    Path outside = temp.resolve("reclaim-hardlink");
    Files.createLink(outside, directory.resolve("data"));
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    Files.delete(outside); // Fixture-only extra hardlink; original still exists.
    Files.delete(directory.resolve("meta"));
    Files.createSymbolicLink(directory.resolve("meta"), directory.resolve("data"));
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    Files.delete(directory.resolve("meta")); // Fixture-only symlink.
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    Files.write(directory.resolve("meta"), meta);
    local.prepareReclamation(plan, () -> { });
    var changed = new DatacenterAsyncRetirementReclamation(plan.getRetirement(), hash(3),
        plan.getMetaLength(), plan.getMetaHash(), false);
    assertThrows(IOException.class, () -> local.reclaimRetirement(changed, () -> { }));
    byte[] journal = Files.readAllBytes(root.resolve("blk_101.reclamation"));
    byte[] badJournal = journal.clone();
    badJournal[0] ^= 1;
    Files.write(root.resolve("blk_101.reclamation"), badJournal);
    assertThrows(IOException.class, () -> local.reclaimRetirement(plan, () -> { }));
    assertArrayEquals(data, Files.readAllBytes(directory.resolve("data")));
    Files.write(root.resolve("blk_101.reclamation"), journal);
    assertTrue(local.reclaimRetirement(plan, () -> { }).isComplete()); // Restored positive control.
  }

  @Test
  public void testReclamationAuthorityLossAndFreshRetrySerializeAcrossStores() throws Exception {
    Path root = temp.resolve("reclaim-race");
    var plan = reclamationFixture(root);
    var local = store(root, false);
    var other = store(root, false);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var allowed = new AtomicBoolean(true);
    var executor = Executors.newFixedThreadPool(2);
    var hook = DatacenterAsyncReplicaStateStore.setHookForTests((record, phase) -> {
      if (record.getFileName().toString().endsWith(".reclamation")
          && phase.equals("afterReclamationDataDelete") && allowed.get()) {
        entered.countDown();
        try {
          if (!release.await(10, TimeUnit.SECONDS)) {
            throw new IOException("Reclamation race expired");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException(interrupted);
        }
      }
    });
    try {
      var old = executor.submit(() -> local.reclaimRetirement(plan, () -> {
        if (!allowed.get()) {
          throw new IOException("Fixture authority revoked");
        }
      }));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      allowed.set(false);
      var started = new CountDownLatch(1);
      var fresh = executor.submit(() -> {
        started.countDown();
        return other.reclaimRetirement(plan, () -> { });
      });
      assertTrue(started.await(10, TimeUnit.SECONDS));
      assertFalse(fresh.isDone());
      release.countDown();
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> old.get(10, TimeUnit.SECONDS));
      assertTrue(fresh.get(10, TimeUnit.SECONDS).isComplete());
      assertTrue(store(root, false).readReclamation(101).isComplete());
      assertThrows(IOException.class, () -> other.read(101));
    } finally {
      release.countDown();
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      executor.shutdownNow();
    }
  }

  @Test
  public void testQuarantineCapabilityRequiresExactSealedLabelBeforeTombstone() throws Exception {
    var state = sealedRetirementCopy();
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), generation, "/r3", "dc2");
    var intent = DatacenterAsyncPipelineIntent.create(41, state.getBlock(), 8,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Collections.singletonList(member), state.getChecksum());
    var scope = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementInspection(
        intent, state.getVisibleHash(), UUID.randomUUID().toString());
    byte[] fingerprint = DatacenterAsyncReplicaState.hash(state.toBytes());
    var command = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand(
        scope, hash(1), 2, fingerprint);
    byte[] encoded = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementQuarantineGrant(command), clock.now() + 60000);
    var verified = worker.verifyDatacenterAsyncProof(encoded,
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
    state.requireRetirementCommand(verified, command);
    var query = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementStatusGrant(command), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_GRANT);
    state.requireRetirementStatus(query, command);
    assertThrows(IOException.class, () -> state.requireRetirementCommand(query, command));
    assertThrows(IOException.class, () -> state.requireRetirementStatus(verified, command));

    var store = store(temp.resolve("typed-retirement"), true);
    store.write(state);
    assertThrows(IOException.class, () -> store.prepareRetirement(query, command));

    var cancelled = store(temp.resolve("typed-cancelled-retirement"), true);
    cancelled.write(state);
    cancelled.cancelRetirementBeforeMarker(new DatacenterAsyncRetirementCancellation(state,
        intent.getStreamId(), command.getAuthorizationDigest(), fingerprint));
    assertThrows(IOException.class, () -> cancelled.prepareRetirement(verified, command));
    assertArrayEquals(state.toBytes(), cancelled.read(101).toBytes());
    assertFalse(cancelled.hasRetirement(101));

    var cancellationGrant = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementCancelGrant(command), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.RETIREMENT_CANCEL_GRANT);
    state.requireRetirementCancellation(cancellationGrant, command);
    assertThrows(IOException.class,
        () -> state.requireRetirementCommand(cancellationGrant, command));
    assertThrows(IOException.class, () -> state.requireRetirementCancellation(verified, command));
    assertThrows(IOException.class,
        () -> cancelled.prepareRetirementCancellation(verified, command));
    cancelled.prepareRetirementCancellation(cancellationGrant, command); // Typed durable retry.
    assertArrayEquals(state.toBytes(), cancelled.read(101).toBytes());

    // Metadata-only primitive: the future native caller must verify real bytes before this step.
    var retained = store.prepareRetirement(verified, command);
    assertArrayEquals(retained.toBytes(), store.prepareRetirement(verified, command).toBytes());
    assertThrows(IOException.class, () -> store.read(101));
    var another = sealedRetirementCopy(); // Same bytes/GS, different historical grant incarnation.
    assertThrows(IOException.class, () -> another.requireRetirementCommand(verified, command));
    byte[] wrong = fingerprint.clone();
    wrong[0] ^= 1;
    var changed = new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncRetirementCommand(
        scope, hash(1), 2, wrong);
    var signedWrong = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementQuarantineGrant(changed), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT);
    assertThrows(IOException.class, () -> state.requireRetirementCommand(signedWrong, changed));
    var read = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementInspectionGrant(scope), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.RETIREMENT_INSPECTION_GRANT);
    assertThrows(IOException.class, () -> state.requireRetirementCommand(read, command));
    byte[] receipt = worker.generateDatacenterAsyncQuarantinedReceipt(
        DatacenterAsyncProof.retirementQuarantinedReceipt(command), verified, clock.now() + 60000);
    var completion = worker.verifyDatacenterAsyncProof(receipt,
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT);
    assertThrows(IOException.class, () -> state.requireRetirementCommand(completion, command));
  }

  @Test
  public void testCancellationCrashBarrierCodecAndReload() throws Exception {
    var state = sealedRetirementCopy();
    String operation = UUID.randomUUID().toString();
    byte[] fingerprint = DatacenterAsyncReplicaState.hash(state.toBytes());
    var cancellation = new DatacenterAsyncRetirementCancellation(state, operation, hash(1),
        fingerprint);
    byte[] encoded = cancellation.toBytes();
    assertArrayEquals(encoded, DatacenterAsyncRetirementCancellation.fromBytes(encoded).toBytes());
    cancellation.getAuthorizationDigest()[0] ^= 1;
    assertArrayEquals(encoded, cancellation.toBytes());
    byte[] corrupt = encoded.clone();
    corrupt[0] ^= 1;
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCancellation.fromBytes(corrupt));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCancellation.fromBytes(
        Arrays.copyOf(encoded, encoded.length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCancellation.fromBytes(
        tombstone(state, operation, hash(1)).toBytes()));
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementCancellation(state,
        "../escape", hash(1), fingerprint));
    String[] phases = {"beforeFileSync", "afterFileSync", "afterRename", "afterDirectorySync"};
    for (String crash : phases) {
      Path root = temp.resolve("cancel-" + crash);
      var local = store(root, true);
      local.write(state);
      var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
        if (file.getFileName().toString().contains(".cancelled-") && phase.equals(crash)) {
          throw new IOException("Injected cancellation crash: " + crash);
        }
      });
      try {
        assertThrows(IOException.class, () -> local.cancelRetirementBeforeMarker(cancellation));
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      var reopened = store(root, false);
      assertArrayEquals(state.toBytes(), reopened.read(101).toBytes());
      assertFalse(reopened.hasRetirement(101));
      boolean renamed = crash.equals("afterRename") || crash.equals("afterDirectorySync");
      var denied = tombstone(state, operation, hash(2));
      if (renamed) {
        assertThrows(IOException.class, () -> reopened.beginRetirement(denied));
      } else {
        assertThrows(IOException.class, () -> reopened.readRetirementCancellation(101, operation));
      }
      var forced = new AtomicBoolean();
      hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
        if (file.getFileName().toString().contains(".cancelled-")
            && phase.equals("afterDirectorySync")) {
          forced.set(true);
        }
      });
      try {
        assertArrayEquals(encoded, reopened.cancelRetirementBeforeMarker(cancellation).toBytes());
        assertTrue(forced.get());
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      assertThrows(IOException.class, () -> store(root, false).beginRetirement(denied));
      var refreshed = new DatacenterAsyncRetirementCancellation(state, operation, hash(2),
          fingerprint);
      assertArrayEquals(encoded, reopened.cancelRetirementBeforeMarker(refreshed).toBytes());
      Path record = root.resolve("blk_101.cancelled-" + operation);
      Files.write(record, corrupt);
      assertThrows(IOException.class, () -> reopened.readRetirementCancellation(101, operation));
      assertThrows(IOException.class, () -> reopened.cancelRetirementBeforeMarker(cancellation));
      assertThrows(IOException.class, () -> reopened.beginRetirement(denied));
      assertArrayEquals(state.toBytes(), reopened.read(101).toBytes());
      // A different operation is not revoked, even if the old denial record is corrupt.
      reopened.beginRetirement(tombstone(state, UUID.randomUUID().toString(), hash(2)));
      assertThrows(IOException.class, () -> reopened.cancelRetirementBeforeMarker(cancellation));
    }
  }

  @Test
  public void testCancellationAndQuarantineHaveOneSerializedWinner() throws Exception {
    var state = sealedRetirementCopy();
    for (boolean cancelFirst : new boolean[]{true, false}) {
      var local = store(temp.resolve("cancel-race-" + cancelFirst), true);
      local.write(state);
      String operation = UUID.randomUUID().toString();
      var cancellation = new DatacenterAsyncRetirementCancellation(state, operation, hash(1),
          DatacenterAsyncReplicaState.hash(state.toBytes()));
      var quarantine = tombstone(state, operation, hash(1));
      var entered = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      var executor = Executors.newFixedThreadPool(2);
      var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
        boolean selected = cancelFirst ? file.getFileName().toString().contains(".cancelled-")
            : file.getFileName().toString().endsWith(".retirement");
        if (selected && phase.equals("afterRename")) {
          entered.countDown();
          try {
            if (!release.await(10, TimeUnit.SECONDS)) {
              throw new IOException("Cancellation race timed out");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          }
        }
      });
      try {
        var winner = executor.submit(() -> {
          if (cancelFirst) {
            local.cancelRetirementBeforeMarker(cancellation);
          } else {
            local.beginRetirement(quarantine);
          }
          return true;
        });
        assertTrue(entered.await(10, TimeUnit.SECONDS));
        var started = new CountDownLatch(1);
        var loser = executor.submit(() -> {
          started.countDown();
          if (cancelFirst) {
            assertThrows(IOException.class, () -> local.beginRetirement(quarantine));
          } else {
            assertThrows(IOException.class, () -> local.cancelRetirementBeforeMarker(cancellation));
          }
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertFalse(loser.isDone());
        release.countDown();
        assertTrue(winner.get(10, TimeUnit.SECONDS));
        loser.get(10, TimeUnit.SECONDS);
        var reopened = store(temp.resolve("cancel-race-" + cancelFirst), false);
        assertEquals(!cancelFirst, reopened.hasRetirement(101));
        if (cancelFirst) {
          assertArrayEquals(state.toBytes(), reopened.read(101).toBytes());
          assertThrows(IOException.class, () -> reopened.beginRetirement(quarantine));
        } else {
          assertThrows(IOException.class, () -> reopened.read(101));
          assertThrows(IOException.class,
              () -> reopened.cancelRetirementBeforeMarker(cancellation));
        }
      } finally {
        release.countDown();
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
        executor.shutdownNow();
      }
    }
  }

  @Test
  public void testRetirementExcludesReadsWritesAndPublicationAcrossReload() throws Exception {
    var state = sealedRetirementCopy();
    var root = temp.resolve("retire-exclusion");
    var store = store(root, true);
    store.write(state);
    String operation = UUID.randomUUID().toString();
    var retired = tombstone(state, operation, hash(1));
    byte[] encoded = retired.toBytes();
    assertArrayEquals(encoded, DatacenterAsyncRetirementTombstone.fromBytes(encoded).toBytes());
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementTombstone(state,
        operation, hash(1), hash(2)));
    byte[] corrupt = encoded.clone();
    corrupt[corrupt.length / 2] ^= 1;
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementTombstone.fromBytes(corrupt));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementTombstone.fromBytes(
        Arrays.copyOf(encoded, encoded.length - 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementTombstone.fromBytes(
        Arrays.copyOf(encoded, encoded.length + 1)));
    assertArrayEquals(encoded, store.beginRetirement(retired).toBytes());
    var reopened = store(root, false);
    assertTrue(reopened.hasRetirement(101));
    assertTrue(reopened.hasState(101));
    assertArrayEquals(encoded, reopened.readRetirement(101).toBytes());
    assertThrows(IOException.class, () -> reopened.read(101));
    assertThrows(IOException.class, () -> reopened.write(state));
    assertThrows(IOException.class, () -> reopened.beginPrefixPublication(state));
    assertThrows(IOException.class, () -> reopened.resumePrefixPublication(state, state));
    assertThrows(IOException.class, () -> reopened.completePrefixPublication(state));
    // Fresh authority for the SAME stable operation must not create another local identity.
    var fresh = tombstone(state, operation, hash(2));
    assertArrayEquals(encoded, reopened.beginRetirement(fresh).toBytes());
    fresh.getAuthorizationDigest()[0] ^= 1;
    assertArrayEquals(hash(2), fresh.getAuthorizationDigest());
    var other = tombstone(state, UUID.randomUUID().toString(), hash(2));
    assertThrows(IOException.class, () -> reopened.beginRetirement(other));
    assertThrows(IOException.class, () -> reopened.retirementDirectory(other));
    Path retained = reopened.retirementDirectory(fresh);
    assertEquals(retained, reopened.retirementDirectory(retired));
    assertEquals(java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"),
        Files.getPosixFilePermissions(retained));
    Files.write(retained.resolve("data"), new byte[]{7});
    assertArrayEquals(new byte[]{7}, Files.readAllBytes(retained.resolve("data")));
    // A lost label, corrupt marker or TTL passage never reclassifies the block as ordinary.
    Files.delete(root.resolve("blk_101.state"));
    clock.advance(120000);
    assertTrue(store(root, false).hasState(101));
    assertArrayEquals(encoded, store(root, false).readRetirement(101).toBytes());
    Files.write(root.resolve("blk_101.retirement"), corrupt);
    assertTrue(store(root, false).hasRetirement(101));
    assertTrue(store(root, false).hasState(101));
    assertThrows(IOException.class, () -> reopened.readRetirement(101));
    assertThrows(IOException.class, () -> reopened.write(state));
    assertThrows(IOException.class, () -> reopened.beginRetirement(retired));
  }

  @Test
  public void testRetirementCrashBarrierAndPrivateDestinationRefusal() throws Exception {
    var state = sealedRetirementCopy();
    var retired = tombstone(state, UUID.randomUUID().toString(), hash(1));
    String[] phases = {"beforeFileSync", "afterFileSync", "afterRename", "afterDirectorySync"};
    for (String crash : phases) {
      Path root = temp.resolve("retire-" + crash);
      var store = store(root, true);
      store.write(state);
      var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
        if (file.getFileName().toString().endsWith(".retirement") && phase.equals(crash)) {
          throw new IOException("Injected retirement crash: " + crash);
        }
      });
      try {
        assertThrows(IOException.class, () -> store.beginRetirement(retired));
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      var reopened = store(root, false);
      boolean renamed = crash.equals("afterRename") || crash.equals("afterDirectorySync");
      assertEquals(renamed, reopened.hasRetirement(101));
      if (renamed) {
        assertThrows(IOException.class, () -> reopened.read(101));
      } else {
        assertArrayEquals(state.toBytes(), reopened.read(101).toBytes());
        assertThrows(IOException.class, () -> reopened.retirementDirectory(retired));
      }
      var forced = new AtomicBoolean();
      hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
        if (file.getFileName().toString().endsWith(".retirement")
            && phase.equals("afterDirectorySync")) {
          forced.set(true);
        }
      });
      try {
        assertArrayEquals(retired.toBytes(), reopened.beginRetirement(retired).toBytes());
        assertTrue(forced.get());
      } finally {
        DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      }
      // A symlink must never redirect the future private pair mover outside the volume store.
      Files.createSymbolicLink(root.resolve("retired"), temp);
      assertThrows(IOException.class, () -> reopened.retirementDirectory(retired));
      assertTrue(reopened.hasRetirement(101));
    }
    var prefix = DatacenterAsyncReplicaState.importedPrefix(copyGrant(513, 17, 7, false),
        target, DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    assertThrows(IOException.class, () -> tombstone(prefix, UUID.randomUUID().toString(), hash(1)));
    var allocated = DatacenterAsyncReplicaState.allocated(grant, target,
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    assertThrows(IOException.class,
        () -> tombstone(allocated, UUID.randomUUID().toString(), hash(1)));
    var pending = store(temp.resolve("retire-pending"), true);
    pending.beginPrefixPublication(state);
    assertThrows(IOException.class, () -> pending.beginRetirement(retired));
  }

  @Test
  public void testRetirementSerializesAgainstLateStateMutation() throws Exception {
    var state = sealedRetirementCopy();
    var store = store(temp.resolve("retire-race"), true);
    store.write(state);
    var retired = tombstone(state, UUID.randomUUID().toString(), hash(1));
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var executor = Executors.newFixedThreadPool(2);
    var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      if (file.getFileName().toString().endsWith(".retirement") && phase.equals("afterRename")) {
        entered.countDown();
        try {
          if (!release.await(10, TimeUnit.SECONDS)) {
            throw new IOException("Retirement race latch expired");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException(interrupted);
        }
      }
    });
    try {
      var retiring = executor.submit(() -> store.beginRetirement(retired));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      var started = new CountDownLatch(1);
      var late = executor.submit(() -> {
        started.countDown();
        assertThrows(IOException.class, () -> store.write(state));
        assertThrows(IOException.class, () -> store.beginPrefixPublication(state));
      });
      assertTrue(started.await(10, TimeUnit.SECONDS));
      assertFalse(late.isDone());
      release.countDown();
      assertArrayEquals(retired.toBytes(), retiring.get(10, TimeUnit.SECONDS).toBytes());
      late.get(10, TimeUnit.SECONDS);
      assertArrayEquals(retired.toBytes(), store.readRetirement(101).toBytes());
    } finally {
      release.countDown();
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
      executor.shutdownNow();
    }
  }

  @Test
  public void testPendingPrefixRecoveryCoversMarkerBeforeLabelAndMonotonicAdvance()
      throws Exception {
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var first = DatacenterAsyncReplicaState.importedPrefix(copyGrant(513, 17, 7, false),
        target, checksum);
    var root = temp.resolve("pending-prefix");
    var store = store(root, true);
    var hook = DatacenterAsyncReplicaStateStore.setHookForTests((path, phase) -> {
      if (path.getFileName().toString().endsWith(".state") && phase.equals("afterFileSync")) {
        throw new IOException("Injected failure after marker but before first label");
      }
    });
    try {
      assertThrows(IOException.class, () -> store.beginPrefixPublication(first));
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
    }
    assertTrue(store.hasPendingPublication(101));
    assertThrows(IOException.class, () -> store.read(101));
    assertArrayEquals(first.toBytes(), store.pendingPrefixPublication(101).toBytes());
    store.resumePrefixPublication(first, first); // Synthetic physical facts; native test does IO.
    store.completePrefixPublication(first);
    var next = first.nextImportedCopy(copyGrant(1025, 17, 8, false), target, checksum);
    hook = DatacenterAsyncReplicaStateStore.setHookForTests((path, phase) -> {
      if (path.getFileName().toString().endsWith(".state") && phase.equals("afterFileSync")) {
        throw new IOException("Injected failure with previous label still present");
      }
    });
    try {
      assertThrows(IOException.class, () -> store.beginPrefixPublication(next));
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
    }
    assertArrayEquals(first.toBytes(), store.read(101).toBytes());
    assertArrayEquals(next.toBytes(), store.pendingPrefixPublication(101).toBytes());
    var marker = root.resolve("blk_101.publication");
    byte[] intact = Files.readAllBytes(marker);
    byte[] corrupt = intact.clone();
    corrupt[0] ^= 1;
    Files.write(marker, corrupt);
    assertThrows(IOException.class, () -> store.pendingPrefixPublication(101));
    Files.write(marker, intact);
    var longer = next.nextImportedCopy(copyGrant(1537, 17, 9, false), target, checksum);
    store.resumePrefixPublication(next, longer);
    assertArrayEquals(longer.toBytes(), store(root, false).pendingPrefixPublication(101).toBytes());
    assertThrows(IOException.class, () -> store.resumePrefixPublication(first, first));
    store.completePrefixPublication(longer);
    assertFalse(store.hasPendingPublication(101));
    assertArrayEquals(longer.toBytes(), store(root, false).read(101).toBytes());
  }

  @Test
  public void testReadOnlyPrefixLabelsPersistOnlyMonotonicCopySuccessors() throws Exception {
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var root = temp.resolve("readonly-prefix");
    var store = store(root, true);
    var initial = copyGrant(513, 17, 7, false);
    var old = DatacenterAsyncReplicaState.importedPrefix(initial, target, checksum);
    store.write(old);
    var recovered = store(root, false).read(101);
    assertTrue(recovered.isImportedPrefix());
    assertEquals(513, recovered.getVisiblePrefix());
    assertThrows(IOException.class, () -> DatacenterAsyncReplicaState.importedFinalized(
        initial, target, checksum));
    assertThrows(IOException.class, () -> recovered.requireSourceInspection(initial));
    var next = recovered.nextImportedCopy(copyGrant(1025, 17, 8, false), target, checksum);
    store.write(next); // Unit metadata facts only; native caller must verify physical history.
    assertArrayEquals(next.toBytes(), store(root, false).read(101).toBytes());
    store.write(next); // Identical durable retry is allowed; old state is not.
    assertThrows(IOException.class, () -> store.write(old));
    assertThrows(IOException.class, () -> next.nextImportedCopy(copyGrant(513, 17, 8, false),
        target, checksum));
    assertThrows(IOException.class, () -> next.nextImportedCopy(copyGrant(1025, 18, 8, false),
        target, checksum));
    assertThrows(IOException.class, () -> next.nextImportedCopy(copyGrant(1025, 17, 7, false),
        target, checksum));
    var sealed = next.nextImportedCopy(copyGrant(1025, 17, 8, true), target, checksum);
    store.write(sealed);
    assertFalse(store(root, false).read(101).isImportedPrefix());
    assertThrows(IOException.class, () -> sealed.nextImportedCopy(
        copyGrant(2049, 17, 9, false), target, checksum));
  }

  private VerifiedAsyncProof copyGrant(int length, long gs, long epoch, boolean seal)
      throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(
        target.getDatanodeUuid(), target.getStorageId(), generation, "/r3", "dc2");
    var intent = DatacenterAsyncPipelineIntent.create(
        41, new ExtendedBlock("BP-state", 101, length, gs), epoch,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Collections.singletonList(member), DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C,
            512));
    var claims = seal ? DatacenterAsyncProof.deliveryFinalizedGrant(intent, hash(length))
        : DatacenterAsyncProof.deliveryPrefixGrant(intent, hash(length));
    return worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(claims,
        clock.now() + 60000), claims.getPurpose());
  }

  @Test
  public void testImportedSenderAuthorityCannotWriteOrInspectPrefixes() throws Exception {
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var copy = DatacenterAsyncReplicaState.importedFinalized(copyGrant(513, 17, 7, true),
        target, checksum);
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), UUID.randomUUID().toString(), "/r3", "dc2");
    var intent = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-state", 101, 513, 17), 9,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Collections.singletonList(member), checksum);
    var claims = DatacenterAsyncProof.importedSealedSourceGrant(intent, hash(513));
    byte[] encoded = master.generateDatacenterAsyncProof(claims, clock.now() + 60000);
    var read = worker.verifyDatacenterAsyncProof(encoded, claims.getPurpose());
    read.requirePipelineIntent(intent);
    byte[] before = copy.toBytes();
    copy.requireImportedSourceInspection(read);
    assertArrayEquals(before, copy.toBytes(), "read admission must not renew/relabel local state");
    assertThrows(IOException.class, () -> read.requirePacketWriter(intent, target.getDatanodeUuid(),
        target.getStorageId(), member.getBootId()));
    assertThrows(IOException.class,
        () -> DatacenterAsyncReplicaState.importedFinalized(read, target, checksum));
    assertThrows(IOException.class, () -> copy.requireSourceInspection(read));
    var prefix = DatacenterAsyncReplicaState.importedPrefix(copyGrant(513, 17, 7, false),
        target, checksum);
    assertThrows(IOException.class, () -> prefix.requireImportedSourceInspection(read));
    var wrongHash = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.importedSealedSourceGrant(intent, hash(514)), clock.now() + 60000),
        claims.getPurpose());
    assertThrows(IOException.class, () -> copy.requireImportedSourceInspection(wrongHash));
    var wrongVersion = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-state", 101, 513, 18), 9,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Collections.singletonList(member), checksum);
    var wrong = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.importedSealedSourceGrant(wrongVersion, hash(513)),
        clock.now() + 60000), claims.getPurpose());
    assertThrows(IOException.class, () -> copy.requireImportedSourceInspection(wrong));
    byte[] forged = encoded.clone();
    forged[forged.length - 1] ^= 1;
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(forged,
        claims.getPurpose()));
    assertImportedSenderRejectsWrongBoot(intent, encoded);
  }

  private void assertImportedSenderRejectsWrongBoot(DatacenterAsyncPipelineIntent source,
      byte[] read) throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member("dn-two", "storage-two",
        UUID.randomUUID().toString(), "/r1", "dc1");
    var destination = DatacenterAsyncPipelineIntent.create(41, source.getCapacity(), 9,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Collections.singletonList(member), source.getChecksum());
    long deadline = clock.now() + 60000;
    byte[] copy = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.deliveryFinalizedGrant(destination, hash(513)), deadline);
    var token = master.generateDatacenterAsyncTransportToken("unit-sender", destination, deadline);
    var request = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest
        .create(destination, token, copy);
    var peer = new org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder().setNodeID(
        new org.apache.hadoop.hdfs.protocol.DatanodeID("127.0.0.1", "localhost", "dn-two",
            5000, 5001, 5002, 5003)).build();
    var unsigned = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand
        .create(source, read, peer, request, deadline);
    var command = unsigned.withDispatchGrant(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.sealedDeliveryDispatchGrant(source, source.getCapacity(), 9,
            target, unsigned.dispatchDigest()), deadline));
    var keys = new org.apache.hadoop.hdfs.security.token.block.BlockPoolTokenSecretManager();
    keys.addBlockPool("BP-state", worker);
    var dn = org.mockito.Mockito.mock(DataNode.class);
    org.mockito.Mockito.when(dn.isDatacenterAsyncStorageActivated("BP-state")).thenReturn(true);
    org.mockito.Mockito.when(dn.getBlockPoolTokenSecretManager()).thenReturn(keys);
    org.mockito.Mockito.when(dn.getDatacenterAsyncDeliveryResourceManager()).thenReturn(
        new DatacenterAsyncDeliveryResources(new org.apache.hadoop.conf.Configuration(false)));
    org.mockito.Mockito.when(dn.getDatanodeUuid()).thenReturn(target.getDatanodeUuid());
    var guard = org.mockito.Mockito.mock(DatacenterAsyncEpochGuard.class);
    IOException refused = assertThrows(IOException.class, () -> DatacenterAsyncDeliverySender.send(
        dn, guard, UUID.randomUUID().toString(), command,
        new DatacenterAsyncDeliverySender.Cancellation(), (a, b, c, d, e) -> {
          throw new AssertionError("wrong boot must not reach capture");
        }));
    assertTrue(refused.getMessage().contains("another boot"));
    org.mockito.Mockito.verifyNoInteractions(guard);
  }

  @Test
  public void testBoundLocalStateKeepsAttemptDigestAndDistinctRepairAuthority() throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(
        target.getDatanodeUuid(), target.getStorageId(), UUID.randomUUID().toString(), "/r1",
        "dc1");
    var intent = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        41, new ExtendedBlock("BP-state", 101, 4096, 17), 7,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", UUID.randomUUID().toString(), new byte[32],
        3, Collections.singletonList(member),
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    var bound = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.writeAttemptGrant(intent, false), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT);
    var store = store(temp.resolve("bound"), true);
    var state = DatacenterAsyncReplicaState.allocated(bound, target, intent.getChecksum());
    store.write(state);
    state = state.confirm(bound, 513, hash(513), false, false, UUID.randomUUID().toString());
    store.write(state);
    var loaded = store.read(101);
    loaded.requireGrant(bound);
    assertThrows(IOException.class, () -> loaded.requireGrant(grant));
    assertThrows(IOException.class, () -> loaded.requireRepairGrant(bound));
    var repair = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.boundRepairGrant(intent, 8, true), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.BOUND_REPAIR_GRANT);
    var repaired = loaded.repaired(repair, true, UUID.randomUUID().toString());
    store.write(repaired);
    var readBack = store.read(101);
    assertEquals(513, readBack.getVisiblePrefix());
    assertEquals(513, readBack.getDurablePrefix());
    readBack.requireGrant(bound); // Metadata binding only;pool guard still enforces current epoch.
    assertThrows(IOException.class, () -> readBack.requireGrant(repair));
    var another = org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.create(
        41, intent.getCapacity(), 7, intent.getStreamId(), UUID.randomUUID().toString(),
        new byte[32], 3, intent.getMembers(), intent.getChecksum());
    var wrong = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.boundRepairGrant(another, 8, true), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.BOUND_REPAIR_GRANT);
    assertThrows(IOException.class, () -> readBack.requireRepairGrant(wrong));
  }

  @Test
  public void testSealedCopyRepairRetainsCutAndRecoversPendingPublication() throws Exception {
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var original = DatacenterAsyncReplicaState.importedFinalized(copyGrant(513, 17, 7, true),
        target, checksum);
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), generation, "/r3", "dc2");
    var intent = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-state", 101, 513, 17), 8, UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), new byte[32], 3, Collections.singletonList(member), checksum);
    var verified = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.deliveryFinalizedGrant(intent, hash(513)), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT);
    var repaired = original.repairedSealedCopy(verified, intent);
    assertTrue(repaired.isImportedCopy());
    assertFalse(repaired.isImportedPrefix());
    assertEquals(original.getRevision() + 1, repaired.getRevision());
    repaired.requireImportedInspection(verified, intent);
    assertThrows(IOException.class, () -> repaired.requireGrant(grant));
    for (int mismatch = 0; mismatch < 3; mismatch++) {
      var changed = DatacenterAsyncPipelineIntent.create(41,
          new ExtendedBlock("BP-state", 101, mismatch == 0 ? 1025 : 513,
              mismatch == 1 ? 18 : 17), 8, UUID.randomUUID().toString(),
          UUID.randomUUID().toString(), new byte[32], 3, intent.getMembers(), checksum);
      var claim = mismatch == 2 ? DatacenterAsyncProof.deliveryPrefixGrant(changed, hash(513))
          : DatacenterAsyncProof.deliveryFinalizedGrant(changed, hash(513));
      var wrong = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
          claim, clock.now() + 60000), claim.getPurpose());
      assertThrows(IOException.class, () -> original.repairedSealedCopy(wrong, changed));
    }
    Path root = temp.resolve("sealed-copy-repair");
    var store = store(root, true);
    store.write(original);
    var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      if (file.getFileName().toString().endsWith(".state") && phase.equals("afterFileSync")) {
        throw new IOException("Injected copy repair marker before label");
      }
    });
    try {
      assertThrows(IOException.class, () -> store.beginPrefixPublication(repaired));
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
    }
    var reopened = store(root, false);
    assertArrayEquals(original.toBytes(), reopened.read(101).toBytes());
    assertArrayEquals(repaired.toBytes(), reopened.pendingPrefixPublication(101).toBytes());
    reopened.resumePrefixPublication(repaired, repaired);
    reopened.completePrefixPublication(repaired);
    assertArrayEquals(repaired.toBytes(), reopened.read(101).toBytes());
    assertThrows(IOException.class, () -> reopened.write(original));
  }

  @Test
  public void testOriginalSealedRepairPreservesIdentityAcrossPublicationRecovery()
      throws Exception {
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-state", 101, 4096, 17), 7, UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), new byte[32], 3, Collections.singletonList(member), checksum);
    var bound = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.writeAttemptGrant(intent, false), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT);
    var allocated = DatacenterAsyncReplicaState.allocated(bound, target, checksum);
    var sealed = allocated.confirm(bound, 513, hash(513), true, true,
        UUID.randomUUID().toString());
    var copyIntent = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-state", 101, 513, 17), 8, UUID.randomUUID().toString(),
        UUID.randomUUID().toString(), new byte[32], 3, Collections.singletonList(
            new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
                target.getStorageId(), generation, "/r1", "dc1")), checksum);
    var copy = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.deliveryFinalizedGrant(copyIntent, hash(513)), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT);
    assertThrows(IOException.class, () -> allocated.repairedOriginalSealedCopy(copy, copyIntent));
    assertThrows(IOException.class, () -> sealed.repairedOriginalSealedCopy(bound, intent));
    var wrongHash = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.deliveryFinalizedGrant(copyIntent, hash(514)), clock.now() + 60000),
        DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT);
    assertThrows(IOException.class, () -> sealed.repairedOriginalSealedCopy(wrongHash, copyIntent));
    for (int mismatch = 0; mismatch < 3; mismatch++) {
      var changed = DatacenterAsyncPipelineIntent.create(41,
          new ExtendedBlock("BP-state", 101, mismatch == 0 ? 1025 : 513,
              mismatch == 1 ? 18 : 17), 8, UUID.randomUUID().toString(),
          UUID.randomUUID().toString(), new byte[32], 3, copyIntent.getMembers(),
          DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, mismatch == 2 ? 1024 : 512));
      var changedGrant = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
          DatacenterAsyncProof.deliveryFinalizedGrant(changed, hash(513)), clock.now() + 60000),
          DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT);
      assertThrows(IOException.class,
          () -> sealed.repairedOriginalSealedCopy(changedGrant, changed));
    }
    var repaired = sealed.repairedOriginalSealedCopy(copy, copyIntent);
    assertTrue(repaired.isImportedCopy());
    assertFalse(repaired.isOriginalSealedWriter());
    assertEquals(sealed.getRevision() + 1, repaired.getRevision());
    assertArrayEquals(sealed.getVisibleHash(), repaired.getVisibleHash());
    Path root = temp.resolve("original-repair");
    var store = store(root, true);
    store.write(allocated);
    store.write(sealed);
    var hook = DatacenterAsyncReplicaStateStore.setHookForTests((file, phase) -> {
      if (file.getFileName().toString().endsWith(".state") && phase.equals("afterFileSync")) {
        throw new IOException("Injected interruption between copy marker and writer label");
      }
    });
    try {
      assertThrows(IOException.class, () -> store.beginPrefixPublication(repaired));
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(hook);
    }
    assertArrayEquals(sealed.toBytes(), store.read(101).toBytes());
    var reopened = store(root, false);
    assertArrayEquals(repaired.toBytes(), reopened.pendingPrefixPublication(101).toBytes());
    reopened.resumePrefixPublication(repaired, repaired);
    reopened.completePrefixPublication(repaired);
    assertFalse(reopened.hasPendingPublication(101));
    assertArrayEquals(repaired.toBytes(), reopened.read(101).toBytes());
    assertThrows(IOException.class, () -> reopened.write(sealed));
  }

  @Test
  public void testHflushPreservesPriorHsyncBoundAcrossReloadWithoutGrantRenewal() throws Exception {
    Path root = temp.resolve("state");
    DatacenterAsyncReplicaStateStore store = store(root, true);
    DatacenterAsyncReplicaState zero = DatacenterAsyncReplicaState.allocated(grant, target,
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    store.write(zero);
    DatacenterAsyncReplicaState synced = prefix(zero, 4, true, false);
    store.write(synced);
    DatacenterAsyncReplicaState flushed = prefix(synced, 8, false, false);
    store.write(flushed);
    DatacenterAsyncReplicaState recovered = store(root, false).read(101);
    assertEquals(DataChecksum.Type.CRC32C, recovered.getChecksum().getChecksumType());
    assertEquals(512, recovered.getChecksum().getBytesPerChecksum());
    assertThrows(IOException.class, () -> DatacenterAsyncReplicaState.allocated(grant, target,
        DataChecksum.newDataChecksum(DataChecksum.Type.NULL, 512)));
    assertThrows(IOException.class, () -> DatacenterAsyncReplicaState.allocated(grant, target,
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 2 * 1024 * 1024)));
    assertEquals(8, recovered.getVisiblePrefix());
    assertEquals(4, recovered.getDurablePrefix());
    assertArrayEquals(hash(8), recovered.getVisibleHash());
    assertArrayEquals(hash(4), recovered.getDurableHash());
    byte[] defensive = recovered.getVisibleHash();
    defensive[0] ^= 1;
    assertArrayEquals(hash(8), recovered.getVisibleHash());
    assertThrows(IOException.class, () -> prefix(recovered, 3, true, false));
    assertThrows(IOException.class, () -> recovered.confirm(grant, 8, hash(7),
        false, false, UUID.randomUUID().toString()));
    VerifiedAsyncProof otherGeneration = issue(18);
    assertThrows(IOException.class, () -> recovered.confirm(otherGeneration, 12, hash(12),
        true, false, UUID.randomUUID().toString()));
    DatacenterAsyncReplicaState complete = prefix(recovered, 12, false, true);
    store.write(complete);
    assertEquals(4, complete.getDurablePrefix(), "Finalization alone is not fsync");
    assertThrows(IOException.class, () -> prefix(complete, 13, true, true));
    assertThrows(IOException.class, () -> prefix(complete, 12, false, false));
    DatacenterAsyncReplicaState durable = prefix(complete, 12, true, true);
    store.write(durable);
    assertEquals(12, durable.getDurablePrefix());
    assertTrue(store(root, false).read(101).isFinalized());
    clock.advance(60001);
    DatacenterAsyncReplicaState afterExpiry = store(root, false).read(101);
    assertEquals(12, afterExpiry.getVisiblePrefix());
    assertThrows(IOException.class, () -> prefix(afterExpiry, 12, true, true),
        "Persistent metadata does not renew a cached/expired authority grant");
    assertThrows(IOException.class, () -> new DatacenterAsyncReplicaStateStore(root, "BP-state",
        "dn-one", "storage-wrong", generation, false));
    assertThrows(IOException.class, () -> new DatacenterAsyncReplicaStateStore(root, "BP-state",
        "dn-one", "storage-one", UUID.randomUUID().toString(), false));
  }

  @Test
  public void testUncertainRenameRetryCasAndCorruptionNeverResetProtectedState() throws Exception {
    Path root = temp.resolve("uncertain");
    DatacenterAsyncReplicaStateStore store = store(root, true);
    DatacenterAsyncReplicaState initial = DatacenterAsyncReplicaState.allocated(grant, target,
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    store.write(initial);
    DatacenterAsyncReplicaState first = prefix(initial, 4, true, false);
    AtomicBoolean fail = new AtomicBoolean(true);
    AtomicInteger forces = new AtomicInteger();
    AtomicInteger directories = new AtomicInteger();
    DatacenterAsyncReplicaStateStore.Hook old = DatacenterAsyncReplicaStateStore.setHookForTests(
        (file, phase) -> {
          if (phase.equals("beforeFileSync")) {
            forces.incrementAndGet();
          }
          if (phase.equals("afterDirectorySync")) {
            directories.incrementAndGet();
          }
          if (phase.equals("afterRename") && fail.getAndSet(false)) {
            throw new IOException("Injected uncertain rename before directory sync");
          }
        });
    try {
      assertThrows(IOException.class, () -> store.write(first));
      assertEquals(4, store.read(101).getVisiblePrefix());
      assertEquals(0, directories.get());
      store.write(first); // Finding bytes after failure does not skip repeated force.
      assertEquals(2, forces.get());
      assertEquals(1, directories.get());
    } finally {
      DatacenterAsyncReplicaStateStore.setHookForTests(old);
    }
    DatacenterAsyncReplicaState left = prefix(first, 8, false, false);
    DatacenterAsyncReplicaState right = prefix(first, 12, true, false);
    DatacenterAsyncReplicaStateStore secondHandle = store(root, false);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> a = threads.submit(() -> attempt(store, left, release));
      Future<Boolean> b = threads.submit(() -> attempt(secondHandle, right, release));
      release.countDown();
      assertTrue(a.get(5, TimeUnit.SECONDS) ^ b.get(5, TimeUnit.SECONDS),
          "Exactly one competing same-revision update may commit across store handles");
      assertEquals(3, store.read(101).getRevision());
      assertThrows(IOException.class, () -> store.write(initial));
    } finally {
      threads.shutdownNow();
    }
    Path label = root.resolve("blk_101.state");
    byte[] corrupt = Files.readAllBytes(label);
    corrupt[corrupt.length - 1] ^= 1;
    Files.write(label, corrupt);
    assertThrows(IOException.class, () -> store.read(101));
    assertThrows(IOException.class, () -> store.write(initial));
    assertArrayEquals(corrupt, Files.readAllBytes(label));
    Files.delete(label);
    assertThrows(IOException.class, () -> store.read(101));
    assertThrows(IOException.class, () -> store.write(first));
    assertThrows(IOException.class, () -> DatacenterAsyncReplicaState.fromBytes(
        new byte[DatacenterAsyncReplicaState.MAX_BYTES + 1]));
    assertThrows(IOException.class, () -> DatacenterAsyncReplicaState.fromBytes(
        Arrays.copyOf(first.toBytes(), first.toBytes().length - 1)));
    try (var paths = Files.list(root)) {
      assertFalse(paths.anyMatch(p -> p.getFileName().toString().startsWith(".pending-state-")));
    }
  }

  private boolean attempt(DatacenterAsyncReplicaStateStore store, DatacenterAsyncReplicaState next,
      CountDownLatch release) throws Exception {
    assertTrue(release.await(5, TimeUnit.SECONDS));
    try {
      store.write(next);
      return true;
    } catch (IOException stale) {
      assertEquals("Nonmonotonic protected replica state update", stale.getMessage());
      return false;
    }
  }
}
