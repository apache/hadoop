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

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.util.DataChecksum;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Local fact persistence mechanics; MiniDFS separately tests native publication authority. */
public class TestDatacenterAsyncStagingPublication {
  @TempDir
  private Path root;

  private Path create(Path dir) throws Exception {
    Files.createDirectory(dir);
    var intent = DatacenterAsyncPipelineIntent.create(41,
        new ExtendedBlock("BP-test", 101, 3, 9), 7, UUID.randomUUID().toString(),
        dir.getFileName().toString(), new byte[32], 3,
        List.of(new DatacenterAsyncPipelineIntent.Member("dn-1", "storage-1",
            UUID.randomUUID().toString(), "/r1", "dc1")),
        DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    try (var out = new DataOutputStream(Files.newOutputStream(dir.resolve("intent")))) {
      byte[] encoded = intent.toBytes();
      out.writeInt(0x44435331);
      out.writeInt(encoded.length);
      out.write(encoded);
      out.write(new byte[32]);
    }
    Files.write(dir.resolve("verified"), new byte[32]);
    Files.write(dir.resolve("data"), new byte[]{1, 2, 3});
    Files.write(dir.resolve("meta"), new byte[]{4});
    return dir;
  }

  private Path create() throws Exception {
    return create(root.resolve(UUID.randomUUID().toString()));
  }

  @Test
  public void testPersistedFactRecoversPartialUnlinkAndRetainsHistory() throws Exception {
    Path dir = create();
    DatacenterAsyncStagingPublication.record(dir);
    DatacenterAsyncStagingPublication.record(dir);
    Files.delete(dir.resolve("data"));
    assertTrue(DatacenterAsyncStagingPublication.recover(dir));
    assertFalse(DatacenterAsyncStagingPublication.recover(dir));
    assertFalse(Files.exists(dir.resolve("meta")));
    assertEquals(72, Files.size(dir.resolve("publication-complete")));
    assertTrue(Files.exists(dir.resolve("intent")));
    assertTrue(Files.exists(dir.resolve("verified")));
  }

  @Test
  public void testUnmarkedAndTemporaryFactsNeverAuthorizeCleanup() throws Exception {
    Path dir = create();
    Files.write(dir.resolve("publication-complete.tmp"), new byte[72]);
    assertFalse(DatacenterAsyncStagingPublication.recover(dir));
    assertEquals(3, Files.size(dir.resolve("data")));
    assertThrows(IOException.class, () -> DatacenterAsyncStagingPublication.record(dir));
    assertFalse(Files.exists(dir.resolve("publication-complete")));
    assertEquals(3, Files.size(dir.resolve("data")));
  }

  @Test
  public void testCorruptSwappedOrLinkedFactsRefuseBeforeUnlink() throws Exception {
    Path dir = create();
    DatacenterAsyncStagingPublication.record(dir);
    byte[] original = Files.readAllBytes(dir.resolve("publication-complete"));
    byte[] corrupt = original.clone();
    corrupt[9] ^= 1;
    Files.write(dir.resolve("publication-complete"), corrupt);
    assertThrows(IOException.class, () -> DatacenterAsyncStagingPublication.recover(dir));
    Files.write(dir.resolve("publication-complete"), original);
    Path other = create();
    Files.write(other.resolve("publication-complete"), original);
    assertThrows(IOException.class, () -> DatacenterAsyncStagingPublication.recover(other));
    Files.delete(dir.resolve("verified"));
    Files.createSymbolicLink(dir.resolve("verified"), other.resolve("verified"));
    assertThrows(IOException.class, () -> DatacenterAsyncStagingPublication.recover(dir));
    assertEquals(3, Files.size(dir.resolve("data")));
    assertEquals(3, Files.size(other.resolve("data")));
  }

  @Test
  public void testCompactionResumesOnlyMetadataRetirement() throws Exception {
    var published = create();
    DatacenterAsyncStagingPublication.record(published);
    assertTrue(DatacenterAsyncStagingPublication.recover(published));
    assertTrue(DatacenterAsyncStagingPublication.compact(published));
    assertFalse(Files.exists(published));

    var unresolved = create();
    assertFalse(DatacenterAsyncStagingPublication.compact(unresolved));
    assertEquals(3, Files.size(unresolved.resolve("data")));

    var partial = create();
    DatacenterAsyncStagingPublication.record(partial);
    DatacenterAsyncStagingPublication.recover(partial);
    var retired = Files.move(partial, root.resolve(".published-" + partial.getFileName()));
    Files.delete(retired.resolve("intent")); // Crash during metadata-only deletion.
    Files.write(retired.resolve("data"), new byte[]{1, 2, 3});
    assertThrows(IOException.class, () -> DatacenterAsyncStagingPublication
        .finishCompaction(retired));
    assertEquals(3, Files.size(retired.resolve("data")));
    Files.delete(retired.resolve("data"));
    assertTrue(DatacenterAsyncStagingPublication.finishCompaction(retired));
    assertFalse(Files.exists(retired));
  }

  @Test
  public void testInactiveCleanupSkipsLiveAndVerifiedButDropsInterruptedIngest() throws Exception {
    var conf = new Configuration(false);
    conf.setBoolean(DatacenterAsyncIncomingResources.CLEANUP_KEY, true);
    var resource = new DatacenterAsyncIncomingResources(conf);
    var verified = create();
    var interrupted = create();
    Files.delete(interrupted.resolve("verified"));
    var live = root.resolve(UUID.randomUUID().toString());
    try (var active = resource.reserve(live, 500, 3, Long.MAX_VALUE,
        () -> List.of(root), new Disk())) {
      Files.createDirectory(live);
      Files.write(live.resolve("data"), new byte[]{1, 2, 3});
      try (var next = resource.reserve(interrupted, 500, 3, Long.MAX_VALUE,
          () -> List.of(root), new Disk())) {
        assertFalse(Files.exists(interrupted));
        assertEquals(3, Files.size(live.resolve("data")));
        assertEquals(3, Files.size(verified.resolve("data")));
        assertEquals(1L, resource.status().get("discardedUnverifiedStages"));
      }
    }
  }

  private static final class Disk implements DatacenterAsyncIncomingResources.Disk {
    public long available() {
      return 1000000;
    }
    public void reserve(long bytes) { }
    public void release(long bytes) { }
  }

  @Test
  public void testQuotaScanSkipsActiveThenRecoversAfterScopeReleased() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncIncomingResources.STAGING_KEY, 4096);
    var resource = new DatacenterAsyncIncomingResources(conf);
    Path dir = root.resolve(UUID.randomUUID().toString());
    try (var held = resource.reserve(dir, 500, 3, Long.MAX_VALUE,
        () -> List.of(root), new Disk())) {
      create(dir);
      DatacenterAsyncStagingPublication.record(dir);
      try (var next = resource.reserve(root.resolve("other"), 500, 3, Long.MAX_VALUE,
          () -> List.of(root), new Disk())) {
        assertTrue(Files.exists(dir.resolve("data")));
        assertEquals(0L, resource.status().get("recoveredPublishedStages"));
      }
    }
    var restarted = new DatacenterAsyncIncomingResources(conf);
    try (var next = restarted.reserve(root.resolve("other"), 500, 3, Long.MAX_VALUE,
        () -> List.of(root), new Disk())) {
      assertFalse(Files.exists(dir.resolve("data")));
      assertEquals(1L, restarted.status().get("recoveredPublishedStages"));
      assertTrue(Files.exists(dir.resolve("publication-complete")));
    }
  }
}
