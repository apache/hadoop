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
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real retained metadata scans and scheduling-only quota checks, no storage authority. */
public class TestDatacenterAsyncIncomingResources {
  @TempDir
  private Path root;
  private static final class Disk implements DatacenterAsyncIncomingResources.Disk {
    private long held;
    public long available() {
      return 1000 - held;
    }
    public void reserve(long bytes) {
      held += bytes;
    }
    public void release(long bytes) {
      held -= bytes;
    }
  }

  @Test
  public void testCapacityReleaseAndRestartRecountsRetainedBytes() throws Exception {
    var conf = new Configuration(false);
    conf.setInt(DatacenterAsyncIncomingResources.PREFIX + "max.concurrent.transfers", 1);
    conf.setLong(DatacenterAsyncIncomingResources.STAGING_KEY, 200);
    var resource = new DatacenterAsyncIncomingResources(conf);
    var disk = new Disk();
    Path first = root.resolve("first");
    Path second = root.resolve("second");
    var held = resource.reserve(first, 100, 80, Long.MAX_VALUE, () -> List.of(root), disk);
    Files.createDirectory(first);
    Files.write(first.resolve("data"), new byte[80]);
    assertThrows(IOException.class, () -> resource.reserve(second, 100, 80, Long.MAX_VALUE,
        () -> List.of(root), disk));
    assertEquals(100L, resource.status().get("activeReservedBytes"));
    held.close();
    held.close();
    assertEquals(0, disk.held);
    assertEquals(0L, resource.status().get("activeReservedBytes"));
    conf.setLong(DatacenterAsyncIncomingResources.STAGING_KEY, 150);
    var restarted = new DatacenterAsyncIncomingResources(conf);
    assertThrows(IOException.class, () -> restarted.reserve(second, 100, 80, Long.MAX_VALUE,
        () -> List.of(root), disk));
    assertEquals(80L, restarted.status().get("lastRetainedBytes"));
    assertEquals(true, restarted.status().get("lastRetainedScanComplete"));
    assertEquals(0, disk.held);
    assertEquals(80, Files.size(first.resolve("data")));
    try (var next = resource.reserve(second, 100, 80, Long.MAX_VALUE, () -> List.of(root), disk)) {
      assertEquals(100, disk.held); // The original 200-byte limit permits 80 retained+100 new.
    }
    assertEquals(0, disk.held);
  }

  @Test
  public void testScanBoundAndSymlinksRefuseWithoutDeletingRetainedData() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncIncomingResources.STAGING_KEY, 1000);
    conf.setInt(DatacenterAsyncIncomingResources.SCAN_KEY, 1);
    Files.write(root.resolve("retained"), new byte[20]);
    var disk = new Disk();
    var bounded = new DatacenterAsyncIncomingResources(conf);
    assertThrows(IOException.class, () -> bounded.reserve(root.resolve("next"), 100, 80,
        Long.MAX_VALUE, () -> List.of(root), disk));
    assertEquals(false, bounded.status().get("lastRetainedScanComplete"));
    conf.setInt(DatacenterAsyncIncomingResources.SCAN_KEY, 100);
    Files.createSymbolicLink(root.resolve("link"), root.resolve("retained"));
    var unsafe = new DatacenterAsyncIncomingResources(conf);
    assertThrows(IOException.class, () -> unsafe.reserve(root.resolve("next"), 100, 80,
        Long.MAX_VALUE, () -> List.of(root), disk));
    assertEquals(20, Files.size(root.resolve("retained")));
    assertEquals(0, disk.held);
    assertEquals(0, unsafe.status().get("activeReceiverScopes"));
  }

  @Test
  public void testActiveBudgetAndVolumeMarginRefuseBeforeDiskCharge() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncIncomingResources.ACTIVE_KEY, 99);
    var disk = new Disk();
    var active = new DatacenterAsyncIncomingResources(conf);
    assertThrows(IOException.class, () -> active.reserve(root.resolve("next"), 100, 80,
        Long.MAX_VALUE, () -> List.of(root), disk));
    conf.setLong(DatacenterAsyncIncomingResources.ACTIVE_KEY, 0);
    conf.setLong(DatacenterAsyncIncomingResources.FREE_KEY, 901);
    var margin = new DatacenterAsyncIncomingResources(conf);
    assertThrows(IOException.class, () -> margin.reserve(root.resolve("next"), 100, 80,
        Long.MAX_VALUE, () -> List.of(root), disk));
    assertEquals(0, disk.held);
    for (String key : new String[]{DatacenterAsyncIncomingResources.ACTIVE_KEY,
        DatacenterAsyncIncomingResources.STAGING_KEY, DatacenterAsyncIncomingResources.FREE_KEY,
        DatacenterAsyncIncomingResources.SCAN_KEY}) {
      var bad = new Configuration(false);
      bad.setLong(key, -1);
      assertThrows(IllegalArgumentException.class, () -> new DatacenterAsyncIncomingResources(bad));
    }
  }

  @Test
  public void testConcurrentAdmissionScanFailsFastAndDoesNotQueueHandlers() throws Exception {
    var conf = new Configuration(false);
    conf.setLong(DatacenterAsyncIncomingResources.STAGING_KEY, 1000);
    var resource = new DatacenterAsyncIncomingResources(conf);
    var disk = new Disk();
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      var opening = executor.submit(() -> resource.reserve(root.resolve("first"), 100, 80,
          Long.MAX_VALUE, () -> {
            entered.countDown();
            try {
              if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new IOException("test quota scan release timeout");
              }
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IOException(interrupted);
            }
            return List.of(root);
          }, disk));
      assertTrue(entered.await(3, java.util.concurrent.TimeUnit.SECONDS));
      assertThrows(IOException.class, () -> resource.reserve(root.resolve("second"), 100, 80,
          Long.MAX_VALUE, () -> List.of(root), disk));
      assertEquals(1L, resource.status().get("admissionBusyRejected"));
      release.countDown();
      opening.get(3, java.util.concurrent.TimeUnit.SECONDS).close();
      assertEquals(0, disk.held);
      assertEquals(0, resource.status().get("activeReceiverScopes"));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }
}
