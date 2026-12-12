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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Private unlink mechanics only; publication authority is tested by MiniDFS callers. */
public class TestDatacenterAsyncPublishedStagingCleanup {
  @TempDir
  private Path root;

  private void payload() throws IOException {
    Files.write(root.resolve("data"), new byte[]{1, 2, 3});
    Files.write(root.resolve("meta"), new byte[]{4});
    Files.write(root.resolve("intent"), new byte[]{5});
    Files.write(root.resolve("verified"), new byte[]{6});
  }

  @Test
  public void testDuplicatesReleasedFactsAndUnrelatedFilesPreserved() throws Exception {
    payload();
    Files.createDirectory(root.resolve("native"));
    Files.write(root.resolve("unrelated"), new byte[]{7});
    DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root);
    DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root);
    assertFalse(Files.exists(root.resolve("data")));
    assertFalse(Files.exists(root.resolve("meta")));
    assertFalse(Files.exists(root.resolve("native")));
    assertArrayEquals(new byte[]{5}, Files.readAllBytes(root.resolve("intent")));
    assertArrayEquals(new byte[]{6}, Files.readAllBytes(root.resolve("verified")));
    assertArrayEquals(new byte[]{7}, Files.readAllBytes(root.resolve("unrelated")));
  }

  @Test
  public void testPreflightPreservesPayloadOnUnsafeOrPendingNativePieces() throws Exception {
    payload();
    Path nativeDir = Files.createDirectory(root.resolve("native"));
    Path nativeData = Files.write(nativeDir.resolve("blk_1"), new byte[]{8});
    assertThrows(IOException.class,
        () -> DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root));
    assertTrue(Files.exists(root.resolve("data")));
    Files.delete(nativeData);
    Files.delete(nativeDir);
    Files.delete(root.resolve("meta"));
    Files.createSymbolicLink(root.resolve("meta"), root.resolve("intent"));
    assertThrows(IOException.class,
        () -> DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root));
    assertTrue(Files.exists(root.resolve("data")));
    assertArrayEquals(new byte[]{5}, Files.readAllBytes(root.resolve("intent")));
    Files.delete(root.resolve("meta"));
    Files.createLink(root.resolve("meta"), root.resolve("intent"));
    assertThrows(IOException.class,
        () -> DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root));
    assertTrue(Files.exists(root.resolve("data")));
  }

  @Test
  public void testPartialUnlinkRetryPreservesFacts() throws Exception {
    payload();
    Files.delete(root.resolve("data")); // Process lost after first unlink, before directory force.
    DatacenterAsyncDeliveryStage.cleanupPublishedPayload(root);
    assertFalse(Files.exists(root.resolve("meta")));
    assertTrue(Files.exists(root.resolve("intent")));
    assertTrue(Files.exists(root.resolve("verified")));
  }
}
