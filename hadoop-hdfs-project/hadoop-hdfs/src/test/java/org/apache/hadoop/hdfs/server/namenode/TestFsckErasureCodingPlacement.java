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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.StripedFileTestUtil;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ErasureCodingPolicy;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.protocol.LocatedStripedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil;
import org.apache.hadoop.io.erasurecode.CodecUtil;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawErasureCoderFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises the placement warning in the operator-facing fsck report. */
@Tag("slow")
@Timeout(90)
public class TestFsckErasureCodingPlacement {

  @Test
  public void testReportsRackUnsafePlacement(@TempDir java.nio.file.Path baseDir)
      throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 4, "/r2", 3, "/r3", 2), 1);
  }

  @Test
  public void testAcceptsRackSafePlacement(@TempDir java.nio.file.Path baseDir)
      throws Exception {
    String[] racks = {"/r1", "/r1", "/r1", "/r2", "/r2", "/r2", "/r3", "/r3", "/r3"};
    checkPlacement(baseDir, racks, Map.of("/r1", 3, "/r2", 3, "/r3", 3), 0);
  }

  private static void checkPlacement(java.nio.file.Path baseDir, String[] racks,
      Map<String, Integer> expectedRackCounts, int expectedWarnings) throws Exception {
    HdfsConfiguration conf = new HdfsConfiguration();
    ErasureCodingPolicy policy = StripedFileTestUtil.getDefaultECPolicy();
    long length = (long) policy.getCellSize() * policy.getNumDataUnits();
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 2L * policy.getCellSize());
    conf.set(CodecUtil.IO_ERASURECODE_CODEC_RS_RAWCODERS_KEY,
        RSRawErasureCoderFactory.CODER_NAME);

    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(racks.length).racks(racks).build()) {
      cluster.waitActive();
      // Keep the placement stable until fsck has inspected it.
      BlockManagerTestUtil.stopRedundancyThread(cluster.getNamesystem().getBlockManager());
      try (DistributedFileSystem fs = cluster.getFileSystem()) {
        Path dir = new Path("/ec");
        Path file = new Path(dir, "one-stripe");
        fs.mkdirs(dir);
        fs.enableErasureCodingPolicy(policy.getName());
        fs.setErasureCodingPolicy(dir, policy.getName());
        DFSTestUtil.createFile(fs, file, length, (short) 1, 0L);

        LocatedBlocks groups = fs.getClient().getLocatedBlocks(file.toString(), 0);
        assertEquals(1, groups.locatedBlockCount());
        LocatedStripedBlock group = (LocatedStripedBlock) groups.get(0);
        Map<String, Integer> actualRackCounts = new HashMap<>();
        for (DatanodeInfo location : group.getLocations()) {
          actualRackCounts.merge(location.getNetworkLocation(), 1, Integer::sum);
        }
        assertEquals(expectedRackCounts, actualRackCounts);
        Set<Byte> indices = new HashSet<>();
        for (byte index : group.getBlockIndices()) {
          indices.add(index);
        }
        assertEquals(racks.length, indices.size());

        String output = DFSTestUtil.runFsck(conf, 0, true, file.toString(), "-files", "-blocks");
        assertTrue(output.contains("Unsatisfactory placement block groups:\t" + expectedWarnings),
            output);
        assertEquals(expectedWarnings > 0,
            output.contains("Replica placement policy is violated"), output);
      }
    }
  }
}
