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
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

/** Compatibility of native generation upgrade and the guarded exact-generation path. */
@Timeout(60)
public class TestDatacenterCopyGeneration {
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private ExtendedBlock block;

  @BeforeEach
  public void start() throws Exception {
    cluster = new MiniDFSCluster.Builder(new HdfsConfiguration()).numDataNodes(1).build();
    cluster.waitActive();
    fs = cluster.getFileSystem();
    Path file = new Path("/copy-generation");
    DFSTestUtil.createFile(fs, file, 1024, (short) 1, 19);
    block = fs.getClient().getLocatedBlocks(file.toString(),
        0).getLocatedBlocks().get(0).getBlock();
  }

  @Test
  public void testNativeSenderStillUpgradesAnOlderRequestedGeneration() throws Exception {
    ExtendedBlock old = new ExtendedBlock(block);
    old.setGenerationStamp(old.getGenerationStamp() - 1);
    try (BlockSender sender = new BlockSender(old, 0, -1, false, false, true,
        cluster.getDataNodes().get(0), null, CachingStrategy.newDropBehind())) {
      assertEquals(block.getGenerationStamp(), old.getGenerationStamp());
    }
  }

  @Test
  public void testExactSenderRejectsStaleGenerationAndAcceptsCurrent() throws Exception {
    ExtendedBlock old = new ExtendedBlock(block);
    old.setGenerationStamp(old.getGenerationStamp() - 1);
    IOException failure = assertThrows(IOException.class, () -> new BlockSender(old,
        0, -1, false, false, true, cluster.getDataNodes().get(0), null,
        CachingStrategy.newDropBehind(), true));
    assertTrue(failure.getMessage().contains("requires exact generation"));
    assertNotEquals(block.getGenerationStamp(), old.getGenerationStamp());
    try (BlockSender sender = new BlockSender(new ExtendedBlock(block), 0, -1,
        false, false, true, cluster.getDataNodes().get(0), null,
        CachingStrategy.newDropBehind(), true)) {
      assertTrue(cluster.getDataNodes().get(0).getFSDataset().isValidBlock(block));
    }
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(19, 1024),
        DFSTestUtil.readFileBuffer(fs, new Path("/copy-generation")));
  }

  @AfterEach
  public void stop() throws Exception {
    if (fs != null) {
      fs.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
  }
}
