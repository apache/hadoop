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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.net.NetworkTopology;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests serialization of runtime policy publication with repair validation. */
public class TestErasureCodingPolicyRefresh {
  /** Signals that policy construction has reached the publication boundary. */
  public static class SignallingPlacementPolicy extends BlockPlacementPolicyDefault {
    private static final CountDownLatch INITIALIZED = new CountDownLatch(1);

    @Override
    public void initialize(Configuration conf, FSClusterStats stats,
        NetworkTopology topology, Host2NodesMap hosts) {
      super.initialize(conf, stats, topology, hosts);
      INITIALIZED.countDown();
    }
  }

  @Test
  @Timeout(60)
  public void testRefreshPublishesOnlyUnderGlobalLock(
      @TempDir Path baseDir) throws Exception {
    Configuration conf = new HdfsConfiguration();
    try (MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf, baseDir.toFile())
        .numDataNodes(0).build()) {
      BlockManager manager = cluster.getNamesystem().getBlockManager();
      BlockPlacementPolicy original = manager.getStriptedBlockPlacementPolicy();
      Configuration updated = new Configuration(conf);
      updated.setClass(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY,
          SignallingPlacementPolicy.class, BlockPlacementPolicy.class);
      ExecutorService executor = Executors.newSingleThreadExecutor();
      try {
        Future<?> refresh;
        cluster.getNamesystem().writeLock(RwLockMode.GLOBAL);
        try {
          refresh = executor.submit(() -> manager.refreshBlockPlacementPolicy(updated));
          assertTrue(SignallingPlacementPolicy.INITIALIZED.await(10, TimeUnit.SECONDS));
          assertFalse(refresh.isDone());
          assertSame(original, manager.getStriptedBlockPlacementPolicy());
        } finally {
          cluster.getNamesystem().writeUnlock(RwLockMode.GLOBAL, "testRefreshPublication");
        }
        refresh.get(10, TimeUnit.SECONDS);
        assertEquals(SignallingPlacementPolicy.class,
            manager.getStriptedBlockPlacementPolicy().getClass());
      } finally {
        executor.shutdownNow();
      }
    }
  }
}
