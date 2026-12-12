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
package org.apache.hadoop.hdfs;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.RollingUpgradeAction;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.FSImage;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.NNStorage.NameNodeFile;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapterMockitoUtil;
import org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil;
import org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider;
import org.apache.hadoop.hdfs.util.Canceler;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

/** Local read routing while PREPARE pins a checkpointing standby namespace. */
@Timeout(90)
public class TestDatacenterPrepareReadFallback {
  @TempDir
  private java.nio.file.Path directory;

  @Test
  public void testLocalFallbackDuringAsyncCheckpoint() throws Exception {
    checkReadFallback(true);
  }

  @Test
  public void testLocalFallbackDuringSyncCheckpoint() throws Exception {
    checkReadFallback(false);
  }

  private void checkReadFallback(boolean asyncLogging) throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_EDITS_ASYNC_LOGGING, asyncLogging);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    conf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        150, TimeUnit.MILLISECONDS);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, true);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        8, TimeUnit.SECONDS);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_FAILBACK_PERIOD_KEY,
        100, TimeUnit.MILLISECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    MiniQJMHACluster qjm = new MiniQJMHACluster.Builder(conf, directory.resolve("dfs").toFile())
        .baseDir(directory.resolve("journals").toString()).setNumNameNodes(3).build();
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.waitActive();
      cluster.transitionToActive(0);
      String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
      conf.setBoolean(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_ENABLED_KEY + "." + ns, true);
      conf.set(HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_DATACENTER_KEY + "." + ns, "dc2");
      for (int i = 0; i < 3; i++) {
        conf.set(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
            i == 1 ? "dc2" : "dc1");
      }
      FSImage image = NameNodeAdapterMockitoUtil.spyOnFsImage(cluster.getNameNode(1));
      doAnswer(call -> {
        entered.countDown();
        if (!release.await(30, TimeUnit.SECONDS)) {
          throw new IOException("Timed out waiting to release rollback image save");
        }
        return call.callRealMethod();
      }).when(image).saveNamespace(any(FSNamesystem.class), eq(NameNodeFile.IMAGE_ROLLBACK),
          any(Canceler.class));
      try (DistributedFileSystem client = HATestUtil.configureObserverReadFs(
          cluster, conf, ObserverReadProxyProvider.class, true)) {
        Path before = new Path("/before-prepare");
        Path later = new Path("/after-pinned-boundary");
        assertTrue(client.mkdirs(before));
        client.msync();
        GenericTestUtils.waitFor(() -> {
          try {
            return client.getFileStatus(before).isDirectory()
                && HATestUtil.isSentToAnyOfNameNodes(client, cluster, 1);
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 10000);
        client.rollingUpgrade(RollingUpgradeAction.PREPARE);
        assertTrue(entered.await(10, TimeUnit.SECONDS));
        assertTrue(client.mkdirs(later));
        client.msync();
        assertFalse(image.hasRollbackFSImage());
        long start = System.nanoTime();
        assertTrue(client.getFileStatus(later).isDirectory());
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(millis < 8000, "Read must stay within the configured total deadline");
        assertTrue(HATestUtil.isSentToAnyOfNameNodes(client, cluster, 0, 2));
        assertFalse(image.hasRollbackFSImage(), "Read must finish before the paused save resumes");
        release.countDown();
        GenericTestUtils.waitFor(() -> {
          try {
            return client.getFileStatus(later).isDirectory()
                && HATestUtil.isSentToAnyOfNameNodes(client, cluster, 1);
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 15000);
        System.out.println("PREPARE_READ_FALLBACK asyncLogging=" + asyncLogging
            + " fallbackMillis=" + millis + " remoteWhileSavePaused=true localFailback=true");
      }
    } finally {
      release.countDown();
      qjm.shutdown();
    }
  }
}
