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

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.PrivilegedExceptionAction;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.RollingUpgradeAction;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.qjournal.server.JournalNode;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

/** Rollback must not resurrect discarded namespace edits from warm JN caches. */
public class TestDatacenterWarmJournalRollback {
  private DistributedFileSystem client(URI uri, Configuration conf) throws Exception {
    return UserGroupInformation.createRemoteUser(
        UserGroupInformation.getCurrentUser().getUserName()).doAs(
            (PrivilegedExceptionAction<DistributedFileSystem>)
                () -> (DistributedFileSystem) FileSystem.newInstance(uri, conf));
  }

  @Test
  @Timeout(120)
  public void testCurrentWarmAsyncJournalsDoNotReplayDiscardedEdits() throws Exception {
    checkRollback(true, Long.MAX_VALUE);
  }

  @Test
  @Timeout(120)
  public void testAsyncPrepareUsesFinalizedSegmentBoundary() throws Exception {
    checkRollback(false, Long.MAX_VALUE);
  }

  @Test
  @Timeout(120)
  public void testAsyncPrepareBoundaryWithSingleTxnBatches() throws Exception {
    checkRollback(false, 1);
  }

  @Test
  @Timeout(120)
  public void testAsyncPrepareDoesNotPauseNonCheckpointingStandby() throws Exception {
    java.nio.file.Path directory = Files.createTempDirectory(Paths.get("target"),
        "noncheckpointing-prepare-").toAbsolutePath();
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    MiniQJMHACluster cluster = null;
    try {
      cluster = new MiniQJMHACluster.Builder(conf, directory.resolve("dfs").toFile())
          .baseDir(directory.resolve("journals").toString()).build();
      MiniDFSCluster dfs = cluster.getDfsCluster();
      dfs.waitActive(); dfs.transitionToActive(0);
      Path path = new Path("/after-prepare-without-checkpointer");
      try (DistributedFileSystem writer = client(dfs.getURI(0), conf)) {
        assertTrue(writer.rollingUpgrade(RollingUpgradeAction.PREPARE).isStarted());
        assertTrue(writer.mkdirs(path));
      }
      org.apache.hadoop.test.GenericTestUtils.waitFor(() -> {
        org.apache.hadoop.hdfs.server.namenode.FSNamesystem ns = dfs.getNamesystem(1);
        ns.readLock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL);
        try {
          return ns.getFSDirectory().getINode(path.toString()) != null;
        } catch (java.io.IOException failure) {
          throw new RuntimeException(failure);
        } finally {
          ns.readUnlock(org.apache.hadoop.hdfs.util.RwLockMode.GLOBAL,
              "testNonCheckpointingPrepare");
        }
      }, 100, 10000);
      assertFalse(dfs.getNamesystem(1).getFSImage().hasRollbackFSImage());
      dfs.transitionToStandby(0);
      dfs.transitionToActive(1);
      try (DistributedFileSystem promoted = client(dfs.getURI(1), conf)) {
        assertTrue(promoted.exists(path));
        assertTrue(promoted.mkdirs(new Path("/new-active-without-checkpointer")));
      }
      System.out.println("ASYNC_PREPARE_NO_CHECKPOINTER tailContinues=true promotionAndWrite=true");
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
    }
  }

  private void checkRollback(boolean finalizedPrepare, long batch) throws Exception {
    java.nio.file.Path directory = Files.createTempDirectory(Paths.get("target"),
        "current-warm-rollback-").toAbsolutePath();
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    conf.setLong(org.apache.hadoop.hdfs.server.namenode.ha.EditLogTailer
        .DFS_HA_TAILEDITS_MAX_TXNS_PER_LOCK_KEY, batch);
    MiniQJMHACluster cluster = null;
    try {
      cluster = new MiniQJMHACluster.Builder(conf, directory.resolve("dfs").toFile())
          .baseDir(directory.resolve("journals").toString()).build();
      MiniDFSCluster dfs = cluster.getDfsCluster();
      dfs.waitActive();
      // PREPARE image-boundary safety is an independent gate. Exercise warm
      // async rollback with a finalized-only preparation checkpoint.
      if (finalizedPrepare) {
        dfs.getConfiguration(1).setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, false);
        dfs.restartNameNode(1);
      }
      dfs.transitionToActive(0);
      URI uri = dfs.getURI(0);
      Path retained = new Path("/retained-before-boundary");
      Path removed = new Path("/discarded-after-boundary");
      Path newWrite = new Path("/new-after-rollback");
      try (DistributedFileSystem writer = client(uri, conf)) {
        assertTrue(writer.mkdirs(retained));
        assertTrue(writer.rollingUpgrade(RollingUpgradeAction.PREPARE).isStarted());
        TestRollingUpgrade.queryForPreparation(writer);
        assertTrue(writer.mkdirs(removed));
        assertTrue(writer.exists(removed));
      }
      JournalNode[] journals = new JournalNode[3];
      for (int i = 0; i < 3; i++) {
        journals[i] = cluster.getJournalCluster().getJournalNode(i);
        assertTrue(journals[i].getConf().getBoolean(
            DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, false));
      }
      preserveImages(directory, "prepare");
      long boundary = -1;
      for (java.io.File image : dfs.getNameNode(0).getFSImage().getStorage()
          .getStorageDir(0).getCurrentDir().listFiles()) {
        if (image.getName().matches("fsimage_rollback_[0-9]+")) {
          boundary = Math.max(boundary, Long.parseLong(image.getName().substring(17)));
        }
      }
      assertTrue(boundary >= 0);
      int aligned = 0;
      for (int i = 0; i < 3; i++) {
        for (java.io.File file : cluster.getJournalCluster()
            .getCurrentDir(i, MiniQJMHACluster.NAMESERVICE).listFiles()) {
          if (file.getName().matches("edits_[0-9]+-[0-9]+")
              && Long.parseLong(file.getName().substring(file.getName().indexOf('-')
              + 1)) == boundary) {
            aligned++;
          }
        }
      }
      System.out.println("ASYNC_PREPARE_BOUNDARY finalizedPrepare=" + finalizedPrepare
          + " batch=" + batch + " rollbackTxid=" + boundary
          + " alignedJournals=" + aligned + " directory=" + directory);
      assertEquals(3, aligned, "Rollback image must end at a finalized segment boundary");
      dfs.shutdownNameNode(1);
      dfs.shutdownNameNode(0);
      dfs.restartNameNode(0, true, "-rollingUpgrade", "rollback");
      dfs.transitionToActive(0);
      try (DistributedFileSystem rolled = client(uri, conf)) {
        assertTrue(rolled.exists(retained));
        assertFalse(rolled.exists(removed),
            "Discarded edits must not return through the JN RPC cache");
        assertNull(rolled.rollingUpgrade(RollingUpgradeAction.QUERY));
        assertTrue(rolled.mkdirs(newWrite));
      }
      preserveImages(directory, "rollback");
      dfs.restartNameNode(0);
      dfs.transitionToActive(0);
      try (DistributedFileSystem restarted = client(uri, conf)) {
        assertTrue(restarted.exists(retained)); assertTrue(restarted.exists(newWrite));
        assertFalse(restarted.exists(removed));
      }
      for (int i = 0; i < 3; i++) {
        assertSame(journals[i], cluster.getJournalCluster().getJournalNode(i));
      }
      System.out.println("WARM_CURRENT_JOURNAL_ROLLBACK journals=3 noJnRestart=true asyncNn=true"
          + " discardedEditsAbsent=true beforeBoundaryPreserved=true newWriteSurvivesRestart=true"
          + " finalizedOnlyPrepare=" + finalizedPrepare + " batch=" + batch + " directory="
              + directory);
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
    }
  }

  private static void preserveImages(java.nio.file.Path directory, String stage) throws Exception {
    try (java.util.stream.Stream<java.nio.file.Path> paths = Files.walk(directory.resolve("dfs"))) {
      for (java.nio.file.Path file : (Iterable<java.nio.file.Path>) paths::iterator) {
        if (Files.isRegularFile(file) && file.getFileName().toString().startsWith("fsimage")) {
          java.nio.file.Path target = directory.resolve("evidence").resolve(stage)
              .resolve(directory.resolve("dfs").relativize(file));
          Files.createDirectories(target.getParent());
          Files.copy(file, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
      }
    }
  }
}
