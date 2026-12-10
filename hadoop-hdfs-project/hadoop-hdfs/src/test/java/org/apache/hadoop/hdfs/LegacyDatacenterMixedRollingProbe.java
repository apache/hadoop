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

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.SafeModeAction;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.RollingUpgradeAction;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.tools.NNHAServiceTarget;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;

import static org.junit.jupiter.api.Assertions.*;

/** Injected outer class only; all NN/JN implementations here come from baseline. */
public final class LegacyDatacenterMixedRollingProbe {
  private LegacyDatacenterMixedRollingProbe() { }

  private static DistributedFileSystem client(URI uri, Configuration conf) throws Exception {
    return UserGroupInformation.createRemoteUser(
        UserGroupInformation.getCurrentUser().getUserName()).doAs(
            (PrivilegedExceptionAction<DistributedFileSystem>)
                () -> (DistributedFileSystem) FileSystem.newInstance(uri, conf));
  }

  private static long rollbackBoundary(MiniDFSCluster dfs) {
    File directory = dfs.getNameNode(0).getFSImage().getStorage()
        .getStorageDir(0).getCurrentDir();
    long boundary = -1;
    for (File file : directory.listFiles()) {
      if (file.getName().matches("fsimage_rollback_[0-9]+")) {
        boundary = Math.max(boundary, Long.parseLong(file.getName().substring(17)));
      }
    }
    assertTrue(boundary >= 0, directory.toString());
    return boundary;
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

  public static void main(String[] args) {
    try {
      run(args);
      System.exit(0);
    } catch (Throwable failure) {
      failure.printStackTrace();
      System.exit(1);
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private static void run(String[] args) throws Exception {
    System.setProperty("hadoop.log.dir", args[0]);
    assertEquals(-67, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    System.out.println("LEGACY_LAYOUT=" + NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    System.out.println("LEGACY_CODE="
        + NameNode.class.getProtectionDomain().getCodeSource().getLocation());
    java.nio.file.Path dir = Paths.get(args[0]);
    boolean async = Boolean.parseBoolean(args[3]);
    boolean control = args[4].startsWith("old-");
    boolean cacheControl = args[4].equals("old-cache-control");
    int currentLayout = Integer.parseInt(args[5]);
    Configuration conf = new HdfsConfiguration();
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, async);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    MiniQJMHACluster cluster = null;
    Process current = null;
    HAServiceProtocol service = null;
    try {
      cluster = new MiniQJMHACluster.Builder(conf, dir.resolve("dfs").toFile())
          .baseDir(dir.resolve("journals").toString()).build();
      MiniDFSCluster dfs = cluster.getDfsCluster();
      dfs.waitActive();
      if (!control || cacheControl) {
        // Baseline async PREPARE may checkpoint START_LOG_SEGMENT inside a
        // segment. Qualify mixed operation separately with a finalized-only
        // rollback checkpoint, and retain an unmodified old-only control.
        dfs.getConfiguration(1).setBoolean(
            DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, false);
        dfs.restartNameNode(1);
      }
      dfs.transitionToActive(0);
      Configuration nn1 = dfs.getConfiguration(1);
      URI uri0 = dfs.getURI(0);
      URI uri1 = dfs.getURI(1);
      Path before = new Path("/before-rollback-boundary");
      Path oldWrite = new Path("/old-writer-after-boundary");
      Path newWrite = new Path("/new-writer-after-boundary");
      try (DistributedFileSystem old = client(uri0, conf)) {
        assertTrue(old.mkdirs(before));
        assertTrue(old.rollingUpgrade(RollingUpgradeAction.PREPARE).isStarted());
        TestRollingUpgrade.queryForPreparation(old);
        assertTrue(dfs.getNameNode(0).getFSImage().hasRollbackFSImage());
        assertTrue(dfs.getNameNode(1).getFSImage().hasRollbackFSImage());
        assertTrue(old.mkdirs(oldWrite));
      }
      long boundary = rollbackBoundary(dfs);
      preserveImages(dir, "prepare");
      System.out.println("MIXED_HA_PREPARE async=" + async + " control=" + control
          + " rollbackImageTxid=" + boundary + " finalizedOnlyPrepare=" + (!control
              || cacheControl));
      if (cacheControl) {
        dfs.shutdownNameNode(1);
        dfs.shutdownNameNode(0);
        dfs.restartNameNode(0, true, "-rollingUpgrade", "rollback");
        dfs.transitionToActive(0);
        try (DistributedFileSystem rolled = client(uri0, conf)) {
          assertTrue(rolled.exists(before));
          assertTrue(rolled.exists(oldWrite), "Locked baseline must reproduce stale RPC cache");
        }
        preserveImages(dir, "old-cache-rollback");
        System.out.println("OLD_ASYNC_CACHE_CONTROL boundary=" + boundary
            + " postBoundaryResurrected=true onlyBaselineNnAndJn=true "
            + "currentChildNeverStarted=true");
        return;
      }
      if (control) {
        dfs.shutdownNameNode(1);
        dfs.shutdownNameNode(0);
        boolean crosses = false;
        for (int i = 0; i < 3; i++) {
          File journal = cluster.getJournalCluster().getCurrentDir(i, MiniQJMHACluster.NAMESERVICE);
          for (File file : journal.listFiles()) {
            String name = file.getName();
            if (name.matches("edits_[0-9]+-[0-9]+")) {
              String[] range = name.substring(6).split("-");
              long first = Long.parseLong(range[0]), last = Long.parseLong(range[1]);
              System.out.println("OLD_ASYNC_SEGMENT journal=" + i + " first=" + first
                  + " last=" + last + " discardStart=" + (boundary + 1));
              crosses |= first < boundary + 1 && last >= boundary + 1;
            }
          }
        }
        if (crosses) {
          Exception rejected = assertThrows(Exception.class,
              () -> dfs.restartNameNode(0, false, "-rollingUpgrade", "rollback"));
          assertTrue(rejected.toString().contains("discardSegments"), rejected.toString());
        } else {
          dfs.restartNameNode(0, true, "-rollingUpgrade", "rollback");
          dfs.transitionToActive(0);
          try (DistributedFileSystem rolled = client(uri0, conf)) {
            assertTrue(rolled.exists(before)); assertFalse(rolled.exists(oldWrite));
          }
        }
        System.out.println("OLD_ASYNC_PREPARE_CONTROL boundary=" + boundary
            + " segmentCrossesDiscard=" + crosses + " rollbackRejected=" + crosses
            + " onlyBaselineNnAndJn=true currentChildNeverStarted=true");
        return;
      }
      dfs.shutdownNameNode(1);
      nn1.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, async);
      java.nio.file.Path xml = dir.resolve("current-nn.xml");
      try (java.io.OutputStream stream = Files.newOutputStream(xml)) {
        nn1.writeXml(stream);
      }
      List<String> command = new ArrayList<>();
      command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
      command.add("-Xmx256m");
      command.add("-Dhadoop.log.dir=" + dir);
      command.add("-Djava.net.preferIPv4Stack=true");
      command.add("-cp"); command.add(args[1]); command.add(args[2]);
      command.add(xml.toString()); command.add(Long.toString(ProcessHandle.current().pid()));
      current = new ProcessBuilder(command).redirectErrorStream(true)
          .redirectOutput(dir.resolve("current-nn.log").toFile()).start();
      final Process child = current;
      GenericTestUtils.waitFor(() -> {
        try {
          if (!child.isAlive()) {
            throw new AssertionError(Files.readString(dir.resolve("current-nn.log")));
          }
          return Files.readString(dir.resolve("current-nn.log"))
              .contains("MIXED_CURRENT_READY layout=" + currentLayout + " effective=-67");
        } catch (java.io.IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 20000);
      service = new NNHAServiceTarget(nn1, MiniQJMHACluster.NAMESERVICE, "nn1")
          .getProxy(nn1, 5000);
      assertEquals(HAServiceState.STANDBY, service.getServiceStatus().getState());
      dfs.transitionToStandby(0);
      service.transitionToActive(new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER));
      assertEquals(HAServiceState.ACTIVE, service.getServiceStatus().getState());
      try (DistributedFileSystem upgraded = client(uri1, nn1)) {
        assertTrue(upgraded.exists(before)); assertTrue(upgraded.exists(oldWrite));
        assertTrue(upgraded.mkdirs(newWrite));
        upgraded.setSafeMode(SafeModeAction.ENTER);
        upgraded.saveNamespace();
        upgraded.setSafeMode(SafeModeAction.LEAVE);
      }
      preserveImages(dir, "current-checkpoint");
      System.out.println("MIXED_HA_HANDOFF async=" + async + " oldLayout=-67 currentLayout="
          + currentLayout + " effectiveLayout=-67 currentPid=" + current.pid()
          + " oldWritesVisibleOnNew=true currentWriteAndCheckpoint=true");
      service.transitionToStandby(new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER));
      dfs.transitionToActive(0);
      try (DistributedFileSystem old = client(uri0, conf)) {
        assertTrue(old.exists(before)); assertTrue(old.exists(oldWrite));
        assertTrue(old.exists(newWrite));
      }
      System.out.println("MIXED_HA_REVERSE_HANDOFF async=" + async + " newWritesVisibleOnOld=true");
      current.destroy();
      if (!current.waitFor(10, TimeUnit.SECONDS)) {
        current.destroyForcibly(); assertTrue(current.waitFor(5, TimeUnit.SECONDS));
      }
      dfs.shutdownNameNode(0);
      if (async) {
        // Unpatched baseline JNs retain discarded RPC edits in memory. This
        // positive qualifies the explicit cold-JN path, not warm async rollback.
        for (int i = 0; i < 3; i++) {
          cluster.getJournalCluster().restartJournalNode(i);
        }
        // QJM proxies use the login Subject. Isolate same-address connections
        // after a JN restart without retrying a rollback operation.
        UserGroupInformation.setLoginUser(UserGroupInformation.createRemoteUser(
            UserGroupInformation.getLoginUser().getUserName()));
        System.out.println("MIXED_HA_COLD_JOURNALS async=true allWritersStopped=true "
            + "journalsRestarted=3");
      }
      dfs.restartNameNode(0, true, "-rollingUpgrade", "rollback");
      dfs.transitionToActive(0);
      try (DistributedFileSystem rolled = client(uri0, conf)) {
        assertTrue(rolled.exists(before)); assertFalse(rolled.exists(oldWrite));
        assertFalse(rolled.exists(newWrite));
        assertTrue(rolled.mkdirs(new Path("/old-write-after-rollback")));
        assertNull(rolled.rollingUpgrade(RollingUpgradeAction.QUERY));
      }
      preserveImages(dir, "rollback");
      int journals = 0;
      for (int i = 0; i < 3; i++) {
        File journal = cluster.getJournalCluster().getCurrentDir(i, MiniQJMHACluster.NAMESERVICE);
        File[] discarded = journal.listFiles((parent,
            name) -> name.startsWith("edits_") && name.endsWith(".trash"));
        assertNotNull(discarded); assertTrue(discarded.length > 0, journal.toString());
        journals++;
      }
      dfs.restartNameNode(0);
      dfs.transitionToActive(0);
      try (DistributedFileSystem restarted = client(uri0, conf)) {
        assertTrue(restarted.exists(before));
        assertTrue(restarted.exists(new Path("/old-write-after-rollback")));
        assertFalse(restarted.exists(oldWrite)); assertFalse(restarted.exists(newWrite));
      }
      System.out.println("MIXED_HA_DONE async=" + async + " realOldNamenodesAndJournals=true"
          + " currentLayout=" + currentLayout + " effectiveLayout=-67 journalsChecked=" + journals
          + " beforeBoundaryPreserved=true postBoundaryDiscarded=true "
          + "oldWriteAfterRollbackSurvivesRestart=true");
    } finally {
      if (service != null) {
        RPC.stopProxy(service);
      }
      if (current != null && current.isAlive()) {
        current.destroyForcibly(); current.waitFor(5, TimeUnit.SECONDS);
      }
      if (cluster != null) {
        cluster.shutdown();
      }
    }
  }
}
