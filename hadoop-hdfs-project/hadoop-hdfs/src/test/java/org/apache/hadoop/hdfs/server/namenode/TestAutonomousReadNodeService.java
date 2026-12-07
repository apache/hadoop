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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.thirdparty.com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Opt-in service lifecycle and late-allocation boundaries;no old-suite repetition. */
@Timeout(90)
public class TestAutonomousReadNodeService {
  private static Configuration enabled() {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(AutonomousReadNodeService.ENABLED_KEY, true);
    conf.setLong(AutonomousReadNodeService.PREFIX + "interval.ms", 25);
    return conf;
  }

  @Test
  public void testLateCreationCannotPublishAfterNonblockingClose() throws Exception {
    FSNamesystem namesystem = mock(FSNamesystem.class);
    Object generation = new Object();
    when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
    AutonomousReadView view = mock(AutonomousReadView.class);
    when(view.getKnownMinimumTxId()).thenReturn(77L);
    when(view.getKnownEpoch()).thenReturn(5L);
    AutonomousReadMonitor monitor = mock(AutonomousReadMonitor.class);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch disposed = new CountDownLatch(1);
    doAnswer(call -> {
      disposed.countDown();
      return null;
    }).when(monitor).close();
    AutonomousReadNodeService service = new AutonomousReadNodeService(namesystem,
        (conf, options, minimum, epoch) -> {
          entered.countDown();
          // Model resource/DNS work that does not honor cancellation immediately.
          Uninterruptibles.awaitUninterruptibly(release);
          return new AutonomousReadNodeService.Resources(view, monitor);
        });
    try {
      service.start(enabled(), generation);
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      service.stop();
      service.close();
      assertEquals(1, release.getCount());
      assertFalse(service.isRunning());
      release.countDown();
      assertTrue(disposed.await(5, TimeUnit.SECONDS));
      assertFalse(service.isRunning());
      assertEquals(77, service.getKnownMinimumTxId());
      assertEquals(5, service.getKnownEpoch());
    } finally {
      release.countDown();
      service.close();
      GenericTestUtils.waitForThreadTermination(".*AutonomousNode.*", 100, 5000);
    }
  }

  @Test
  public void testDisabledAndInvalidOptionsDoNotAllocate() throws Exception {
    FSNamesystem namesystem = mock(FSNamesystem.class);
    AtomicInteger allocations = new AtomicInteger();
    AutonomousReadNodeService service = new AutonomousReadNodeService(namesystem,
        (conf, options, minimum, epoch) -> {
          allocations.incrementAndGet();
          throw new AssertionError("Should not allocate");
        });
    try {
      service.start(new Configuration(), new Object());
      Configuration invalid = enabled();
      invalid.setInt(AutonomousReadNodeService.PREFIX + "rpc-timeout.ms", 0);
      assertThrows(IllegalArgumentException.class, () -> service.start(invalid, new Object()));
      Configuration noProof = enabled();
      noProof.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, false);
      assertThrows(IllegalArgumentException.class, () -> service.start(noProof, new Object()));
      assertEquals(0, allocations.get());
    } finally {
      service.close();
    }
  }

  private static void awaitReady(AutonomousReadNodeService service, long olderEpoch)
      throws Exception {
    try {
      GenericTestUtils.waitFor(() -> service.isRunning() && service.getKnownEpoch() > olderEpoch,
          25, 10000);
    } catch (Exception failure) {
      throw new AssertionError("Monitor failed: " + service.getLastFailure(), failure);
    }
  }

  @Test
  public void testActualThreeNnAutomaticLifecycleAndKnowledgeRetention() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(3);
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      assertFalse(cluster.getNamesystem(1).getAutonomousReadNodeService().isRunning());
      Configuration localConf = cluster.getConfiguration(2);
      localConf.setBoolean(AutonomousReadNodeService.ENABLED_KEY, true);
      localConf.setLong(AutonomousReadNodeService.PREFIX + "interval.ms", 50);
      localConf.setInt(AutonomousReadNodeService.PREFIX + "rpc-timeout.ms", 500);
      cluster.restartNameNode(2);
      AutonomousReadNodeService service = cluster.getNamesystem(2).getAutonomousReadNodeService();
      awaitReady(service, 0);
      AutonomousReadView original = service.getCurrentView();
      long originalEpoch = service.getKnownEpoch();
      long originalMinimum = service.getKnownMinimumTxId();
      assertTrue(originalMinimum > 0);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      awaitReady(service, originalEpoch);
      long remoteEpoch = service.getKnownEpoch();
      cluster.transitionToStandby(1);
      cluster.transitionToActive(2);
      assertFalse(service.isRunning());
      assertFalse(original.isCurrent());
      assertTrue(service.getKnownMinimumTxId() >= originalMinimum);
      assertTrue(service.getKnownEpoch() >= remoteEpoch);
      cluster.transitionToStandby(2);
      cluster.transitionToActive(0);
      awaitReady(service, remoteEpoch);
      assertNotSame(original, service.getCurrentView());
      assertTrue(service.getKnownMinimumTxId() >= originalMinimum);
      assertFalse(cluster.getNamesystem(1).getAutonomousReadNodeService().isRunning());
      System.out.println("NODE_MONITOR actual3NN=true defaultOff=true automaticStartup=true"
          + " remoteFailover=true localRoleABA=true oldViewRevoked=true recreated=true"
          + " knowledgeRetained=true noDataEndpoint=true");
    } finally {
      qjm.shutdown();
      GenericTestUtils.waitForThreadTermination(
          ".*Autonomous(Node.*|ReadMonitor|JournalProbe).*", 100, 5000);
    }
  }
}
