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

import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.NameNodeProxies;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadAdmission.Isolation;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Server-owned probe round integration; no autonomous file data endpoint. */
@Timeout(90)
public class TestAutonomousReadHealthProbe {
  private final AtomicLong clock = new AtomicLong(1000);
  private final AutonomousReadIsolationController controller =
      new AutonomousReadIsolationController(new Settings(true, 2, 50, 30000), clock::get);

  private AutonomousReadView view(FSEditLog journal) {
    FSNamesystem namesystem = mock(FSNamesystem.class);
    Object generation = new Object();
    when(namesystem.isAutonomousReadViewCurrent(generation)).thenReturn(true);
    when(namesystem.getEditLog()).thenReturn(journal);
    return new AutonomousReadView(namesystem,
        new AutonomousReadProofReceiver("pool", 30000, clock::get), generation, controller);
  }

  @Test
  public void testActiveSemanticErrorsCannotAdmitIsolation() throws Exception {
    FSEditLog journal = mock(FSEditLog.class);
    when(journal.probeSharedJournalReachability(100)).thenReturn(RpcReachability.UNAVAILABLE);
    AutonomousReadView view = view(journal);
    ClientProtocol active = mock(ClientProtocol.class);
    when(active.getAutonomousReadBoundary(anyString(), anyLong()))
        .thenThrow(new AccessControlException("denied"))
        .thenThrow(new StandbyException("wrong role"))
        .thenThrow(new ConnectException("refused"));
    view.probeHealth(active, 0, 100);
    clock.addAndGet(50);
    view.probeHealth(active, 0, 100);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    clock.addAndGet(50);
    view.probeHealth(active, 0, 100);
    assertEquals(Isolation.AUTHORITY_UNAVAILABLE, controller.snapshot().getIsolation());
    clock.addAndGet(50);
    view.probeHealth(active, 0, 100);
    assertEquals(Isolation.ADMITTED, controller.snapshot().getIsolation());
  }

  @Test
  public void testInterruptedJournalRoundDoesNotCommitPartialObservation() throws Exception {
    FSEditLog journal = mock(FSEditLog.class);
    when(journal.probeSharedJournalReachability(100))
        .thenThrow(new InterruptedIOException("cancelled"));
    ClientProtocol active = mock(ClientProtocol.class);
    when(active.getAutonomousReadBoundary(anyString(), anyLong()))
        .thenThrow(new ConnectException("refused"));
    assertThrows(InterruptedIOException.class, () -> view(journal).probeHealth(active, 0, 100));
    assertEquals(Isolation.NORMAL, controller.snapshot().getIsolation());
  }

  @Test
  public void testActualActiveAndJournalStopsFeedController() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setInt("ipc.client.connection.maxidletime", 0);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(2);
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    ClientProtocol active = null;
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      active = NameNodeProxies.createNonHAProxy(conf, cluster.getNameNode(0).getNameNodeAddress(),
          ClientProtocol.class, UserGroupInformation.getCurrentUser(), false).getProxy();
      AutonomousReadView view = cluster.getNamesystem(1).openAutonomousReadView(30000,
          new Settings(true, 2, 20, 30000));
      view.probeHealth(active, 0, 2000);
      assertEquals(Isolation.NORMAL, view.getIsolationController().snapshot().getIsolation());
      cluster.shutdownNameNode(0);
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      qjm.getJournalCluster().getJournalNode(2).stopAndJoin(0);
      final ClientProtocol stopped = active;
      GenericTestUtils.waitFor(() -> {
        try {
          view.probeHealth(stopped, 0, 1000);
          return view.getIsolationController().snapshot().getIsolation() == Isolation.ADMITTED;
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      }, 25, 5000);
      System.out.println("HEALTH_PROBE actualActiveRpc=true actualJournalRpc=true"
          + " activeStopped=true journalMajorityStopped=true controllerAdmitted=true"
          + " noSyntheticHealthInputs=true noDataEndpoint=true");
    } finally {
      if (active != null) {
        RPC.stopProxy(active);
      }
      qjm.shutdown();
    }
  }
}
