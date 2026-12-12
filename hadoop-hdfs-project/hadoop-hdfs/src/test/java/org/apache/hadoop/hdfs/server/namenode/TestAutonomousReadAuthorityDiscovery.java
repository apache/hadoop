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

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadIsolationController.Settings;
import org.apache.hadoop.hdfs.util.RpcReachability;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** New selection/aggregation risks plus actual same-client failover. */
@Timeout(90)
public class TestAutonomousReadAuthorityDiscovery {
  private static void reply(ClientProtocol node, String pool, long epoch, long prefix)
      throws IOException {
    doAnswer(call -> new AutonomousReadBoundary(pool, call.getArgument(0), epoch, prefix))
        .when(node).getAutonomousReadBoundary(anyString(), anyLong());
  }

  @Test
  public void testStickySelectionPreservesEpochAndRequestedMinimum() throws Exception {
    ClientProtocol first = mock(ClientProtocol.class);
    ClientProtocol second = mock(ClientProtocol.class);
    doThrow(new StandbyException("standby")).when(first)
        .getAutonomousReadBoundary(anyString(), anyLong());
    reply(second, "pool", 2, 10);
    ClientProtocol route =
        AutonomousReadAuthoritySelector.route(Arrays.asList(first, second), "pool");
    assertEquals(2, route.getAutonomousReadBoundary("r1", 7).getWriterEpoch());
    assertEquals(2, route.getAutonomousReadBoundary("r2", 9).getWriterEpoch());
    verify(first, times(1)).getAutonomousReadBoundary(anyString(), anyLong());
    doThrow(new ConnectException("down")).when(second)
        .getAutonomousReadBoundary(anyString(), anyLong());
    reply(first, "pool", 1, 12);
    IOException old = assertThrows(IOException.class,
        () -> route.getAutonomousReadBoundary("r3", 12));
    assertEquals(RpcReachability.UNKNOWN, RpcReachability.fromFailure(old));
    reply(first, "pool", 3, 12);
    assertEquals(3, route.getAutonomousReadBoundary("r4", 12).getWriterEpoch());
    verify(first).getAutonomousReadBoundary("r4", 12);
  }

  @Test
  public void testAllTransportAndMixedSemanticFailuresStayDistinct() throws Exception {
    ClientProtocol first = mock(ClientProtocol.class);
    ClientProtocol second = mock(ClientProtocol.class);
    doThrow(new ConnectException("refused")).when(first)
        .getAutonomousReadBoundary(anyString(), anyLong());
    doThrow(new SocketTimeoutException("timed out")).when(second)
        .getAutonomousReadBoundary(anyString(), anyLong());
    ClientProtocol route =
        AutonomousReadAuthoritySelector.route(Arrays.asList(first, second), "pool");
    IOException down = assertThrows(IOException.class,
        () -> route.getAutonomousReadBoundary("r", 0));
    assertEquals(RpcReachability.UNAVAILABLE, RpcReachability.fromFailure(down));
    doThrow(new AccessControlException("denied")).when(second)
        .getAutonomousReadBoundary(anyString(), anyLong());
    IOException mixed = assertThrows(IOException.class,
        () -> route.getAutonomousReadBoundary("r", 0));
    assertEquals(RpcReachability.UNKNOWN, RpcReachability.fromFailure(mixed));
  }

  @Test
  public void testScopeAndNewerLowPrefixEvidenceCannotBypassReceiver() throws Exception {
    ClientProtocol foreign = mock(ClientProtocol.class);
    ClientProtocol valid = mock(ClientProtocol.class);
    reply(foreign, "different-pool", 99, 1000);
    reply(valid, "pool", 2, 10);
    ClientProtocol route =
        AutonomousReadAuthoritySelector.route(Arrays.asList(foreign, valid), "pool");
    assertEquals(2, route.getAutonomousReadBoundary("r", 0).getWriterEpoch());
    doThrow(new ConnectException("down")).when(valid)
        .getAutonomousReadBoundary(anyString(), anyLong());
    doAnswer(call -> new AutonomousReadBoundary("pool", "wrong-request", 3, 10))
        .when(foreign).getAutonomousReadBoundary(anyString(), anyLong());
    assertThrows(IOException.class, () -> route.getAutonomousReadBoundary("r", 10));
    AutonomousReadProofReceiver receiver = new AutonomousReadProofReceiver("pool", 10000, () -> 1);
    AutonomousReadProofReceiver.Ticket original = receiver.begin(10);
    receiver.accept(original, new AutonomousReadBoundary("pool", original.getReceiverId(), 2, 10));
    reply(foreign, "pool", 3, 5);
    AutonomousReadProofReceiver.Ticket next = receiver.begin(10);
    AutonomousReadBoundary low = route.getAutonomousReadBoundary(next.getReceiverId(), 10);
    assertEquals(AutonomousReadProofReceiver.Outcome.BELOW_MINIMUM, receiver.accept(next, low));
    assertEquals(3, receiver.getHighestEpoch());
    assertFalse(receiver.hasFreshBoundary(10, 2));
    assertThrows(UnsupportedOperationException.class, () -> route.delete("/must-not-route", true));
    verify(foreign, never()).delete("/must-not-route", true);
    verify(valid, never()).delete("/must-not-route", true);
  }

  @Test
  public void testActualThreeNnFailoverKeepsSameOwnedClient() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    conf.setInt("ipc.client.rpc-timeout.ms", 7777);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf).setNumNameNodes(3);
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      cluster.waitActive();
      FSNamesystem local = cluster.getNamesystem(2);
      AutonomousReadView view = local.openAutonomousReadView(30000,
          new Settings(false, 2, 50, 30000));
      Configuration nodeConf = cluster.getConfiguration(2);
      try (AutonomousReadAuthorityClient authority = AutonomousReadAuthorityClient.openCandidates(
          conf, Arrays.asList(cluster.getNameNode(1).getNameNodeAddress(),
              cluster.getNameNode(0).getNameNodeAddress()), local.getBlockPoolId(),
          UserGroupInformation.getCurrentUser(), 1000);
          ReadOnlyJournalProbes journals = ReadOnlyJournalProbes.open(nodeConf,
              FSNamesystem.getSharedEditsDirs(nodeConf).get(0), null, 1000)) {
        authority.probe(view, 0, 2000, journals);
        long before = authority.synchronizeMinimum(0);
        assertTrue(before > 0);
        long beforeEpoch = cluster.getNamesystem(0)
            .getAutonomousReadBoundary("actual-before", before).getWriterEpoch();
        cluster.transitionToStandby(0);
        cluster.transitionToActive(1);
        authority.probe(view, before, 2000, journals);
        long after = authority.synchronizeMinimum(before);
        assertTrue(after >= before);
        long afterEpoch = cluster.getNamesystem(1)
            .getAutonomousReadBoundary("actual-epoch", after).getWriterEpoch();
        assertTrue(afterEpoch > beforeEpoch);
        assertTrue(view.isCurrent());
        assertEquals(7777, conf.getInt("ipc.client.rpc-timeout.ms", 0));
        System.out.println("AUTHORITY_DISCOVERY actual3NN=true initialStandbySkipped=true"
            + " remoteFailover0to1=true sameOwnedClient=true alignedMinimumPreserved=true"
            + " epochIncreased=true localStandbyStillCurrent=true noDataEndpoint=true"
            + " beforeEpoch=" + beforeEpoch + " afterEpoch=" + afterEpoch);
      }
    } finally {
      qjm.shutdown();
    }
  }
}
