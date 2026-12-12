/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.io.Closeable;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/** Exercises real proxy routing, retaining normal state and failover checks. */
public class TestObserverReadLocalityRouting {
  private final ClientProtocol[] servers = {
      mock(ClientProtocol.class, withSettings().extraInterfaces(Closeable.class)),
      mock(ClientProtocol.class, withSettings().extraInterfaces(Closeable.class)),
      mock(ClientProtocol.class, withSettings().extraInterfaces(Closeable.class))};
  private ObserverReadProxyProvider<ClientProtocol> provider;
  private final AtomicLong localityClock = new AtomicLong(1000);

  private ClientProtocol client(boolean enabled) throws Exception {
    return client(enabled, false);
  }

  private ClientProtocol client(boolean enabled, boolean standbyReads) throws Exception {
    return client(enabled, standbyReads, 0);
  }

  private ClientProtocol client(boolean enabled, boolean standbyReads, long timeout)
      throws Exception {
    return client(enabled, standbyReads, timeout, 0, null);
  }

  private ClientProtocol client(boolean enabled, boolean standbyReads, long timeout,
      long failbackPeriod, Long nameserviceOverride) throws Exception {
    Configuration conf = new Configuration(false);
    String key = HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_FAILBACK_PERIOD_KEY;
    conf.setLong(key, failbackPeriod);
    if (nameserviceOverride != null) {
      conf.setLong(key + ".ns", nameserviceOverride);
    }
    conf.set(HdfsClientConfigKeys.DFS_NAMESERVICES, "ns");
    conf.set(HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns",
        "nn0,nn1,nn2");
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setLong(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY, timeout);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY + ".ns",
        standbyReads);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + ".ns", enabled);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + ".ns", "dc2");
    for (int i = 0; i < servers.length; i++) {
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns.nn" + i,
          "127.0.0.1:" + (8020 + i));
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    when(servers[2].isStandbyReadEnabled()).thenReturn(standbyReads);
    when(servers[0].getHAServiceState()).thenReturn(HAServiceState.ACTIVE);
    when(servers[1].getHAServiceState()).thenReturn(HAServiceState.OBSERVER);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.OBSERVER);
    provider = new ObserverReadProxyProvider<>(conf, URI.create("hdfs://ns"),
        ClientProtocol.class, new ClientHAProxyFactory<ClientProtocol>() {
          @Override
          public ClientProtocol createProxy(Configuration config,
              InetSocketAddress address, Class<ClientProtocol> xface,
              UserGroupInformation ugi, boolean withRetries,
              AtomicBoolean fallbackToSimpleAuth) {
            return servers[address.getPort() - 8020];
          }
        }) {
      @Override
      protected long localityTimeNow() {
        return localityClock.get();
      }
    };
    return provider.getProxy().proxy;
  }

  @Test
  public void testRecoveredLocalReplicaRevisitedOnlyAfterPeriod() throws Exception {
    ClientProtocol client = client(true, true, 0, 100, null);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    when(servers[2].getFileInfo("/file"))
        .thenThrow(new ConnectException()).thenReturn(null);
    client.getFileInfo("/file"); // local failed, remote succeeded
    localityClock.set(1099);
    client.getFileInfo("/file"); // no extra local attempt before interval
    verify(servers[2]).getFileInfo("/file");
    localityClock.set(1100);
    client.getFileInfo("/file");
    verify(servers[2], times(2)).getFileInfo("/file");
    verify(servers[1], times(2)).getFileInfo("/file");
    verify(servers[0], times(3)).msync();
  }

  @Test
  public void testDefaultDoesNotPeriodicallyResetRemote() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getFileInfo("/file"))
        .thenThrow(new ConnectException()).thenReturn(null);
    client.getFileInfo("/file");
    localityClock.set(100000);
    client.getFileInfo("/file");
    verify(servers[2]).getFileInfo("/file");
    verify(servers[1], times(2)).getFileInfo("/file");
  }

  @Test
  public void testStillFailedLocalReplicaKeepsRemoteFallbackAndRateLimit() throws Exception {
    ClientProtocol client = client(true, true, 0, 100, null);
    when(servers[2].getFileInfo("/file")).thenThrow(new ConnectException());
    client.getFileInfo("/file");
    localityClock.set(1100);
    client.getFileInfo("/file");
    localityClock.set(1101);
    client.getFileInfo("/file");
    verify(servers[2], times(2)).getFileInfo("/file");
    verify(servers[1], times(3)).getFileInfo("/file");
  }

  @Test
  public void testNameserviceCanDisableGlobalFailbackPeriod() throws Exception {
    ClientProtocol client = client(true, true, 0, 100, 0L);
    when(servers[2].getFileInfo("/file")).thenThrow(new ConnectException());
    client.getFileInfo("/file");
    localityClock.set(100000);
    client.getFileInfo("/file");
    verify(servers[2]).getFileInfo("/file");
    verify(servers[1], times(2)).getFileInfo("/file");
  }

  @Test
  public void testRejectsNegativeFailbackPeriod() {
    assertThrows(IllegalArgumentException.class,
        () -> client(true, true, 0, -1, null));
  }

  @Test
  public void testFailbackRequiresLocality() {
    assertThrows(IllegalArgumentException.class,
        () -> client(false, true, 0, 100, null));
  }

  @Test
  public void testConcurrentRecoverySharesLocalStateProbe() throws Exception {
    ClientProtocol client = client(true, true, 0, 100, null);
    when(servers[2].getFileInfo("/file"))
        .thenThrow(new ConnectException()).thenReturn(null);
    client.getFileInfo("/file");
    localityClock.set(1100);
    ExecutorService threads = Executors.newFixedThreadPool(8);
    try {
      List<Future<?>> reads = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        reads.add(threads.submit(() -> {
          client.getFileInfo("/file");
          return null;
        }));
      }
      for (Future<?> read : reads) {
        read.get(5, TimeUnit.SECONDS);
      }
      verify(servers[2], times(2)).getHAServiceState();
      verify(servers[2], times(9)).getFileInfo("/file");
      verify(servers[1]).getFileInfo("/file");
    } finally {
      threads.shutdownNow();
    }
  }

  @AfterEach
  public void closeProvider() throws Exception {
    if (provider != null) {
      provider.close();
    }
  }

  @Test
  public void testPrefersLocalObserverAndStillSyncsWithActive() throws Exception {
    client(true).getFileInfo("/file");
    verify(servers[0]).msync();
    verify(servers[2]).getFileInfo("/file");
    verify(servers[1], never()).getFileInfo("/file");
  }

  @Test
  public void testDisabledRetainsOriginalObserverOrder() throws Exception {
    client(false).getFileInfo("/file");
    verify(servers[1]).getFileInfo("/file");
    verify(servers[2], never()).getFileInfo("/file");
  }

  @Test
  public void testFailedLocalObserverFallsBackToRemote() throws Exception {
    ClientProtocol client = client(true);
    when(servers[2].getFileInfo("/file")).thenThrow(new ConnectException());
    client.getFileInfo("/file");
    verify(servers[2]).getFileInfo("/file");
    verify(servers[1]).getFileInfo("/file");
  }

  @Test
  public void testAllObserversFailedFallsBackToActive() throws Exception {
    ClientProtocol client = client(true);
    when(servers[2].getFileInfo("/file")).thenThrow(new ConnectException());
    when(servers[1].getFileInfo("/file")).thenThrow(new ConnectException());
    client.getFileInfo("/file");
    verify(servers[0]).getFileInfo("/file");
  }

  @Test
  public void testLocalStandbyIsNotTreatedAsObserver() throws Exception {
    ClientProtocol client = client(true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    client.getFileInfo("/file");
    verify(servers[2], never()).getFileInfo("/file");
    verify(servers[1]).getFileInfo("/file");
  }

  @Test
  public void testOptInLocalStandbyRead() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    client.getFileInfo("/file");
    verify(servers[0]).msync();
    verify(servers[2]).getFileInfo("/file");
    verify(servers[1], never()).getFileInfo("/file");
  }

  @Test
  public void testServerDisabledStandbyFallsBack() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    when(servers[2].getFileInfo("/file")).thenThrow(
        new org.apache.hadoop.ipc.RemoteException(
            org.apache.hadoop.ipc.StandbyException.class.getName(), "disabled"));
    client.getFileInfo("/file");
    verify(servers[1]).getFileInfo("/file");
  }

  @Test
  public void testUnadvertisedStandbyIsSkipped() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    when(servers[2].isStandbyReadEnabled()).thenReturn(false);
    client.getFileInfo("/file");
    verify(servers[2], never()).getFileInfo("/file");
    verify(servers[1]).getFileInfo("/file");
  }

  @Test
  public void testStandbyModeSynchronizesBeforeEveryRead() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    client.getFileInfo("/file");
    client.getFileInfo("/file");
    verify(servers[0], times(2)).msync();
    verify(servers[2], times(2)).getFileInfo("/file");
  }

  @Test
  public void testStandbyModeRejectsDisablingMsync() throws Exception {
    client(true, true);
    Configuration invalid = new Configuration(provider.conf);
    invalid.set(ObserverReadProxyProvider.AUTO_MSYNC_PERIOD_KEY_PREFIX + ".ns", "-1ms");
    assertThrows(IllegalArgumentException.class,
        () -> new ObserverReadProxyProvider<>(invalid, URI.create("hdfs://ns"),
            ClientProtocol.class, new ClientHAProxyFactory<>()));
  }

  @Test
  public void testLocalityDoesNotRedirectWrites() throws Exception {
    client(true).delete("/file", false);
    verify(servers[0]).delete("/file", false);
    verify(servers[1], never()).delete("/file", false);
    verify(servers[2], never()).delete("/file", false);
  }

  @Test
  public void testWriterJournalApisSkipStandbys() throws Exception {
    ClientProtocol client = client(true, true);
    for (int i = 1; i < 3; i++) {
      when(servers[i].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
      when(servers[i].isStandbyReadEnabled()).thenReturn(true);
    }
    client.getCurrentEditLogTxid();
    client.getEditsFromTxid(1);
    for (int i = 1; i < 3; i++) {
      verify(servers[i], never()).getCurrentEditLogTxid();
      verify(servers[i], never()).getEditsFromTxid(1);
    }
    verify(servers[0]).getCurrentEditLogTxid();
    verify(servers[0]).getEditsFromTxid(1);
  }

  @Test
  public void testUncoordinatedStatsSkipStandbys() throws Exception {
    ClientProtocol client = client(true, true);
    for (int i = 1; i < 3; i++) {
      when(servers[i].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
      when(servers[i].isStandbyReadEnabled()).thenReturn(true);
    }
    client.getStats();
    verify(servers[0]).getStats();
    verify(servers[1], never()).getStats();
    verify(servers[2], never()).getStats();
  }

  @Test
  public void testAtimeRetrySkipsRemainingReplicas() throws Exception {
    ClientProtocol client = client(true, true);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    when(servers[2].getBlockLocations("/file", 0, 1)).thenThrow(
        new org.apache.hadoop.ipc.RemoteException(
            org.apache.hadoop.ipc.ObserverRetryOnActiveException.class.getName(),
            "atime requires Active"));
    client.getBlockLocations("/file", 0, 1);
    verify(servers[0]).getBlockLocations("/file", 0, 1);
    verify(servers[1], never()).getBlockLocations("/file", 0, 1);
  }


  private ClientProtocol deadlineClient(long timeout) throws Exception {
    client(true, true, timeout);
    when(servers[2].getHAServiceState()).thenReturn(HAServiceState.STANDBY);
    return (ClientProtocol) org.apache.hadoop.io.retry.RetryProxy.create(
        ClientProtocol.class, provider,
        org.apache.hadoop.io.retry.RetryPolicies.TRY_ONCE_THEN_FAIL);
  }

  @Test
  public void testDeadlineSuccessAndWriteExclusion() throws Exception {
    ClientProtocol reader = deadlineClient(5000);
    reader.getFileInfo("/file");
    verify(servers[2]).getFileInfo("/file");
    org.junit.jupiter.api.Assertions.assertEquals(0, provider.getCallTimeoutMillis(
        ClientProtocol.class.getMethod("delete", String.class, boolean.class)));
    org.junit.jupiter.api.Assertions.assertEquals(0, provider.getCallTimeoutMillis(
        ClientProtocol.class.getMethod("msync")));
  }

  @Test
  public void testDeadlineIncludesRequiredMsync() throws Exception {
    ClientProtocol reader = deadlineClient(200);
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(1);
    org.mockito.Mockito.doAnswer(invocation -> {
      try {
        release.await();
      } finally {
        done.countDown();
      }
      return null;
    }).when(servers[0]).msync();
    try {
      assertThrows(java.net.SocketTimeoutException.class, () -> reader.getFileInfo("/file"));
    } finally {
      release.countDown();
    }
    org.junit.jupiter.api.Assertions.assertTrue(done.await(2,
        java.util.concurrent.TimeUnit.SECONDS));
    verify(servers[2], never()).getFileInfo("/file");
  }

  @Test
  public void testDeadlineIncludesProbeWithExistingProbeTimeoutDisabled() throws Exception {
    ClientProtocol reader = deadlineClient(200);
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    when(servers[2].getHAServiceState()).thenAnswer(invocation -> {
      release.await();
      return HAServiceState.STANDBY;
    });
    try {
      assertThrows(java.net.SocketTimeoutException.class, () -> reader.getFileInfo("/file"));
      verify(servers[2], never()).getFileInfo("/file");
      verify(servers[0], never()).getFileInfo("/file");
    } finally {
      release.countDown();
    }
  }

  @Test
  public void testDeadlineRequiresOptInAndNonnegativeDuration() {
    assertThrows(IllegalArgumentException.class, () -> client(true, false, 100));
    assertThrows(IllegalArgumentException.class, () -> client(true, true, -1));
  }

}
