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
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
  private ClientProtocol client(boolean enabled) throws Exception {
    Configuration conf = new Configuration(false);
    conf.set(HdfsClientConfigKeys.DFS_NAMESERVICES, "ns");
    conf.set(HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns",
        "nn0,nn1,nn2");
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + ".ns", enabled);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + ".ns", "dc2");
    for (int i = 0; i < servers.length; i++) {
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns.nn" + i,
          "127.0.0.1:" + (8020 + i));
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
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
        });
    return provider.getProxy().proxy;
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
  public void testLocalityDoesNotRedirectWrites() throws Exception {
    client(true).delete("/file", false);
    verify(servers[0]).delete("/file", false);
    verify(servers[1], never()).delete("/file", false);
    verify(servers[2], never()).delete("/file", false);
  }
}
