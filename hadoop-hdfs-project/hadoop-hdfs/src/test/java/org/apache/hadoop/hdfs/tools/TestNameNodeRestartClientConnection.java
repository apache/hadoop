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
package org.apache.hadoop.hdfs.tools;

import java.io.EOFException;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.NameNodeProxiesClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider;
import org.apache.hadoop.hdfs.server.namenode.ha.HAProxyFactory;
import org.apache.hadoop.ipc.ProtocolTranslator;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Observe native pooled connections; no synthetic RPC failure or MultiDC options. */
@Timeout(120)
public class TestNameNodeRestartClientConnection {
  @TempDir
  private java.nio.file.Path directory;

  public static class ObservedFailoverProvider<T> extends ConfiguredFailoverProxyProvider<T> {
    static final AtomicInteger FAILOVERS = new AtomicInteger();

    public ObservedFailoverProvider(Configuration conf, URI uri,
        Class<T> xface, HAProxyFactory<T> factory) {
      super(conf, uri, xface, factory);
    }

    @Override
    public void performFailover(T proxy) {
      FAILOVERS.incrementAndGet();
      super.performFailover(proxy);
    }
  }

  @Test
  public void testDefaultIdleConnectionAfterRestart() throws Exception {
    observeRestart(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_DEFAULT);
  }

  @Test
  public void testLongIdleConnectionAfterRestart() throws Exception {
    observeRestart(120000);
  }

  private void observeRestart(int idleMillis) throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, idleMillis);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 10);
    assertFalse(conf.getBoolean(HdfsClientConfigKeys.Retry.POLICY_ENABLED_KEY,
        HdfsClientConfigKeys.Retry.POLICY_ENABLED_DEFAULT));
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf,
        directory.resolve("dfs").toFile()).baseDir(directory.resolve("journals").toString());
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    ClientProtocol anchorA = null;
    ClientProtocol anchorB = null;
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      cluster.transitionToActive(0);
      URI physical = cluster.getURI(0);
      InetSocketAddress address = DFSUtilClient.getNNAddress(physical);
      Configuration clients = new Configuration(cluster.getConfiguration(0));
      clients.setClass(HdfsClientConfigKeys.Failover.PROXY_PROVIDER_KEY_PREFIX + ".ns1",
          ObservedFailoverProvider.class, ConfiguredFailoverProxyProvider.class);
      String user = UserGroupInformation.getCurrentUser().getUserName();
      UserGroupInformation original = UserGroupInformation.createRemoteUser(user);
      UserGroupInformation logicalUser = UserGroupInformation.createRemoteUser(user);
      UserGroupInformation freshUser = UserGroupInformation.createRemoteUser(user);
      anchorA = NameNodeProxiesClient.createNonHAProxyWithClientProtocol(
          address, clients, original, false, null);
      anchorB = NameNodeProxiesClient.createNonHAProxyWithClientProtocol(
          address, clients, logicalUser, false, null);
      ObservedFailoverProvider.FAILOVERS.set(0);
      Object oldA;
      Socket oldSocketA;
      try (DistributedFileSystem logical = filesystem(
          URI.create("hdfs://ns1"), clients, logicalUser)) {
        try (DistributedFileSystem warm = filesystem(physical, clients, original)) {
          assertEquals(HAServiceState.ACTIVE, warm.getClient().getNamenode().getHAServiceState());
          assertEquals(RPC.getConnectionIdForProxy(anchorA),
              RPC.getConnectionIdForProxy(warm.getClient().getNamenode()));
          oldA = connection(anchorA);
          assertNotNull(oldA);
          oldSocketA = (Socket) field(oldA, "socket");
        }
        assertTrue(logical.getFileStatus(new Path("/")).isDirectory());
        Object oldB = connection(anchorB);
        assertNotNull(oldB);
        assertNotSame(oldA, oldB);
        assertEquals(0, ObservedFailoverProvider.FAILOVERS.get());
        GenericTestUtils.waitFor(() -> idle(oldA) && idle(oldB), 10, 5000);
        assertFalse(closed(oldA));
        assertFalse(closed(oldB));
        // No ClientProtocol readiness call consumes the idle socket.
        cluster.restartNameNode(0, false);
        cluster.transitionToActive(0); // Direct server-side HA transition, not a client RPC.
        assertEquals(physical, cluster.getURI(0));
        assertThrows(StandbyException.class,
            () -> cluster.getNameNode(1).getRpcServer().getFileInfo("/"));
        try (DistributedFileSystem fresh = filesystem(physical, clients, freshUser)) {
          assertEquals(HAServiceState.ACTIVE, fresh.getClient().getNamenode().getHAServiceState());
          assertTrue(fresh.getFileStatus(new Path("/")).isDirectory());
          assertSame(oldA, connection(anchorA));
          assertSame(oldB, connection(anchorB));
          assertFalse(closed(oldA));
          assertFalse(closed(oldB));
          assertFalse(oldSocketA.isClosed());
          try (DistributedFileSystem reopened = filesystem(physical, clients, original)) {
            assertEquals(RPC.getConnectionIdForProxy(anchorA),
                RPC.getConnectionIdForProxy(reopened.getClient().getNamenode()));
            IOException first = assertThrows(IOException.class,
                () -> reopened.getClient().getNamenode().getHAServiceState());
            boolean eof = hasCause(first, EOFException.class);
            assertTrue(eof, first.toString());
            assertTrue(closed(oldA));
            assertEquals(HAServiceState.ACTIVE,
                reopened.getClient().getNamenode().getHAServiceState());
            assertTrue(reopened.getFileStatus(new Path("/")).isDirectory());
            assertNotSame(oldA, connection(anchorA));
            // Direct recovery must not consume the logical client's socket.
            assertFalse(closed(oldB));
            assertTrue(logical.getFileStatus(new Path("/")).isDirectory());
            assertTrue(closed(oldB));
            assertNotSame(oldB, connection(anchorB));
            assertTrue(ObservedFailoverProvider.FAILOVERS.get() >= 2);
            System.out.println("RESTART_CONNECTION_PROOF idleMillis=" + idleMillis
                + " directSameConnection=true freshSubjectFirstSuccess=true directFirstEOF=" + eof
                + " explicitSecondDirectSuccess=true logicalSingleCallSuccess=true haFailovers="
                + ObservedFailoverProvider.FAILOVERS.get()
                + " oldIdleSocketsClosed=true noSyntheticFailure=true");
          }
        }
      }
    } finally {
      if (anchorA != null) {
        RPC.stopProxy(anchorA);
      }
      if (anchorB != null) {
        RPC.stopProxy(anchorB);
      }
      qjm.shutdown();
    }
  }

  private static DistributedFileSystem filesystem(URI uri, Configuration conf,
      UserGroupInformation user) throws Exception {
    return user.doAs((PrivilegedExceptionAction<DistributedFileSystem>)
        () -> (DistributedFileSystem) FileSystem.newInstance(uri, conf));
  }

  /** Read-only handle for checking the real connection used by another test. */
  public static final class PooledConnection {
    private final Object observed;

    private PooledConnection(Object observed) {
      this.observed = observed;
    }

    public boolean isIdle() {
      return idle(observed);
    }

    public boolean isClosed() {
      return closed(observed);
    }

    public boolean closedWithEof() {
      return hasCause((Throwable) field(observed, "closeException"), EOFException.class);
    }

    public boolean isCurrent(ClientProtocol bare) {
      return connection(bare) == observed;
    }
  }

  public static PooledConnection observeConnection(ClientProtocol bare) {
    Object observed = connection(bare);
    return observed == null ? null : new PooledConnection(observed);
  }

  private static Object connection(ClientProtocol bare) {
    Object pb = ((ProtocolTranslator) bare).getUnderlyingProxyObject();
    Object invoker = Proxy.getInvocationHandler(pb);
    Map<?, ?> connections = (Map<?, ?>) field(field(invoker, "client"), "connections");
    return connections.get(RPC.getConnectionIdForProxy(bare));
  }

  private static boolean idle(Object connection) {
    return ((Map<?, ?>) field(connection, "calls")).isEmpty()
        && ((Thread) connection).getState() == Thread.State.TIMED_WAITING;
  }

  private static boolean closed(Object connection) {
    return ((AtomicBoolean) field(connection, "shouldCloseConnection")).get();
  }

  private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
    for (Throwable current = error; current != null; current = current.getCause()) {
      if (type.isInstance(current)) {
        return true;
      }
    }
    return false;
  }

  /** Read-only observation of the native pool; never replace or close its sockets. */
  private static Object field(Object target, String name) {
    for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
      try {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
      } catch (NoSuchFieldException next) {
        continue;
      } catch (IllegalAccessException failure) {
        throw new AssertionError(failure);
      }
    }
    throw new AssertionError("Missing field " + name);
  }
}
