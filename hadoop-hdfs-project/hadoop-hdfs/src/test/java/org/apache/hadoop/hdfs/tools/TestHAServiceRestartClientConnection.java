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
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.ipc.ProtocolTranslator;
import org.apache.hadoop.ipc.RPC;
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

/** Native HA promotion-channel observation, without a ZKFC or MultiDC changes. */
@Timeout(120)
public class TestHAServiceRestartClientConnection {
  @TempDir
  private java.nio.file.Path directory;

  @Test
  public void testDefaultIdlePromotionConnectionAfterRestart() throws Exception {
    observePromotion(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_DEFAULT);
  }

  @Test
  public void testLongIdlePromotionConnectionAfterRestart() throws Exception {
    observePromotion(120000);
  }

  private void observePromotion(int idleMillis) throws Exception {
    Configuration conf = new HdfsConfiguration();
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECTION_MAXIDLETIME_KEY, idleMillis);
    MiniQJMHACluster.Builder builder = new MiniQJMHACluster.Builder(conf,
        directory.resolve("dfs").toFile()).baseDir(directory.resolve("journals").toString());
    builder.getDfsBuilder().numDataNodes(0);
    MiniQJMHACluster qjm = builder.build();
    HAServiceProtocol warm = null;
    HAServiceProtocol promotion = null;
    HAServiceProtocol monitor = null;
    try {
      MiniDFSCluster cluster = qjm.getDfsCluster();
      Configuration settings = cluster.getConfiguration(0);
      String id = settings.get(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY);
      NNHAServiceTarget target = new NNHAServiceTarget(settings, "ns1", id);
      assertEquals(cluster.getNameNode(0).getServiceRpcAddress(), target.getAddress());
      UserGroupInformation subject = UserGroupInformation.createRemoteUser(
          UserGroupInformation.getCurrentUser().getUserName());
      warm = subject.doAs((PrivilegedExceptionAction<HAServiceProtocol>)
          () -> target.getProxy(settings, 15000));
      assertEquals(HAServiceState.STANDBY, warm.getServiceStatus().getState());
      Object old = connection(warm);
      assertNotNull(old);
      GenericTestUtils.waitFor(() -> idle(old), 10, 5000);
      assertFalse(closed(old));
      cluster.restartNameNode(0, false);
      assertEquals(target.getAddress(), cluster.getNameNode(0).getServiceRpcAddress());
      assertEquals(HAServiceState.STANDBY,
          cluster.getNameNode(0).getRpcServer().getServiceStatus().getState());
      // Health readiness uses a different timeout/ConnectionId, just as it can in ZKFC.
      monitor = subject.doAs((PrivilegedExceptionAction<HAServiceProtocol>)
          () -> target.getHealthMonitorProxy(settings, 1500));
      assertEquals(HAServiceState.STANDBY, monitor.getServiceStatus().getState());
      monitor.monitorHealth();
      Object healthyConnection = connection(monitor);
      assertNotNull(healthyConnection);
      assertNotSame(healthyConnection, old);
      assertFalse(RPC.getConnectionIdForProxy(monitor).equals(
          RPC.getConnectionIdForProxy(warm)));
      promotion = subject.doAs((PrivilegedExceptionAction<HAServiceProtocol>)
          () -> target.getProxy(settings, 15000));
      assertEquals(RPC.getConnectionIdForProxy(warm), RPC.getConnectionIdForProxy(promotion));
      assertSame(old, connection(promotion));
      assertFalse(closed(old));
      HAServiceProtocol call = promotion;
      StateChangeRequestInfo request = new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER);
      IOException first = assertThrows(IOException.class, () -> call.transitionToActive(request));
      assertTrue(hasEof(first), first.toString());
      assertTrue(closed(old));
      assertTrue(hasEof((Throwable) field(old, "closeException")));
      // Direct server role check does not consume or retry the promotion RPC.
      assertEquals(HAServiceState.STANDBY,
          cluster.getNameNode(0).getRpcServer().getServiceStatus().getState());
      // An explicit second invocation is a diagnostic control, not a retry fix.
      call.transitionToActive(request);
      assertNotSame(old, connection(call));
      assertEquals(HAServiceState.ACTIVE,
          cluster.getNameNode(0).getRpcServer().getServiceStatus().getState());
      assertEquals(HAServiceState.STANDBY,
          cluster.getNameNode(1).getRpcServer().getServiceStatus().getState());
      assertSame(healthyConnection, connection(monitor));
      assertFalse(closed(healthyConnection));
      System.out.println("HA_PROMOTION_RESTART_PROOF idleMillis=" + idleMillis
          + " sameSubjectAndEndpoint=true newProxyReusesOldConnection=true"
          + " healthySeparateMonitor=true firstTransitionEOF=true"
          + " roleAfterFirst=STANDBY explicitSecond=ACTIVE peer=STANDBY"
          + " oldConnectionClosedWithEOF=true noSyntheticFailure=true");
    } finally {
      if (promotion != null) {
        RPC.stopProxy(promotion);
      }
      if (monitor != null) {
        RPC.stopProxy(monitor);
      }
      if (warm != null) {
        RPC.stopProxy(warm);
      }
      qjm.shutdown();
    }
  }

  private static Object connection(HAServiceProtocol proxy) {
    Object pb = ((ProtocolTranslator) proxy).getUnderlyingProxyObject();
    Object invoker = Proxy.getInvocationHandler(pb);
    Map<?, ?> connections = (Map<?, ?>) field(field(invoker, "client"), "connections");
    return connections.get(RPC.getConnectionIdForProxy(proxy));
  }

  private static boolean idle(Object connection) {
    return ((Map<?, ?>) field(connection, "calls")).isEmpty()
        && ((Thread) connection).getState() == Thread.State.TIMED_WAITING;
  }

  private static boolean closed(Object connection) {
    return ((AtomicBoolean) field(connection, "shouldCloseConnection")).get();
  }

  private static boolean hasEof(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof EOFException) {
        return true;
      }
    }
    return false;
  }

  /** Observe native fields without mutating the client, connection or socket. */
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
