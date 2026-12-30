/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership.  The ASF
 * licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.hadoop.yarn.server.federation.store.impl;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.shared.SharedCount;
import org.apache.curator.framework.recipes.shared.VersionedValue;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.apache.hadoop.metrics2.impl.MetricsRecords;
import org.apache.hadoop.security.token.delegation.DelegationKey;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.exceptions.YarnException;
import org.apache.hadoop.yarn.security.client.RMDelegationTokenIdentifier;
import org.apache.hadoop.yarn.server.federation.store.FederationStateStore;
import org.apache.hadoop.yarn.server.federation.store.records.RouterMasterKey;
import org.apache.hadoop.yarn.server.federation.store.records.RouterMasterKeyRequest;
import org.apache.hadoop.yarn.server.federation.store.records.RouterMasterKeyResponse;
import org.apache.hadoop.yarn.server.federation.store.records.RouterStoreToken;
import org.apache.hadoop.yarn.util.Records;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.DataNode;
import org.apache.zookeeper.server.DataTree;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.util.curator.ZKCuratorManager.getNodePath;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for ZookeeperFederationStateStore.
 */
public class TestZookeeperFederationStateStore extends FederationStateStoreBaseTest {

  private static final Logger LOG =
      LoggerFactory.getLogger(TestZookeeperFederationStateStore.class);

  private static final String ZNODE_FEDERATIONSTORE =
      "/federationstore";
  private static final String ZNODE_ROUTER_RM_DT_SECRET_MANAGER_ROOT =
      "/router_rm_dt_secret_manager_root";
  private static final String ZNODE_ROUTER_RM_DELEGATION_TOKENS_ROOT_ZNODE_NAME =
      "/router_rm_delegation_tokens_root";
  private static final String ZNODE_ROUTER_RM_DT_MASTER_KEYS_ROOT_ZNODE_NAME =
      "/router_rm_dt_master_keys_root/";
  private static final String ROUTER_RM_DELEGATION_TOKEN_PREFIX = "rm_delegation_token_";
  private static final String ROUTER_RM_DELEGATION_KEY_PREFIX = "delegation_key_";

  private static final String ZNODE_DT_PREFIX = ZNODE_FEDERATIONSTORE +
      ZNODE_ROUTER_RM_DT_SECRET_MANAGER_ROOT + ZNODE_ROUTER_RM_DELEGATION_TOKENS_ROOT_ZNODE_NAME;
  private static final String ZNODE_MASTER_KEY_PREFIX = ZNODE_FEDERATIONSTORE +
      ZNODE_ROUTER_RM_DT_SECRET_MANAGER_ROOT + ZNODE_ROUTER_RM_DT_MASTER_KEYS_ROOT_ZNODE_NAME;

  /** Isolated base znode for the reserved-version counter test. */
  private static final String COUNTER_TEST_BASE_ZNODE =
      "/federationstore-counter-test";
  private static final String COUNTER_PATH = COUNTER_TEST_BASE_ZNODE +
      ZNODE_ROUTER_RM_DT_SECRET_MANAGER_ROOT + "/router_rm_dt_sequential_number";
  private static final int COUNTER_INITIAL_VALUE = 1000;

  /** Zookeeper test server. */
  private static TestingServer curatorTestingServer;
  private static CuratorFramework curatorFramework;

  @BeforeEach
  public void before() throws IOException, YarnException {
    try {
      curatorTestingServer = new TestingServer();
      curatorTestingServer.start();
      String connectString = curatorTestingServer.getConnectString();
      curatorFramework = CuratorFrameworkFactory.builder()
          .connectString(connectString)
          .retryPolicy(new RetryNTimes(100, 100))
          .build();
      curatorFramework.start();

      Configuration conf = new YarnConfiguration();
      conf.set(YarnConfiguration.FEDERATION_STATESTORE_ZK_ADDRESS, connectString);
      conf.setInt(YarnConfiguration.FEDERATION_STATESTORE_MAX_APPLICATIONS, 10);
      setConf(conf);
    } catch (Exception e) {
      LOG.error("Cannot initialize ZooKeeper store", e);
      throw new IOException(e);
    }

    super.before();
  }

  @AfterEach
  public void after() throws Exception {
    super.after();
    curatorFramework.close();
    try {
      curatorTestingServer.stop();
    } catch (IOException e) {
    }
  }

  @Override
  protected FederationStateStore createStateStore() {
    super.setConf(getConf());
    return new ZookeeperFederationStateStore();
  }

  @Test
  public void testMetricsInited() throws Exception {
    ZookeeperFederationStateStore zkStateStore = (ZookeeperFederationStateStore) createStateStore();
    zkStateStore.resetOpDurations();
    ZKFederationStateStoreOpDurations zkStateStoreOpDurations = zkStateStore.getOpDurations();
    MetricsCollectorImpl collector = new MetricsCollectorImpl();

    long anyDuration = 10;
    long start = Time.now();
    long end = start + anyDuration;

    zkStateStoreOpDurations.addAppHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addUpdateAppHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addGetAppHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addGetAppsHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addDeleteAppHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addRegisterSubClusterDuration(start, end);
    zkStateStoreOpDurations.addDeregisterSubClusterDuration(start, end);
    zkStateStoreOpDurations.addSubClusterHeartbeatDuration(start, end);
    zkStateStoreOpDurations.addGetSubClusterDuration(start, end);
    zkStateStoreOpDurations.addGetSubClustersDuration(start, end);
    zkStateStoreOpDurations.addGetPolicyConfigurationDuration(start, end);
    zkStateStoreOpDurations.addSetPolicyConfigurationDuration(start, end);
    zkStateStoreOpDurations.addGetPoliciesConfigurationsDuration(start, end);
    zkStateStoreOpDurations.addReservationHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addGetReservationHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addGetReservationsHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addDeleteReservationHomeSubClusterDuration(start, end);
    zkStateStoreOpDurations.addUpdateReservationHomeSubClusterDuration(start, end);

    zkStateStoreOpDurations.getMetrics(collector, true);
    assertEquals(1, collector.getRecords().size(), "Incorrect number of perf metrics");

    MetricsRecord record = collector.getRecords().get(0);
    MetricsRecords.assertTag(record, ZKFederationStateStoreOpDurations.RECORD_INFO.name(),
        "ZKFederationStateStoreOpDurations");

    double expectAvgTime = anyDuration;
    MetricsRecords.assertMetric(record, "AddAppHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "UpdateAppHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetAppHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetAppsHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "DeleteAppHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "RegisterSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "DeregisterSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "SubClusterHeartbeatAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetSubClustersAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetPolicyConfigurationAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "SetPolicyConfigurationAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetPoliciesConfigurationsAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "AddReservationHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetReservationHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "GetReservationsHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "DeleteReservationHomeSubClusterAvgTime",  expectAvgTime);
    MetricsRecords.assertMetric(record, "UpdateReservationHomeSubClusterAvgTime",  expectAvgTime);

    long expectOps = 1;
    MetricsRecords.assertMetric(record, "AddAppHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "UpdateAppHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetAppHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetAppsHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "DeleteAppHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "RegisterSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "DeregisterSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "SubClusterHeartbeatNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetSubClustersNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetPolicyConfigurationNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "SetPolicyConfigurationNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetPoliciesConfigurationsNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "AddReservationHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetReservationHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "GetReservationsHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "DeleteReservationHomeSubClusterNumOps",  expectOps);
    MetricsRecords.assertMetric(record, "UpdateReservationHomeSubClusterNumOps",  expectOps);
  }

  @Test
  public void testReservedVersionCounterKeepsAdvancing() throws Exception {
    // Seed the counter znode with a value a client already issued numbers
    // up to, then force its data version to ZooKeeper's reserved value
    // through the server-side data tree: a client CAS cannot reach a
    // wrapped version, and only the version is touched, so the znode keeps
    // its real mzxid/mtime.
    SharedCount seeder = new SharedCount(curatorFramework, COUNTER_PATH,
        COUNTER_INITIAL_VALUE);
    seeder.start();
    seeder.close();
    seedCounterVersion(curatorTestingServer, COUNTER_PATH, -1);
    assertEquals(-1, curatorFramework.checkExists().forPath(COUNTER_PATH)
            .getVersion(),
        "counter znode must be seeded at the reserved version");

    Configuration conf = new YarnConfiguration();
    conf.set(YarnConfiguration.FEDERATION_STATESTORE_ZK_ADDRESS,
        curatorTestingServer.getConnectString());
    conf.set(YarnConfiguration.FEDERATION_STATESTORE_ZK_PARENT_PATH,
        COUNTER_TEST_BASE_ZNODE);
    conf.setInt(
        org.apache.hadoop.security.token.delegation
            .ZKDelegationTokenSecretManager.ZK_DTSM_TOKEN_SEQNUM_BATCH_SIZE, 3);
    ZookeeperFederationStateStore store = new ZookeeperFederationStateStore();
    store.init(conf);
    try {
      Set<Integer> sequenceNumbers = new HashSet<>();
      for (int i = 0; i < 10; i++) {
        int sequenceNumber = store.incrementDelegationTokenSeqNum();
        // Sequence numbers already issued must never be reused: every
        // number is unique and stays above the seeded counter value.
        assertTrue(sequenceNumbers.add(sequenceNumber),
            "sequence number " + sequenceNumber + " was reused");
        assertTrue(sequenceNumber > COUNTER_INITIAL_VALUE,
            "sequence number " + sequenceNumber
                + " must stay above the seeded value");
      }
      assertEquals(10, sequenceNumbers.size());

      // Version-based assertions only: the znode must have moved off the
      // reserved version and kept the issued value.
      Stat stat = curatorFramework.checkExists().forPath(COUNTER_PATH);
      assertTrue(stat.getVersion() > 0,
          "counter znode must have moved off the reserved version");
      SharedCount reader =
          new SharedCount(curatorFramework, COUNTER_PATH, 0);
      reader.start();
      try {
        // 10 tokens with a batch size of 3 consume four batch reservations,
        // so the znode ends at 1000 + 4 * 3.
        assertEquals(1012, reader.getCount(),
            "counter value must have advanced past the seeded value");
      } finally {
        reader.close();
      }
    } finally {
      store.close();
    }
  }

  @Test
  public void testRecoverySkipsCounterAdvancedByAnotherClient()
      throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // A peer client (for example another federation RM recovering the
      // same znode) advances the counter while this store's cached copy is
      // stale.
      SharedCount peer = new SharedCount(curatorFramework, COUNTER_PATH, 0);
      peer.start();
      try {
        VersionedValue<Integer> current = peer.getVersionedValue();
        assertTrue(peer.trySetCount(current, current.getValue() + 5),
            "the other client must have advanced the counter");
      } finally {
        peer.close();
      }
      Stat before = curatorFramework.checkExists().forPath(COUNTER_PATH);
      int advancedValue = counterValue(COUNTER_PATH);

      // Recovery must not roll the counter back to this store's stale
      // view: the znode is no longer at the reserved version, so the
      // write-back is skipped and the other client's value is kept. The
      // version must be untouched, proving no write happened.
      recoveryMethod().invoke(store, counter(store), COUNTER_PATH);

      assertEquals(before.getVersion(),
          curatorFramework.checkExists().forPath(COUNTER_PATH).getVersion(),
          "recovery must not rewrite the znode once it left the "
              + "reserved version");
      assertEquals(advancedValue, counterValue(COUNTER_PATH),
          "the value written by the other client must be kept");
    } finally {
      store.close();
    }
  }

  @Test
  @Timeout(60)
  public void testIncrementContinuesOnceCacheLeavesReservedVersion()
      throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // The znode is fine, but this store's cached copy still says that it
      // is at the reserved version, and catches up after three looks.
      SharedCount real = counter(store);
      int before = counterValue(COUNTER_PATH);
      AtomicInteger looks = new AtomicInteger();
      VersionedValue<Integer> stale = reservedVersion(before);
      SharedCount lagging = mock(SharedCount.class);
      when(lagging.getVersionedValue()).thenAnswer(invocation ->
          looks.incrementAndGet() <= 3 ? stale : real.getVersionedValue());
      when(lagging.trySetCount(any(), anyInt())).thenAnswer(invocation ->
          real.trySetCount(invocation.getArgument(0),
              invocation.getArgument(1)));

      assertEquals(before,
          incrementMethod().invoke(store, lagging, 3, COUNTER_PATH));
      assertEquals(4, looks.get());
      assertEquals(before + 3, counterValue(COUNTER_PATH));
      verify(lagging, never()).setCount(anyInt());
    } finally {
      store.close();
    }
  }

  @Test
  @Timeout(60)
  public void testIncrementGivesUpWhenCacheStaysAtReservedVersion()
      throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // The cached copy never catches up: the increment must fail after a
      // bounded number of attempts instead of asking ZooKeeper forever.
      int before = counterValue(COUNTER_PATH);
      VersionedValue<Integer> stale = reservedVersion(before);
      SharedCount stuck = mock(SharedCount.class);
      when(stuck.getVersionedValue()).thenReturn(stale);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> incrementMethod().invoke(store, stuck, 3, COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException
              && e.getCause().getMessage().contains("recovery attempts"),
          "a counter that never leaves the reserved version must fail with "
              + "an IOException, got " + e.getCause());
      assertEquals(before, counterValue(COUNTER_PATH),
          "the counter must not have been changed");
      verify(stuck, never()).setCount(anyInt());
    } finally {
      store.close();
    }
  }

  @Test
  public void testInterruptedWaitIsNotTakenForAnIncrement() throws Exception {
    // incrementDelegationTokenSeqNum() goes on after an InterruptedException
    // and returns the next number, so the wait must not throw one.
    Method method = ZookeeperFederationStateStore.class.getDeclaredMethod(
        "waitForCachedVersion", String.class);
    method.setAccessible(true);
    Thread.currentThread().interrupt();
    try {
      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> method.invoke(null, COUNTER_PATH));
      assertTrue(e.getCause() instanceof InterruptedIOException,
          "an interrupted wait must fail with an InterruptedIOException, got "
              + e.getCause());
      assertTrue(Thread.currentThread().isInterrupted(),
          "the interrupt must be kept for the caller");
    } finally {
      // clear the flag, so that the store can still be closed
      Thread.interrupted();
    }
  }

  @Test
  public void testRecoveryRefusesCounterOfAnotherLength() throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // Curator reads the first four bytes of the data. With a fifth one
      // there is no telling which four are the counter.
      byte[] data = {0, 0, 0, 7, 9};
      curatorFramework.setData().forPath(COUNTER_PATH, data);
      seedCounterVersion(curatorTestingServer, COUNTER_PATH, -1);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(store, counter(store), COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "data that is not exactly four bytes must be refused, got "
              + e.getCause());
      assertArrayEquals(data, curatorFramework.getData().forPath(COUNTER_PATH),
          "the znode must not have been rewritten");
    } finally {
      store.close();
    }
  }

  @Test
  public void testRecoveryRefusesCorruptCounterZnode() throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // Corrupt the counter externally: data that cannot encode a counter
      // value, sitting at the reserved version. Recovery must fail loudly
      // instead of silently resetting the sequence space to 0.
      curatorFramework.setData().forPath(COUNTER_PATH, new byte[0]);
      seedCounterVersion(curatorTestingServer, COUNTER_PATH, -1);
      assertEquals(-1,
          curatorFramework.checkExists().forPath(COUNTER_PATH).getVersion(),
          "corrupt counter znode must be seeded at the reserved version");

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(store, counter(store), COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "recovery of a corrupt counter znode must fail with an "
              + "IOException, got " + e.getCause());

      // The corrupt znode must not have been rewritten to a zeroed counter.
      assertEquals(0, curatorFramework.getData().forPath(COUNTER_PATH).length,
          "corrupt counter znode must not have been rewritten");
      assertEquals(-1,
          curatorFramework.checkExists().forPath(COUNTER_PATH).getVersion(),
          "corrupt counter znode must not have been rewritten");
    } finally {
      store.close();
    }
  }

  @Test
  public void testRecoveryRefusesWrappedNegativeVersion() throws Exception {
    ZookeeperFederationStateStore store =
        new ZookeeperFederationStateStore();
    store.init(storeConf());
    try {
      // The znode version has wrapped to a negative value other than the
      // reserved one. Recovery can neither skip (the loop would spin on a
      // cached version that never changes) nor rewrite the counter, so it
      // must fail loudly and leave the znode untouched.
      int valueBefore = counterValue(COUNTER_PATH);
      seedCounterVersion(curatorTestingServer, COUNTER_PATH, -5);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(store, counter(store), COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "recovery at a wrapped negative version must fail with an "
              + "IOException, got " + e.getCause());

      assertEquals(-5,
          curatorFramework.checkExists().forPath(COUNTER_PATH).getVersion(),
          "counter znode must not have been rewritten");
      assertEquals(valueBefore, counterValue(COUNTER_PATH),
          "counter value must not have changed");
    } finally {
      store.close();
    }
  }

  private static Configuration storeConf() {
    Configuration conf = new YarnConfiguration();
    conf.set(YarnConfiguration.FEDERATION_STATESTORE_ZK_ADDRESS,
        curatorTestingServer.getConnectString());
    conf.set(YarnConfiguration.FEDERATION_STATESTORE_ZK_PARENT_PATH,
        COUNTER_TEST_BASE_ZNODE);
    conf.setInt(
        org.apache.hadoop.security.token.delegation
            .ZKDelegationTokenSecretManager.ZK_DTSM_TOKEN_SEQNUM_BATCH_SIZE, 3);
    return conf;
  }

  private static Method incrementMethod() throws Exception {
    Method method = ZookeeperFederationStateStore.class.getDeclaredMethod(
        "incrSharedCount", SharedCount.class, int.class, String.class);
    method.setAccessible(true);
    return method;
  }

  @SuppressWarnings("unchecked")
  private static VersionedValue<Integer> reservedVersion(int value) {
    VersionedValue<Integer> versionedValue = mock(VersionedValue.class);
    when(versionedValue.getVersion()).thenReturn(-1);
    when(versionedValue.getValue()).thenReturn(value);
    return versionedValue;
  }

  private static Method recoveryMethod() throws Exception {
    Method method = ZookeeperFederationStateStore.class.getDeclaredMethod(
        "recoverReservedVersion", SharedCount.class, String.class);
    method.setAccessible(true);
    return method;
  }

  private static SharedCount counter(ZookeeperFederationStateStore store)
      throws Exception {
    Field field = ZookeeperFederationStateStore.class
        .getDeclaredField("delTokSeqCounter");
    field.setAccessible(true);
    return (SharedCount) field.get(store);
  }

  private int counterValue(String path) throws Exception {
    return ByteBuffer.wrap(curatorFramework.getData().forPath(path)).getInt();
  }

  private static void seedCounterVersion(TestingServer server, String path,
      int version) throws Exception {
    DataNode node = getDataTree(server).getNode(path);
    assertNotNull(node, "counter znode must exist in the server data tree");
    node.stat.setVersion(version);
  }

  private static DataTree getDataTree(TestingServer server) throws Exception {
    Method getTestingZooKeeperServer =
        TestingServer.class.getDeclaredMethod("getTestingZooKeeperServer");
    getTestingZooKeeperServer.setAccessible(true);
    Object testingZooKeeperServer = getTestingZooKeeperServer.invoke(server);
    Method getMain = testingZooKeeperServer.getClass()
        .getDeclaredMethod("getMain");
    getMain.setAccessible(true);
    Object main = getMain.invoke(testingZooKeeperServer);
    return getZooKeeperServer(main).getZKDatabase().getDataTree();
  }

  /**
   * Curator's test server runs ZooKeeper through a different main depending
   * on the Curator and ZooKeeper versions: when ZooKeeper offers its embedded
   * server, newer Curator releases use an adapter exposing the server's
   * connection factory; otherwise the standalone main exposes the server.
   */
  private static ZooKeeperServer getZooKeeperServer(Object main)
      throws Exception {
    try {
      Method getServerCnxnFactory =
          main.getClass().getMethod("getServerCnxnFactory");
      ServerCnxnFactory factory =
          (ServerCnxnFactory) getServerCnxnFactory.invoke(main);
      return factory.getZooKeeperServer();
    } catch (NoSuchMethodException e) {
      Method getZkServer = main.getClass().getDeclaredMethod("getZkServer");
      getZkServer.setAccessible(true);
      return (ZooKeeperServer) getZkServer.invoke(main);
    }
  }

  private RouterStoreToken getStoreTokenFromZK(String nodePath)
      throws YarnException {
    try {
      byte[] data = curatorFramework.getData().forPath(nodePath);
      if ((data == null) || (data.length == 0)) {
        return null;
      }
      ByteArrayInputStream bin = new ByteArrayInputStream(data);
      DataInputStream din = new DataInputStream(bin);
      RouterStoreToken storeToken = Records.newRecord(RouterStoreToken.class);
      storeToken.readFields(din);
      return storeToken;
    } catch (Exception e) {
      throw new YarnException(e);
    }
  }

  private RouterMasterKey getRouterMasterKeyFromZK(String nodePath) throws YarnException {
    try {
      byte[] data = curatorFramework.getData().forPath(nodePath);
      ByteArrayInputStream bin = new ByteArrayInputStream(data);
      DataInputStream din = new DataInputStream(bin);
      DelegationKey zkDT = new DelegationKey();
      zkDT.readFields(din);
      RouterMasterKey zkRouterMasterKey = RouterMasterKey.newInstance(
          zkDT.getKeyId(), ByteBuffer.wrap(zkDT.getEncodedKey()), zkDT.getExpiryDate());
      return zkRouterMasterKey;
    } catch (Exception e) {
      throw new YarnException(e);
    }
  }

  private boolean isExists(String path) throws YarnException {
    try {
      return (curatorFramework.checkExists().forPath(path) != null);
    } catch (Exception e) {
      throw new YarnException(e);
    }
  }

  protected void checkRouterMasterKey(DelegationKey delegationKey,
      RouterMasterKey routerMasterKey) throws YarnException, IOException {
    // Check for MasterKey stored in ZK
    RouterMasterKeyRequest routerMasterKeyRequest =
        RouterMasterKeyRequest.newInstance(routerMasterKey);

    // Get Data From zk.
    String nodeName = ROUTER_RM_DELEGATION_KEY_PREFIX + delegationKey.getKeyId();
    String nodePath = ZNODE_MASTER_KEY_PREFIX + nodeName;
    RouterMasterKey zkRouterMasterKey = getRouterMasterKeyFromZK(nodePath);

    // Call the getMasterKeyByDelegationKey interface to get the returned result.
    // The zk data should be consistent with the returned data.
    RouterMasterKeyResponse response = getStateStore().
        getMasterKeyByDelegationKey(routerMasterKeyRequest);
    assertNotNull(response);
    RouterMasterKey respRouterMasterKey = response.getRouterMasterKey();
    assertEquals(routerMasterKey, respRouterMasterKey);
    assertEquals(routerMasterKey, zkRouterMasterKey);
    assertEquals(zkRouterMasterKey, respRouterMasterKey);
  }

  protected void checkRouterStoreToken(RMDelegationTokenIdentifier identifier,
      RouterStoreToken token) throws YarnException, IOException {
    // Get delegationToken Path
    String nodeName = ROUTER_RM_DELEGATION_TOKEN_PREFIX + identifier.getSequenceNumber();
    String nodePath = getNodePath(ZNODE_DT_PREFIX, nodeName);

    // Check if the path exists, we expect the result to exist.
    assertTrue(isExists(nodePath));

    // Check whether the token (paramStoreToken)
    // We generated is consistent with the data stored in zk.
    // We expect data to be consistent.
    RouterStoreToken zkRouterStoreToken = getStoreTokenFromZK(nodePath);
    assertNotNull(zkRouterStoreToken);
    assertEquals(token, zkRouterStoreToken);
  }
}