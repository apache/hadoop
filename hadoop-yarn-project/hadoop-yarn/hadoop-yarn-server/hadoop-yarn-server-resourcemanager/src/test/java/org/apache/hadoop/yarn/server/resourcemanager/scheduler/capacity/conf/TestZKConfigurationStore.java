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

package org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.conf;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.service.Service;
import org.apache.hadoop.util.curator.ZKCuratorManager;
import org.apache.hadoop.yarn.conf.HAUtil;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.server.records.Version;
import org.apache.hadoop.yarn.server.records.impl.pb.VersionPBImpl;
import org.apache.hadoop.yarn.server.resourcemanager.MockRM;
import org.apache.hadoop.yarn.server.resourcemanager.RMContext;
import org.apache.hadoop.yarn.server.resourcemanager.ResourceManager;
import org.apache.hadoop.yarn.server.resourcemanager.recovery.ZKRMStateStore;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.MutableConfScheduler;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.MutableConfigurationProvider;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.CapacityScheduler;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.conf.YarnConfigurationStore.LogMutation;
import org.apache.hadoop.yarn.webapp.dao.QueueConfigInfo;
import org.apache.hadoop.yarn.webapp.dao.SchedConfUpdateInfo;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Tests {@link ZKConfigurationStore}.
 */
public class TestZKConfigurationStore extends
    PersistentConfigurationStoreBaseTest {
  public static final Logger LOG =
      LoggerFactory.getLogger(TestZKConfigurationStore.class);

  private static final int ZK_TIMEOUT_MS = 10000;
  private static final String DESERIALIZATION_VULNERABILITY_FILEPATH =
      "/tmp/ZK_DESERIALIZATION_VULNERABILITY";

  private TestingServer curatorTestingServer;
  private CuratorFramework curatorFramework;
  private ResourceManager rm;

  public static TestingServer setupCuratorServer() throws Exception {
    TestingServer curatorTestingServer = new TestingServer();
    curatorTestingServer.start();
    return curatorTestingServer;
  }

  public static CuratorFramework setupCuratorFramework(
      TestingServer curatorTestingServer) throws Exception {
    CuratorFramework curatorFramework = CuratorFrameworkFactory.builder()
        .connectString(curatorTestingServer.getConnectString())
        .retryPolicy(new RetryNTimes(100, 100))
        .build();
    curatorFramework.start();
    return curatorFramework;
  }

  @BeforeEach
  @Override
  public void setUp() throws Exception {
    super.setUp();
    curatorTestingServer = setupCuratorServer();
    curatorFramework = setupCuratorFramework(curatorTestingServer);

    conf.set(YarnConfiguration.RM_ZK_ADDRESS,
        curatorTestingServer.getConnectString());
    rm = new MockRM(conf);
    rm.start();
    rmContext = rm.getRMContext();
  }

  @AfterEach
  public void cleanup() throws IOException {
    rm.stop();
    curatorFramework.close();
    curatorTestingServer.stop();
  }

  @Test
  public void testIncompatibleVersion() throws Exception {
    assertThrows(YarnConfStoreVersionIncompatibleException.class, () -> {
      confStore.initialize(conf, schedConf, rmContext);

      Version otherVersion = Version.newInstance(1, 1);
      String zkVersionPath = getZkPath("VERSION");
      byte[] versionData =
          ((VersionPBImpl) otherVersion).getProto().toByteArray();
      ((ZKConfigurationStore) confStore).safeCreateZkData(zkVersionPath,
          versionData);

      assertEquals(otherVersion, confStore.getConfStoreVersion(),
          "The configuration store should have stored the new version.");
      confStore.checkVersion();
    });
  }

  @Test
  public void testFormatConfiguration() throws Exception {
    schedConf.set("key", "val");
    confStore.initialize(conf, schedConf, rmContext);
    assertEquals("val", confStore.retrieve().get("key"));
    confStore.format();
    assertNull(confStore.retrieve());
  }

  @Test
  public void testGetConfigurationVersionOnSerializedNullData()
      throws Exception {
    assertThrows(IllegalStateException.class, () -> {
      confStore.initialize(conf, schedConf, rmContext);
      String confVersionPath = getZkPath("CONF_VERSION");
      ((ZKConfigurationStore) confStore).setZkData(confVersionPath, null);
      confStore.getConfigVersion();
    });
  }

  /**
   * The correct behavior of logMutation should be, that even though an
   * Exception is thrown during serialization, the log data must not be
   * overridden.
   *
   * @throws Exception
   */
  @Test
  public void testLogMutationAfterSerializationError() throws Exception {
    assertThrows(ClassCastException.class, () -> {
      byte[] data = null;
      String logs = "NOT_LINKED_LIST";
      confStore.initialize(conf, schedConf, rmContext);

      try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
           ObjectOutputStream oos = new ObjectOutputStream(baos)) {
        oos.writeObject(logs);
        oos.flush();
        baos.flush();
        data = baos.toByteArray();
      }

      String logsPath = getZkPath("LOGS");
      ((ZKConfigurationStore) confStore).setZkData(logsPath, data);

      Map<String, String> update = new HashMap<>();
      update.put("valid_key", "valid_value");

      confStore.logMutation(new LogMutation(update, TEST_USER));

      assertEquals(data, ((ZKConfigurationStore) confStore).getZkData(logsPath));
    });
  }

  @Test
  public void testDisableAuditLogs() throws Exception {
    conf.setLong(YarnConfiguration.RM_SCHEDCONF_MAX_LOGS, 0);
    confStore.initialize(conf, schedConf, rmContext);
    String logsPath = getZkPath("LOGS");
    byte[] data = null;
    ((ZKConfigurationStore) confStore).setZkData(logsPath, data);

    prepareLogMutation("key1", "val1");

    data = ((ZKConfigurationStore) confStore).getZkData(logsPath);
    assertEquals(0, data.length, "Failed to Disable Audit Logs");
  }

  @Test
  public void testZkData() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("key", "val");
    confStore.initialize(conf, schedConf, rmContext);
    String confStorePath = getZkPath("CONF_STORE");
    byte[] data = ((ZKConfigurationStore) confStore).getZkData(confStorePath);
    assertTrue(data.length > 0, "ConfStore data expected to be not null.");
  }

  @Test
  public void testEmptyZkData() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("key", "val");
    confStore.initialize(conf, schedConf, rmContext);
    confStore.format();
    String confStorePath = getZkPath("CONF_STORE");
    byte[] data = ((ZKConfigurationStore) confStore).getZkData(confStorePath);
    assertEquals(0, data.length, "ConfStore data expected to be empty.");
  }

  public Configuration createRMHAConf(String rmIds, String rmId,
      int adminPort) {
    Configuration conf = new YarnConfiguration();
    this.conf.setClass(YarnConfiguration.RM_SCHEDULER,
        CapacityScheduler.class, CapacityScheduler.class);
    conf.setBoolean(YarnConfiguration.RM_HA_ENABLED, true);
    conf.set(YarnConfiguration.RM_HA_IDS, rmIds);
    conf.setBoolean(YarnConfiguration.RECOVERY_ENABLED, true);
    conf.set(YarnConfiguration.SCHEDULER_CONFIGURATION_STORE_CLASS,
        YarnConfiguration.ZK_CONFIGURATION_STORE);
    conf.set(YarnConfiguration.RM_STORE, ZKRMStateStore.class.getName());
    conf.set(YarnConfiguration.RM_ZK_ADDRESS,
        curatorTestingServer.getConnectString());
    conf.set(YarnConfiguration.RM_HA_ID, rmId);
    conf.set(YarnConfiguration.RM_WEBAPP_ADDRESS, "localhost:0");
    conf.setBoolean(YarnConfiguration.AUTO_FAILOVER_ENABLED, false);
    for (String rpcAddress :
        YarnConfiguration.getServiceAddressConfKeys(conf)) {
      for (String id : HAUtil.getRMHAIds(conf)) {
        conf.set(HAUtil.addSuffix(rpcAddress, id), "localhost:0");
      }
    }
    conf.set(HAUtil.addSuffix(YarnConfiguration.RM_ADMIN_ADDRESS, rmId),
        "localhost:" + adminPort);
    return conf;
  }

  /**
   * When failing over, new active RM should read from current state of store,
   * including any updates when the new active RM was in standby.
   * @throws Exception
   */
  @Test
  public void testFailoverReadsFromUpdatedStore() throws Exception {
    HAServiceProtocol.StateChangeRequestInfo req =
        new HAServiceProtocol.StateChangeRequestInfo(
        HAServiceProtocol.RequestSource.REQUEST_BY_USER);

    Configuration conf1 = createRMHAConf("rm1,rm2", "rm1", 1234);
    ResourceManager rm1 = new MockRM(conf1);
    rm1.start();
    rm1.getRMContext().getRMAdminService().transitionToActive(req);
    assertEquals(Service.STATE.STARTED, rm1.getServiceState(),
        "RM with ZKStore didn't start");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm1.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");
    assertNull(((MutableConfScheduler) rm1.getResourceScheduler())
        .getConfiguration().get("key"));

    Configuration conf2 = createRMHAConf("rm1,rm2", "rm2", 5678);
    ResourceManager rm2 = new MockRM(conf2);
    rm2.start();
    assertEquals(HAServiceProtocol.HAServiceState.STANDBY,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Standby");

    // Update configuration on RM1
    SchedConfUpdateInfo schedConfUpdateInfo = new SchedConfUpdateInfo();
    schedConfUpdateInfo.getGlobalParams().put("key", "val");
    MutableConfigurationProvider confProvider = ((MutableConfScheduler)
        rm1.getResourceScheduler()).getMutableConfProvider();
    UserGroupInformation user = UserGroupInformation
        .createUserForTesting(TEST_USER, new String[0]);
    LogMutation log = confProvider.logAndApplyMutation(user,
        schedConfUpdateInfo);
    rm1.getResourceScheduler().reinitialize(conf1, rm1.getRMContext());
    assertEquals("val", ((MutableConfScheduler) rm1.getResourceScheduler())
        .getConfiguration().get("key"));
    confProvider.confirmPendingMutation(log, true);
    assertEquals("val", ((MutableCSConfigurationProvider) confProvider)
        .getConfStore().retrieve().get("key"));
    // Next update is not persisted, it should not be recovered
    schedConfUpdateInfo.getGlobalParams().put("key", "badVal");
    log = confProvider.logAndApplyMutation(user, schedConfUpdateInfo);

    // Start RM2 and verifies it starts with updated configuration
    rm2.getRMContext().getRMAdminService().transitionToActive(req);
    assertEquals(Service.STATE.STARTED, rm2.getServiceState(),
        "RM with ZKStore didn't start");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");

    for (int i = 0; i < ZK_TIMEOUT_MS / 50; i++) {
      if (HAServiceProtocol.HAServiceState.ACTIVE ==
          rm1.getRMContext().getRMAdminService().getServiceStatus()
              .getState()) {
        Thread.sleep(100);
      }
    }
    assertEquals(HAServiceProtocol.HAServiceState.STANDBY,
        rm1.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should have been fenced");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");

    assertEquals("val", ((MutableCSConfigurationProvider) (
        (CapacityScheduler) rm2.getResourceScheduler())
        .getMutableConfProvider()).getConfStore().retrieve().get("key"));
    assertEquals("val", ((MutableConfScheduler) rm2.getResourceScheduler())
        .getConfiguration().get("key"));
    // Transition to standby will set RM's HA status and then reinitialize in
    // a separate thread. Despite asserting for STANDBY state, it's
    // possible for reinitialization to be unfinished. Wait here for it to
    // finish, otherwise closing rm1 will close zkManager and the unfinished
    // reinitialization will throw an exception.
    Thread.sleep(10000);
    rm1.close();
    rm2.close();
  }

  /**
   * When failing over, if RM1 stopped and removed a queue that RM2 has in
   * memory, failing over to RM2 should not throw an exception.
   * @throws Exception
   */
  @Test
  public void testFailoverAfterRemoveQueue() throws Exception {
    HAServiceProtocol.StateChangeRequestInfo req =
        new HAServiceProtocol.StateChangeRequestInfo(
            HAServiceProtocol.RequestSource.REQUEST_BY_USER);

    Configuration conf1 = createRMHAConf("rm1,rm2", "rm1", 1234);
    ResourceManager rm1 = new MockRM(conf1);
    rm1.start();
    rm1.getRMContext().getRMAdminService().transitionToActive(req);
    assertEquals(Service.STATE.STARTED, rm1.getServiceState(),
        "RM with ZKStore didn't start");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm1.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");

    Configuration conf2 = createRMHAConf("rm1,rm2", "rm2", 5678);
    ResourceManager rm2 = new MockRM(conf2);
    rm2.start();
    assertEquals(HAServiceProtocol.HAServiceState.STANDBY,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Standby");

    UserGroupInformation user = UserGroupInformation
        .createUserForTesting(TEST_USER, new String[0]);
    MutableConfigurationProvider confProvider = ((MutableConfScheduler)
        rm1.getResourceScheduler()).getMutableConfProvider();
    // Add root.a
    SchedConfUpdateInfo schedConfUpdateInfo = new SchedConfUpdateInfo();
    Map<String, String> addParams = new HashMap<>();
    addParams.put("capacity", "100");
    QueueConfigInfo addInfo = new QueueConfigInfo("root.a", addParams);
    schedConfUpdateInfo.getAddQueueInfo().add(addInfo);
    // Stop root.default
    Map<String, String> stopParams = new HashMap<>();
    stopParams.put("state", "STOPPED");
    stopParams.put("capacity", "0");
    QueueConfigInfo stopInfo = new QueueConfigInfo("root.default", stopParams);
    schedConfUpdateInfo.getUpdateQueueInfo().add(stopInfo);
    LogMutation log = confProvider.logAndApplyMutation(user,
        schedConfUpdateInfo);
    rm1.getResourceScheduler().reinitialize(conf1, rm1.getRMContext());
    confProvider.confirmPendingMutation(log, true);
    assertTrue(Arrays.asList(((MutableConfScheduler) rm1.getResourceScheduler())
        .getConfiguration().get("yarn.scheduler.capacity.root.queues").split
            (",")).contains("a"));

    // Remove root.default
    schedConfUpdateInfo.getUpdateQueueInfo().clear();
    schedConfUpdateInfo.getAddQueueInfo().clear();
    schedConfUpdateInfo.getRemoveQueueInfo().add("root.default");
    log =  confProvider.logAndApplyMutation(user, schedConfUpdateInfo);
    rm1.getResourceScheduler().reinitialize(conf1, rm1.getRMContext());
    confProvider.confirmPendingMutation(log, true);
    assertEquals("a", ((MutableConfScheduler) rm1.getResourceScheduler())
        .getConfiguration().get("yarn.scheduler.capacity.root.queues"));

    // Start RM2 and verifies it starts with updated configuration
    rm2.getRMContext().getRMAdminService().transitionToActive(req);
    assertEquals(Service.STATE.STARTED, rm2.getServiceState(),
        "RM with ZKStore didn't start");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");

    for (int i = 0; i < ZK_TIMEOUT_MS / 50; i++) {
      if (HAServiceProtocol.HAServiceState.ACTIVE ==
          rm1.getRMContext().getRMAdminService().getServiceStatus()
              .getState()) {
        Thread.sleep(100);
      }
    }
    assertEquals(HAServiceProtocol.HAServiceState.STANDBY,
        rm1.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should have been fenced");
    assertEquals(HAServiceProtocol.HAServiceState.ACTIVE,
        rm2.getRMContext().getRMAdminService().getServiceStatus().getState(),
        "RM should be Active");

    assertEquals("a", ((MutableCSConfigurationProvider) (
        (CapacityScheduler) rm2.getResourceScheduler())
        .getMutableConfProvider()).getConfStore().retrieve()
        .get("yarn.scheduler.capacity.root.queues"));
    assertEquals("a", ((MutableConfScheduler) rm2.getResourceScheduler())
        .getConfiguration().get("yarn.scheduler.capacity.root.queues"));
    // Transition to standby will set RM's HA status and then reinitialize in
    // a separate thread. Despite asserting for STANDBY state, it's
    // possible for reinitialization to be unfinished. Wait here for it to
    // finish, otherwise closing rm1 will close zkManager and the unfinished
    // reinitialization will throw an exception.
    Thread.sleep(10000);
    rm1.close();
    rm2.close();
  }

  @Test
  @Timeout(value = 3)
  @SuppressWarnings("checkstyle:linelength")
  public void testDeserializationIsNotVulnerable() throws Exception {
    confStore.initialize(conf, schedConf, rmContext);
    String confStorePath = getZkPath("CONF_STORE");

    File flagFile = new File(DESERIALIZATION_VULNERABILITY_FILEPATH);
    if (flagFile.exists()) {
      assertTrue(flagFile.delete());
    }

    // Generated using ysoserial (https://github.com/frohoff/ysoserial)
    // java -jar ysoserial.jar CommonsBeanutils1 'touch /tmp/ZK_DESERIALIZATION_VULNERABILITY' | base64
    ((ZKConfigurationStore) confStore).setZkData(confStorePath, Base64.getDecoder().decode("rO0ABXNyABdqYXZhLnV0aWwuUHJpb3JpdHlRdWV1ZZTaMLT7P4KxAwACSQAEc2l6ZUwACmNvbXBhcmF0b3J0ABZMamF2YS91dGlsL0NvbXBhcmF0b3I7eHAAAAACc3IAK29yZy5hcGFjaGUuY29tbW9ucy5iZWFudXRpbHMuQmVhbkNvbXBhcmF0b3LjoYjqcyKkSAIAAkwACmNvbXBhcmF0b3JxAH4AAUwACHByb3BlcnR5dAASTGphdmEvbGFuZy9TdHJpbmc7eHBzcgA/b3JnLmFwYWNoZS5jb21tb25zLmNvbGxlY3Rpb25zLmNvbXBhcmF0b3JzLkNvbXBhcmFibGVDb21wYXJhdG9y+/SZJbhusTcCAAB4cHQAEG91dHB1dFByb3BlcnRpZXN3BAAAAANzcgA6Y29tLnN1bi5vcmcuYXBhY2hlLnhhbGFuLmludGVybmFsLnhzbHRjLnRyYXguVGVtcGxhdGVzSW1wbAlXT8FurKszAwAGSQANX2luZGVudE51bWJlckkADl90cmFuc2xldEluZGV4WwAKX2J5dGVjb2Rlc3QAA1tbQlsABl9jbGFzc3QAEltMamF2YS9sYW5nL0NsYXNzO0wABV9uYW1lcQB+AARMABFfb3V0cHV0UHJvcGVydGllc3QAFkxqYXZhL3V0aWwvUHJvcGVydGllczt4cAAAAAD/////dXIAA1tbQkv9GRVnZ9s3AgAAeHAAAAACdXIAAltCrPMX+AYIVOACAAB4cAAABsHK/rq+AAAAMgA5CgADACIHADcHACUHACYBABBzZXJpYWxWZXJzaW9uVUlEAQABSgEADUNvbnN0YW50VmFsdWUFrSCT85Hd7z4BAAY8aW5pdD4BAAMoKVYBAARDb2RlAQAPTGluZU51bWJlclRhYmxlAQASTG9jYWxWYXJpYWJsZVRhYmxlAQAEdGhpcwEAE1N0dWJUcmFuc2xldFBheWxvYWQBAAxJbm5lckNsYXNzZXMBADVMeXNvc2VyaWFsL3BheWxvYWRzL3V0aWwvR2FkZ2V0cyRTdHViVHJhbnNsZXRQYXlsb2FkOwEACXRyYW5zZm9ybQEAcihMY29tL3N1bi9vcmcvYXBhY2hlL3hhbGFuL2ludGVybmFsL3hzbHRjL0RPTTtbTGNvbS9zdW4vb3JnL2FwYWNoZS94bWwvaW50ZXJuYWwvc2VyaWFsaXplci9TZXJpYWxpemF0aW9uSGFuZGxlcjspVgEACGRvY3VtZW50AQAtTGNvbS9zdW4vb3JnL2FwYWNoZS94YWxhbi9pbnRlcm5hbC94c2x0Yy9ET007AQAIaGFuZGxlcnMBAEJbTGNvbS9zdW4vb3JnL2FwYWNoZS94bWwvaW50ZXJuYWwvc2VyaWFsaXplci9TZXJpYWxpemF0aW9uSGFuZGxlcjsBAApFeGNlcHRpb25zBwAnAQCmKExjb20vc3VuL29yZy9hcGFjaGUveGFsYW4vaW50ZXJuYWwveHNsdGMvRE9NO0xjb20vc3VuL29yZy9hcGFjaGUveG1sL2ludGVybmFsL2R0bS9EVE1BeGlzSXRlcmF0b3I7TGNvbS9zdW4vb3JnL2FwYWNoZS94bWwvaW50ZXJuYWwvc2VyaWFsaXplci9TZXJpYWxpemF0aW9uSGFuZGxlcjspVgEACGl0ZXJhdG9yAQA1TGNvbS9zdW4vb3JnL2FwYWNoZS94bWwvaW50ZXJuYWwvZHRtL0RUTUF4aXNJdGVyYXRvcjsBAAdoYW5kbGVyAQBBTGNvbS9zdW4vb3JnL2FwYWNoZS94bWwvaW50ZXJuYWwvc2VyaWFsaXplci9TZXJpYWxpemF0aW9uSGFuZGxlcjsBAApTb3VyY2VGaWxlAQAMR2FkZ2V0cy5qYXZhDAAKAAsHACgBADN5c29zZXJpYWwvcGF5bG9hZHMvdXRpbC9HYWRnZXRzJFN0dWJUcmFuc2xldFBheWxvYWQBAEBjb20vc3VuL29yZy9hcGFjaGUveGFsYW4vaW50ZXJuYWwveHNsdGMvcnVudGltZS9BYnN0cmFjdFRyYW5zbGV0AQAUamF2YS9pby9TZXJpYWxpemFibGUBADljb20vc3VuL29yZy9hcGFjaGUveGFsYW4vaW50ZXJuYWwveHNsdGMvVHJhbnNsZXRFeGNlcHRpb24BAB95c29zZXJpYWwvcGF5bG9hZHMvdXRpbC9HYWRnZXRzAQAIPGNsaW5pdD4BABFqYXZhL2xhbmcvUnVudGltZQcAKgEACmdldFJ1bnRpbWUBABUoKUxqYXZhL2xhbmcvUnVudGltZTsMACwALQoAKwAuAQArdG91Y2ggL3RtcC9aS19ERVNFUklBTElaQVRJT05fVlVMTkVSQUJJTElUWQgAMAEABGV4ZWMBACcoTGphdmEvbGFuZy9TdHJpbmc7KUxqYXZhL2xhbmcvUHJvY2VzczsMADIAMwoAKwA0AQANU3RhY2tNYXBUYWJsZQEAHnlzb3NlcmlhbC9Qd25lcjExNTM4MjYwNDMyOTA1MQEAIEx5c29zZXJpYWwvUHduZXIxMTUzODI2MDQzMjkwNTE7ACEAAgADAAEABAABABoABQAGAAEABwAAAAIACAAEAAEACgALAAEADAAAAC8AAQABAAAABSq3AAGxAAAAAgANAAAABgABAAAALwAOAAAADAABAAAABQAPADgAAAABABMAFAACAAwAAAA/AAAAAwAAAAGxAAAAAgANAAAABgABAAAANAAOAAAAIAADAAAAAQAPADgAAAAAAAEAFQAWAAEAAAABABcAGAACABkAAAAEAAEAGgABABMAGwACAAwAAABJAAAABAAAAAGxAAAAAgANAAAABgABAAAAOAAOAAAAKgAEAAAAAQAPADgAAAAAAAEAFQAWAAEAAAABABwAHQACAAAAAQAeAB8AAwAZAAAABAABABoACAApAAsAAQAMAAAAJAADAAIAAAAPpwADAUy4AC8SMbYANVexAAAAAQA2AAAAAwABAwACACAAAAACACEAEQAAAAoAAQACACMAEAAJdXEAfgAQAAAB1Mr+ur4AAAAyABsKAAMAFQcAFwcAGAcAGQEAEHNlcmlhbFZlcnNpb25VSUQBAAFKAQANQ29uc3RhbnRWYWx1ZQVx5mnuPG1HGAEABjxpbml0PgEAAygpVgEABENvZGUBAA9MaW5lTnVtYmVyVGFibGUBABJMb2NhbFZhcmlhYmxlVGFibGUBAAR0aGlzAQADRm9vAQAMSW5uZXJDbGFzc2VzAQAlTHlzb3NlcmlhbC9wYXlsb2Fkcy91dGlsL0dhZGdldHMkRm9vOwEAClNvdXJjZUZpbGUBAAxHYWRnZXRzLmphdmEMAAoACwcAGgEAI3lzb3NlcmlhbC9wYXlsb2Fkcy91dGlsL0dhZGdldHMkRm9vAQAQamF2YS9sYW5nL09iamVjdAEAFGphdmEvaW8vU2VyaWFsaXphYmxlAQAfeXNvc2VyaWFsL3BheWxvYWRzL3V0aWwvR2FkZ2V0cwAhAAIAAwABAAQAAQAaAAUABgABAAcAAAACAAgAAQABAAoACwABAAwAAAAvAAEAAQAAAAUqtwABsQAAAAIADQAAAAYAAQAAADwADgAAAAwAAQAAAAUADwASAAAAAgATAAAAAgAUABEAAAAKAAEAAgAWABAACXB0AARQd25ycHcBAHhxAH4ADXg="));
    assertNull(confStore.retrieve());

    if (!System.getProperty("os.name").startsWith("Windows")) {
      for (int i = 0; i < 20; ++i) {
        if (flagFile.exists()) {
          continue;
        }
        Thread.sleep(100);
      }

      assertFalse(flagFile.exists(), "The file '" + DESERIALIZATION_VULNERABILITY_FILEPATH +
          "' should not have been created by deserialization attack");
    }
  }

  @Test
  public void testFormatProcessOnAbsentStoreLeavesNoSeed() throws Exception {
    ZKConfigurationStore formatStore = new ZKConfigurationStore();
    try {
      formatStore.initializeForFormat(conf, rmContext);
      formatStore.format();
    } finally {
      formatStore.close();
    }
    assertNull(curatorFramework.checkExists().forPath(getZkParentPath()),
        "The format process must not create the conf store znode.");

    schedConf.set("yarn.scheduler.capacity.root.queues", "default");
    confStore.initialize(conf, schedConf, rmContext);
    assertEquals("default",
        confStore.retrieve().get("yarn.scheduler.capacity.root.queues"),
        "The conf store must be seeded with the scheduler config.");
  }

  @Test
  public void testFormatOnAbsentStoreDoesNotThrow() throws Exception {
    ZKConfigurationStore formatStore = new ZKConfigurationStore();
    try {
      formatStore.initializeForFormat(conf, rmContext);
      formatStore.format();
      formatStore.format();
    } finally {
      formatStore.close();
    }
    assertNull(curatorFramework.checkExists().forPath(getZkParentPath()),
        "The conf store znode must stay absent.");
  }

  @Test
  public void testInitializeSurvivesConcurrentFormat() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("yarn.scheduler.capacity.root.queues", "default");
    final ZKConfigurationStore formatStore = new ZKConfigurationStore();
    formatStore.initializeForFormat(conf, rmContext);
    final boolean[] formatted = new boolean[1];
    ZKConfigurationStore store = new ZKConfigurationStore() {
      @Override
      void afterRootDirCreated() throws Exception {
        if (!formatted[0]) {
          formatted[0] = true;
          formatStore.format();
        }
      }
    };
    try {
      store.initialize(conf, schedConf, rmContext);
      assertTrue(formatted[0],
          "The concurrent format should have been injected.");
      assertEquals("default",
          store.retrieve().get("yarn.scheduler.capacity.root.queues"),
          "The conf store must be seeded after the retry.");
    } finally {
      store.close();
      formatStore.close();
    }
  }

  /**
   * A store which loses its content right before the first retrieve().
   * Returning null from retrieve() is a seam simulating a store removed
   * between initialize and retrieve.
   */
  public static class VanishingZKConfigurationStore
      extends ZKConfigurationStore {
    private boolean vanished;
    private boolean alwaysNull;
    private final AtomicInteger initCalls = new AtomicInteger();

    @Override
    public void initialize(Configuration config, Configuration schedConf,
        RMContext rmContext) throws Exception {
      initCalls.incrementAndGet();
      super.initialize(config, schedConf, rmContext);
    }

    @Override
    public synchronized Configuration retrieve() {
      if (alwaysNull) {
        return null;
      }
      if (!vanished) {
        vanished = true;
        try {
          format();
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
        return null;
      }
      return super.retrieve();
    }
  }

  /** A store which never returns a configuration. */
  public static class UnreadableZKConfigurationStore
      extends VanishingZKConfigurationStore {
    public UnreadableZKConfigurationStore() {
      super.alwaysNull = true;
    }
  }

  private MutableCSConfigurationProvider createProvider(Class<?> storeClass) {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    conf.setClass(YarnConfiguration.SCHEDULER_CONFIGURATION_STORE_CLASS,
        storeClass, YarnConfigurationStore.class);
    return new MutableCSConfigurationProvider(rmContext) {
      @Override
      protected Configuration getInitSchedulerConfig() {
        Configuration c = new Configuration(false);
        c.set("yarn.scheduler.capacity.root.queues", "default");
        return c;
      }
    };
  }

  @Test
  public void testProviderReinitializesVanishedStore() throws Exception {
    MutableCSConfigurationProvider provider =
        createProvider(VanishingZKConfigurationStore.class);
    try {
      provider.init(conf);
      assertTrue(((VanishingZKConfigurationStore) provider.getConfStore())
          .vanished, "The store should have vanished once.");
      assertEquals("default",
          provider.loadConfiguration(conf)
              .get("yarn.scheduler.capacity.root.queues"),
          "The provider must re-seed the store after it vanished.");
    } finally {
      provider.close();
    }
  }

  @Test
  public void testReloadReinitializesVanishedStore() throws Exception {
    MutableCSConfigurationProvider provider =
        createProvider(ZKConfigurationStore.class);
    try {
      provider.init(conf);
      deleteParentWithCurator();
      assertNull(curatorFramework.checkExists().forPath(getZkParentPath()),
          "The conf store znode should have been deleted.");

      provider.reloadConfigurationFromStore();

      assertEquals("default",
          provider.getConfiguration().get("yarn.scheduler.capacity.root.queues"),
          "The reloaded configuration must contain the seed.");
      assertNotNull(curatorFramework.checkExists().forPath(getZkPath("CONF_STORE")),
          "The CONF_STORE znode must exist again after the reload.");
    } finally {
      provider.close();
    }
  }

  @Test
  public void testReloadKeepsConfigurationWhenStoreUnreadable()
      throws Exception {
    MutableCSConfigurationProvider provider =
        createProvider(VanishingZKConfigurationStore.class);
    try {
      provider.init(conf);
      VanishingZKConfigurationStore store =
          (VanishingZKConfigurationStore) provider.getConfStore();
      store.alwaysNull = true;
      int initCallsBefore = store.initCalls.get();

      IOException e = assertThrows(IOException.class,
          provider::reloadConfigurationFromStore,
          "The reload must fail when the store stays unreadable.");

      assertEquals(1, store.initCalls.get() - initCallsBefore,
          "The reload must re-initialize the store only once.");
      assertTrue(e.getMessage().contains("returned no scheduler configuration "
          + "after 1 re-initialization"), "Unexpected message: " + e.getMessage());
      assertEquals("default",
          provider.getConfiguration().get("yarn.scheduler.capacity.root.queues"),
          "The previous configuration must be kept.");
    } finally {
      provider.close();
    }
  }

  @Test
  public void testInitReinitializesThreeTimes() throws Exception {
    MutableCSConfigurationProvider provider =
        createProvider(UnreadableZKConfigurationStore.class);
    try {
      IOException e = assertThrows(IOException.class,
          () -> provider.init(conf),
          "The init must fail when the store stays unreadable.");

      assertEquals(4, ((VanishingZKConfigurationStore) provider.getConfStore())
          .initCalls.get(), "The init must initialize once and re-initialize 3 times.");
      assertTrue(e.getMessage().contains("returned no scheduler configuration "
          + "after 3 re-initializations"), "Unexpected message: " + e.getMessage());
    } finally {
      provider.close();
    }
  }

  @Test
  public void testReloadSeedsCurrentSchedulerConfig() throws Exception {
    final String queuesKey = "yarn.scheduler.capacity.root.queues";
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    conf.setClass(YarnConfiguration.SCHEDULER_CONFIGURATION_STORE_CLASS,
        ZKConfigurationStore.class, YarnConfigurationStore.class);
    final String[] queues = {"default"};
    MutableCSConfigurationProvider provider =
        new MutableCSConfigurationProvider(rmContext) {
          @Override
          protected Configuration getInitSchedulerConfig() {
            Configuration c = new Configuration(false);
            c.set(queuesKey, queues[0]);
            return c;
          }
        };
    try {
      provider.init(conf);
      queues[0] = "default,b";
      deleteParentWithCurator();

      provider.reloadConfigurationFromStore();

      assertEquals("default,b", provider.getConfiguration().get(queuesKey),
          "The re-initialization must be seeded with the current "
              + "scheduler configuration file.");
    } finally {
      provider.close();
    }
  }

  @Test
  public void testInitializeAfterCloseFails() throws Exception {
    confStore.initialize(conf, schedConf, rmContext);
    confStore.close();
    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> confStore.initialize(conf, schedConf, rmContext),
        "A closed store must not be initialized again.");
    assertTrue(e.getMessage().contains("is closed"),
        "Unexpected message: " + e.getMessage());
  }

  @Test
  public void testInitializeRepairsUnwrittenConfVersion() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("key", "val");
    // The RM that created CONF_VERSION never writes it.
    curatorFramework.create().creatingParentsIfNeeded()
        .withMode(CreateMode.PERSISTENT).forPath(getZkPath("CONF_VERSION"), null);

    confStore.initialize(conf, schedConf, rmContext);

    assertEquals(1L, confStore.getConfigVersion(),
        "The unwritten CONF_VERSION must be initialized to 0 and bumped.");
  }

  @Test
  public void testConfirmMutationWithUnreadableStore() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    VanishingZKConfigurationStore store = new VanishingZKConfigurationStore();
    try {
      store.initialize(conf, schedConf, rmContext);
      store.alwaysNull = true;
      assertThrows(IOException.class,
          () -> store.confirmMutation(prepareLogMutation("k", "v"), true),
          "An unreadable store must fail the confirmation, not throw an NPE.");
    } finally {
      store.close();
    }
  }

  @Test
  public void testReinitializeReusesZkClient() throws Exception {
    schedConf.set("key", "val");
    confStore.initialize(conf, schedConf, rmContext);
    ZKCuratorManager first = ((ZKConfigurationStore) confStore).getZkManager();
    confStore.initialize(conf, schedConf, rmContext);
    assertSame(first, ((ZKConfigurationStore) confStore).getZkManager(),
        "The ZK client must be reused on re-initialization.");
    assertEquals(1L, confStore.getConfigVersion(),
        "The config version must be readable.");
    assertEquals("val", confStore.retrieve().get("key"),
        "The stored config must be readable.");
  }

  @Test
  public void testInitializeGivesUpAfterMaxAttempts() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    final ZKConfigurationStore formatStore = new ZKConfigurationStore();
    formatStore.initializeForFormat(conf, rmContext);
    final int[] calls = new int[1];
    ZKConfigurationStore store = new ZKConfigurationStore() {
      @Override
      void afterRootDirCreated() throws Exception {
        calls[0]++;
        formatStore.format();
      }
    };
    GenericTestUtils.LogCapturer logs =
        GenericTestUtils.LogCapturer.captureLogs(ZKConfigurationStore.LOG);
    try {
      assertThrows(KeeperException.NoNodeException.class,
          () -> store.initialize(conf, schedConf, rmContext),
          "initialize should fail when the store keeps disappearing.");
      assertEquals(ZKConfigurationStore.MAX_INIT_ATTEMPTS, calls[0],
          "The init must be attempted MAX_INIT_ATTEMPTS times.");
      assertTrue(logs.getOutput().contains("Giving up the initialization"),
          "Giving up must be logged as an error.");
    } finally {
      logs.stopCapturing();
      store.close();
      formatStore.close();
    }
  }

  @Test
  public void testStalledConfVersionCreatorDoesNotRegress() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("key", "val");
    ZKCuratorManager zkManager = spy(rm.createAndStartZKManager(conf));
    AtomicInteger injected = new AtomicInteger();
    // A peer repairs and bumps CONF_VERSION before the creator writes the 0.
    doAnswer(invocation -> {
      if (injected.getAndIncrement() == 0) {
        curatorFramework.setData().forPath(getZkPath("CONF_VERSION"),
            "1".getBytes(StandardCharsets.UTF_8));
      }
      return invocation.callRealMethod();
    }).when(zkManager).setData(eq(getZkPath("CONF_VERSION")), eq("0"), anyInt());
    ZKConfigurationStore store = new ZKConfigurationStore();
    GenericTestUtils.LogCapturer logs =
        GenericTestUtils.LogCapturer.captureLogs(ZKConfigurationStore.LOG);
    try {
      store.initialize(conf, schedConf, createRMContextWith(zkManager));

      assertEquals(1, injected.get(),
          "The creator's write of 0 should have been attempted once.");
      assertEquals(2L, store.getConfigVersion(),
          "The stalled creator must not overwrite the peer's version.");
      // MockRM enables DEBUG logging, so check the level on the line itself.
      assertTrue(Arrays.stream(logs.getOutput().split("\n")).anyMatch(
          line -> line.contains(" INFO ")
              && line.contains("was initialized by another RM")),
          "The skipped write must be logged at INFO.");
    } finally {
      logs.stopCapturing();
      store.close();
    }
  }

  @Test
  public void testRetrieveLogsMissingConfStore() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    confStore.initialize(conf, schedConf, rmContext);
    curatorFramework.delete().forPath(getZkPath("CONF_STORE"));
    GenericTestUtils.LogCapturer logs =
        GenericTestUtils.LogCapturer.captureLogs(ZKConfigurationStore.LOG);
    try {
      assertNull(confStore.retrieve(),
          "A missing conf store must not be retrieved.");
      assertTrue(logs.getOutput().contains("No scheduler configuration found at"),
          "The missing conf store must be logged.");
      assertFalse(logs.getOutput().contains("Exception while deserializing"),
          "No deserialization must be attempted on missing data.");
    } finally {
      logs.stopCapturing();
    }
  }

  private RMContext createRMContextWith(ZKCuratorManager zkManager)
      throws Exception {
    ResourceManager mockRm = mock(ResourceManager.class);
    when(mockRm.createAndStartZKManager(any(Configuration.class)))
        .thenReturn(zkManager);
    RMContext mockContext = mock(RMContext.class);
    when(mockContext.getResourceManager()).thenReturn(mockRm);
    return mockContext;
  }

  private void deleteParentWithCurator() throws Exception {
    curatorFramework.delete().deletingChildrenIfNeeded()
        .forPath(getZkParentPath());
  }

  @Test
  public void testCheckVersionSurvivesConcurrentFormat() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 0);
    schedConf.set("key", "val");
    ZKCuratorManager zkManager =
        spy(rm.createAndStartZKManager(conf));
    AtomicInteger injectedFormats = new AtomicInteger();
    doAnswer(invocation -> {
      if (injectedFormats.get() == 0) {
        injectedFormats.incrementAndGet();
        deleteParentWithCurator();
      }
      return invocation.callRealMethod();
    }).when(zkManager).safeCreate(eq(getZkPath("VERSION")), any(), any(),
        any(), any(), any());
    ZKConfigurationStore store = new ZKConfigurationStore();
    try {
      store.initialize(conf, schedConf, createRMContextWith(zkManager));
      store.checkVersion();

      assertEquals(1, injectedFormats.get(),
          "The concurrent format should have been injected exactly once.");

      for (String node : new String[] {"VERSION", "CONF_STORE", "LOGS",
          "CONF_VERSION"}) {
        assertTrue(curatorFramework.checkExists().forPath(getZkPath(node)) != null,
            "The znode " + node + " must exist after the retry.");
      }
      Configuration retrieved = store.retrieve();
      assertNotNull(retrieved,
          "The conf store must be readable after the retry.");
      assertEquals("val", retrieved.get("key"),
          "The conf store must be seeded with the scheduler config.");
    } finally {
      store.close();
    }
  }

  @Test
  public void testFormatSurvivesConcurrentFormat() throws Exception {
    ZKCuratorManager zkManager =
        spy(rm.createAndStartZKManager(conf));
    ZKConfigurationStore store = new ZKConfigurationStore();
    try {
      store.initialize(conf, schedConf, createRMContextWith(zkManager));
      assertNotNull(curatorFramework.checkExists().forPath(getZkParentPath()),
          "The conf store znode should exist before the format.");

      // The exists check made by ZKCuratorManager#delete reports the path as
      // existing, but another format deletes it right before the delete.
      AtomicBoolean armed = new AtomicBoolean();
      AtomicInteger injectedFormats = new AtomicInteger();
      doAnswer(invocation -> {
        boolean calledByDelete = Arrays.stream(Thread.currentThread()
            .getStackTrace()).anyMatch(e -> "delete".equals(e.getMethodName())
                && ZKCuratorManager.class.getName().equals(e.getClassName()));
        if (armed.get() && calledByDelete) {
          armed.set(false);
          injectedFormats.incrementAndGet();
          deleteParentWithCurator();
          return true;
        }
        return invocation.callRealMethod();
      }).when(zkManager).exists(eq(getZkParentPath()));
      armed.set(true);
      store.format();

      assertEquals(1, injectedFormats.get(),
          "The concurrent format should have been injected exactly once.");
      assertNull(curatorFramework.checkExists().forPath(getZkParentPath()),
          "The conf store znode must be absent after the format.");
    } finally {
      store.close();
    }
  }

  @Test
  public void testInitializeWaitsForPeerConfVersion() throws Exception {
    conf.setInt(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS, 1);
    schedConf.set("key", "val");
    // Another RM created CONF_VERSION, but has not written its data yet.
    curatorFramework.create().creatingParentsIfNeeded()
        .withMode(CreateMode.PERSISTENT).forPath(getZkPath("CONF_VERSION"), null);
    Thread peer = new Thread(() -> {
      try {
        Thread.sleep(2000);
        curatorFramework.setData().forPath(getZkPath("CONF_VERSION"),
            "0".getBytes(StandardCharsets.UTF_8));
      } catch (Exception e) {
        LOG.error("The simulated peer RM failed", e);
      }
    });
    peer.start();
    try {
      confStore.initialize(conf, schedConf, rmContext);
    } finally {
      peer.join();
    }
    assertEquals(1L, confStore.getConfigVersion(),
        "The config version must be bumped once, on top of the peer's 0.");
  }

  private String getZkParentPath() {
    return conf.get(YarnConfiguration.RM_SCHEDCONF_STORE_ZK_PARENT_PATH,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_PARENT_PATH);
  }

  @Override
  public YarnConfigurationStore createConfStore() {
    return new ZKConfigurationStore();
  }

  private String getZkPath(String nodeName) {
    String znodeParentPath = conf.get(YarnConfiguration.
            RM_SCHEDCONF_STORE_ZK_PARENT_PATH,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_PARENT_PATH);
    return ZKCuratorManager.getNodePath(znodeParentPath, nodeName);
  }

  @Override
  Version getVersion() {
    return ZKConfigurationStore.CURRENT_VERSION_INFO;
  }
}
