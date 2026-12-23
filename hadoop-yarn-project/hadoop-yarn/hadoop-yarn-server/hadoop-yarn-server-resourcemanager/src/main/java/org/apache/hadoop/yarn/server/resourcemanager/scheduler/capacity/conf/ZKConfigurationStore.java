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

import org.apache.commons.io.serialization.ValidatingObjectInputStream;
import org.apache.hadoop.classification.VisibleForTesting;
import org.apache.zookeeper.KeeperException.NoNodeException;
import org.apache.zookeeper.KeeperException.NodeExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.curator.ZKCuratorManager;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.proto.YarnServerCommonProtos;
import org.apache.hadoop.yarn.server.records.Version;
import org.apache.hadoop.yarn.server.records.impl.pb.VersionPBImpl;
import org.apache.hadoop.yarn.server.resourcemanager.RMContext;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;

import java.io.IOException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A Zookeeper-based implementation of {@link YarnConfigurationStore}.
 */
public class ZKConfigurationStore extends YarnConfigurationStore {

  public static final Logger LOG =
      LoggerFactory.getLogger(ZKConfigurationStore.class);

  private long maxLogs;

  @VisibleForTesting
  protected static final Version CURRENT_VERSION_INFO = Version
      .newInstance(0, 1);
  private Configuration conf;
  private Configuration initSchedConf;

  private static final String ZK_VERSION_PATH = "VERSION";
  private static final String LOGS_PATH = "LOGS";
  private static final String CONF_STORE_PATH = "CONF_STORE";
  private static final String FENCING_PATH = "FENCING";
  private static final String CONF_VERSION_PATH = "CONF_VERSION";
  private static final String NODEEXISTS_MSG = "Encountered NodeExists error."
      + " Skipping znode creation since another RM has already created it";
  /**
   * The bound of initialize() and checkVersion(): each makes at most
   * MAX_INIT_ATTEMPTS attempts, read-retry-secs apart. A node deleted under
   * an attempt fails that attempt immediately.
   */
  @VisibleForTesting
  static final int MAX_INIT_ATTEMPTS = 5;
  private volatile boolean closed;
  private String znodeParentPath;
  private String zkVersionPath;
  private String logsPath;
  private String confStorePath;
  private String fencingNodePath;
  private String confVersionPath;

  private ZKCuratorManager zkManager;
  private List<ACL> zkAcl;

  @Override
  public void initialize(Configuration config, Configuration schedConf,
      RMContext rmContext) throws Exception {
    setup(config, rmContext);

    this.initSchedConf = schedConf;

    // A concurrent 'format' (yarn resourcemanager -format-conf-store) may
    // delete the parent znode while the nodes are being created, which
    // surfaces as a NoNodeException. Retry the node creation in that case.
    retryOnConcurrentFormat("initialization", attempt -> createZkNodes(schedConf));
  }

  /**
   * A format between initialize() and the version check deletes the nodes
   * created by initialize(), so they are created again before a retry.
   */
  @Override
  public void checkVersion() throws Exception {
    retryOnConcurrentFormat("the version check", attempt -> {
      if (attempt > 1) {
        if (initSchedConf == null) {
          throw new IllegalStateException(
              "checkVersion() needs initialize() to have run first");
        }
        createZkNodes(initSchedConf);
      }
      super.checkVersion();
    });
  }

  /** A step of the store initialization; {@code attempt} starts at 1. */
  @FunctionalInterface
  private interface InitStep {
    void run(int attempt) throws Exception;
  }

  /**
   * Runs the step, and runs it again if a concurrent format
   * (yarn resourcemanager -format-conf-store) deleted the store under it,
   * which surfaces as a NoNodeException.
   */
  private void retryOnConcurrentFormat(String phase, InitStep step)
      throws Exception {
    int sleepBetweenRetries = conf.getInt(
        YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS);
    for (int attempt = 1; ; attempt++) {
      try {
        step.run(attempt);
        return;
      } catch (NoNodeException e) {
        if (attempt >= MAX_INIT_ATTEMPTS) {
          LOG.error("Giving up the {} of the ZK conf store {} after {} "
              + "attempts: {}", phase, znodeParentPath, MAX_INIT_ATTEMPTS,
              e.getMessage());
          throw e;
        }
        LOG.warn("The ZK path {} disappeared during {}, probably "
            + "because of a concurrent format. Retrying in {} seconds... "
            + "(Attempt {} of {})", e.getPath(), phase, sleepBetweenRetries,
            attempt, MAX_INIT_ATTEMPTS);
        TimeUnit.SECONDS.sleep(sleepBetweenRetries);
      }
    }
  }

  /**
   * Initializes the store for the format operation only: sets up the
   * connection and the paths, but does not create any znode.
   */
  @Override
  public void initializeForFormat(Configuration config, RMContext rmContext)
      throws Exception {
    setup(config, rmContext);
  }

  private void setup(Configuration config, RMContext rmContext)
      throws Exception {
    if (closed) {
      throw new IllegalStateException("The ZK configuration store is closed");
    }
    this.conf = config;

    this.znodeParentPath = conf.get(
        YarnConfiguration.RM_SCHEDCONF_STORE_ZK_PARENT_PATH,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_PARENT_PATH);

    this.maxLogs = conf.getLong(YarnConfiguration.RM_SCHEDCONF_MAX_LOGS,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_ZK_MAX_LOGS);
    if (this.zkManager == null) {
      // initialize() may run again on a live store, so the client is reused.
      this.zkManager =
          rmContext.getResourceManager().createAndStartZKManager(conf);
    }
    this.zkAcl = ZKCuratorManager.getZKAcls(conf);

    this.zkVersionPath = getNodePath(znodeParentPath, ZK_VERSION_PATH);
    this.logsPath = getNodePath(znodeParentPath, LOGS_PATH);
    this.confStorePath = getNodePath(znodeParentPath, CONF_STORE_PATH);
    this.fencingNodePath = getNodePath(znodeParentPath, FENCING_PATH);
    this.confVersionPath = getNodePath(znodeParentPath, CONF_VERSION_PATH);
  }

  private void createZkNodes(Configuration schedConf) throws Exception {
    try {
      zkManager.createRootDirRecursively(znodeParentPath, zkAcl);
    } catch(NodeExistsException e) {
      LOG.warn(NODEEXISTS_MSG, e);
    }
    afterRootDirCreated();
    zkManager.delete(fencingNodePath);

    if (createNewZkPath(logsPath)) {
      setZkData(logsPath, new LinkedList<LogMutation>());
    }

    if (createNewZkPath(confVersionPath)) {
      try {
        // The new node has data version 0. A peer that found it empty may
        // have repaired and bumped it already, which must not be overwritten.
        zkManager.setData(confVersionPath, String.valueOf(0), 0);
      } catch (KeeperException.BadVersionException e) {
        // Rare: this RM stalled between the create and the write.
        LOG.info("The ZK node {} was initialized by another RM while this RM "
            + "was creating it.", confVersionPath);
      }
    }

    if (createNewZkPath(confStorePath)) {
      HashMap<String, String> mapSchedConf = new HashMap<>();
      for (Map.Entry<String, String> entry : schedConf) {
        mapSchedConf.put(entry.getKey(), entry.getValue());
      }
      setZkData(confStorePath, mapSchedConf);
      // Another RM may have created CONF_VERSION but not written it yet.
      ensureConfVersionHasData();
      long configVersion = getConfigVersion() + 1L;
      setZkData(confVersionPath, String.valueOf(configVersion));
    }
  }

  /**
   * Waits until CONF_VERSION has data. If it still has none on the last
   * attempt, the RM that created it did not write it, so it is initialized
   * here. A node deleted meanwhile fails the attempt with a NoNodeException.
   */
  private void ensureConfVersionHasData() throws Exception {
    int sleepBetweenRetries = conf.getInt(
        YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS);
    for (int attempt = 1; ; attempt++) {
      Stat stat = new Stat();
      byte[] data = zkManager.getData(confVersionPath, stat);
      if (data != null && data.length > 0) {
        return;
      }
      if (attempt < MAX_INIT_ATTEMPTS) {
        LOG.warn("The ZK node {} has no data yet, probably because another "
            + "RM is writing it. Retrying in {} seconds... (Attempt {} of {})",
            confVersionPath, sleepBetweenRetries, attempt, MAX_INIT_ATTEMPTS);
        TimeUnit.SECONDS.sleep(sleepBetweenRetries);
      } else {
        try {
          zkManager.setData(confVersionPath, String.valueOf(0),
              stat.getVersion());
          LOG.warn("The ZK node {} still had no data after {} attempts; "
              + "initialized it to 0.", confVersionPath, MAX_INIT_ATTEMPTS);
        } catch (KeeperException.BadVersionException e) {
          LOG.debug("The ZK node {} was written concurrently.",
              confVersionPath, e);
        }
        return;
      }
    }
  }

  @VisibleForTesting
  ZKCuratorManager getZkManager() {
    return zkManager;
  }

  /**
   * Test hook called after the parent znode has been created.
   */
  @VisibleForTesting
  void afterRootDirCreated() throws Exception {
  }

  @VisibleForTesting
  @Override
  protected LinkedList<LogMutation> getLogs() throws Exception {
    return unsafeCast(deserializeObject(getZkData(logsPath)));
  }

  @Override
  public Version getCurrentVersion() {
    return CURRENT_VERSION_INFO;
  }

  @Override
  public Version getConfStoreVersion() throws Exception {
    if (zkManager.exists(zkVersionPath)) {
      byte[] data = zkManager.getData(zkVersionPath);
      // A VERSION node without data is read as the default version.
      return new VersionPBImpl(YarnServerCommonProtos.VersionProto
          .parseFrom(data == null ? new byte[0] : data));
    }

    return null;
  }

  @Override
  public void format() throws Exception {
    boolean deleted;
    try {
      deleted = zkManager.delete(znodeParentPath);
    } catch (NoNodeException e) {
      // Another format deleted the store after ZKCuratorManager#delete
      // checked that it exists. Curator already ignores children that are
      // deleted concurrently.
      LOG.debug("The ZK conf store {} was deleted concurrently.",
          znodeParentPath, e);
      deleted = false;
    }
    if (deleted) {
      LOG.info("Formatted the ZK conf store {}.", znodeParentPath);
    } else {
      LOG.info("The ZK conf store path {} does not exist, nothing to format.",
          znodeParentPath);
    }
  }

  @Override
  public synchronized void storeVersion() throws Exception {
    byte[] data =
        ((VersionPBImpl) CURRENT_VERSION_INFO).getProto().toByteArray();

    if (zkManager.exists(zkVersionPath)) {
      safeSetZkData(zkVersionPath, data);
    } else {
      safeCreateZkData(zkVersionPath, data);
    }
  }

  @Override
  public void logMutation(LogMutation logMutation) throws Exception {
    if (maxLogs > 0) {
      byte[] storedLogs = getZkData(logsPath);
      LinkedList<LogMutation> logs = new LinkedList<>();
      if (storedLogs != null) {
        logs = unsafeCast(deserializeObject(storedLogs));
      }
      logs.add(logMutation);
      if (logs.size() > maxLogs) {
        logs.remove(logs.removeFirst());
      }
      safeSetZkData(logsPath, logs);
    }
  }

  @Override
  public void confirmMutation(LogMutation pendingMutation,
      boolean isValid) throws Exception {
    if (isValid) {
      Configuration storedConfigs = retrieve();
      if (storedConfigs == null) {
        throw new IOException("Cannot confirm the mutation: the scheduler "
            + "configuration could not be retrieved from the store; see the "
            + "preceding error.");
      }
      Map<String, String> mapConf = new HashMap<>();
      for (Map.Entry<String, String> storedConf : storedConfigs) {
        mapConf.put(storedConf.getKey(), storedConf.getValue());
      }
      for (Map.Entry<String, String> confChange :
          pendingMutation.getUpdates().entrySet()) {
        if (confChange.getValue() == null || confChange.getValue().isEmpty()) {
          mapConf.remove(confChange.getKey());
        } else {
          mapConf.put(confChange.getKey(), confChange.getValue());
        }
      }
      safeSetZkData(confStorePath, mapConf);
      long configVersion = getConfigVersion() + 1L;
      setZkData(confVersionPath, String.valueOf(configVersion));

    }
  }

  @Override
  public synchronized Configuration retrieve() {
    byte[] serializedSchedConf;
    try {
      serializedSchedConf = getZkData(confStorePath);
    } catch (Exception e) {
      LOG.error("Failed to retrieve configuration from zookeeper store", e);
      return null;
    }
    if (serializedSchedConf == null || serializedSchedConf.length == 0) {
      LOG.error("No scheduler configuration found at {}", confStorePath);
      return null;
    }
    try {
      Map<String, String> map =
          unsafeCast(deserializeObject(serializedSchedConf));
      Configuration c = new Configuration(false);
      for (Map.Entry<String, String> e : map.entrySet()) {
        c.set(e.getKey(), e.getValue());
      }
      return c;
    } catch (Exception e) {
      LOG.error("Exception while deserializing scheduler configuration " +
          "from store", e);
    }
    return null;
  }

  @Override
  public long getConfigVersion() throws Exception {
    String version = zkManager.getStringData(confVersionPath);
    if (version == null) {
      throw new IllegalStateException("Config version can not be properly " +
          "serialized. Check Zookeeper config version path to locate " +
          "the error!");
    }

    return Long.parseLong(version);
  }

  @Override
  public List<LogMutation> getConfirmedConfHistory(long fromId) {
    return null; // unimplemented
  }

  /**
   * Creates a new path in Zookeeper only, if it does not already exist.
   *
   * @param path Value of the Zookeeper path
   * @return <code>true</code>if the creation executed; <code>false</code>
   * otherwise.
   * @throws Exception
   */
  private boolean createNewZkPath(String path) throws Exception {
    if (!zkManager.exists(path)) {
      try {
        zkManager.create(path, zkAcl);
      } catch(NodeExistsException e) {
        LOG.warn(NODEEXISTS_MSG, e);
        return false;
      }
      return true;
    } else {
      return false;
    }
  }

  @VisibleForTesting
  protected byte[] getZkData(String path) throws Exception {
    // If the 'yarn resourcemanager -format-conf-store' command is issued
    // while one of the RMs is in a starting state, the RM may fail. This
    // occurs because the /confstore/CONF_STORE path may not yet exist.
    // Alternatively, if the confstore is in the process of being written,
    // the getZkData method returns a null value, causing the crash.
    //To prevent this, added a re-try mechanism before giving up.
    int maxRetries = 6;
    int attempt = 1;
    int sleepBetweenRetries = conf.getInt(
        YarnConfiguration.RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS,
        YarnConfiguration.DEFAULT_RM_SCHEDCONF_STORE_ZK_READ_RETRY_SECS);

    while (attempt < maxRetries) {
      if(zkManager.exists(path)) {
        LOG.debug("zkManager.exists(path) {} exists.", path);
        byte[] zkData = zkManager.getData(path);
        if (zkData != null && zkData.length > 0) {
          LOG.debug("We are returning the zkData OK!");
          return zkData;
        }
      }
      LOG.warn("The ZK CONFSTORE path {} or its data was null. Retrying in {} "
              + "seconds... (Attempt {} of {})", path, sleepBetweenRetries,
          attempt, maxRetries - 1);
      TimeUnit.SECONDS.sleep(sleepBetweenRetries);
      attempt++;
    }
    LOG.error("The ZK CONFSTORE path {} or its data was null. Giving up "
        + "after {} attempts.", path, maxRetries - 1);
    return new byte[0];
  }


  @VisibleForTesting
  protected void setZkData(String path, byte[] data) throws Exception {
    zkManager.setData(path, data, -1);
  }

  private void setZkData(String path, Object data) throws Exception {
    setZkData(path, serializeObject(data));
  }

  private void setZkData(String path, String data) throws Exception {
    zkManager.setData(path, data, -1);
  }

  private void safeSetZkData(String path, byte[] data) throws Exception {
    zkManager.safeSetData(path, data, -1, zkAcl, fencingNodePath);
  }

  private void safeSetZkData(String path, Object data) throws Exception {
    safeSetZkData(path, serializeObject(data));
  }

  @VisibleForTesting
  protected void safeCreateZkData(String path, byte[] data) throws Exception {
    try {
      zkManager.safeCreate(path, data, zkAcl, CreateMode.PERSISTENT,
          zkAcl, fencingNodePath);
    } catch(NodeExistsException e) {
      LOG.warn(NODEEXISTS_MSG, e);
    }
  }

  private static String getNodePath(String root, String nodeName) {
    return ZKCuratorManager.getNodePath(root, nodeName);
  }

  private static byte[] serializeObject(Object o) throws Exception {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos);) {
      oos.writeObject(o);
      oos.flush();
      baos.flush();
      return baos.toByteArray();
    }
  }

  private static Object deserializeObject(byte[] bytes) throws Exception {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
         ValidatingObjectInputStream ois = new ValidatingObjectInputStream(bais);) {
      ois.accept(LinkedList.class, LogMutation.class, HashMap.class, String.class);
      return ois.readObject();
    }
  }

  /**
   * Casts an object of type Object to type T. It is essential to emphasize,
   * that it is an unsafe operation.
   *
   * @param o Object to be cast from
   * @param <T> Type to cast to
   * @return casted object of type T
   * @throws ClassCastException
   */
  @SuppressWarnings("unchecked")
  private static <T> T unsafeCast(Object o) throws ClassCastException {
    return (T)o;
  }

  @Override
  public void close() throws IOException {
    closed = true;
    if (zkManager != null) {
      zkManager.close();
    }
  }
}
