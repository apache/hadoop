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

package org.apache.hadoop.security.token.delegation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.curator.framework.api.CreateBuilder;
import org.apache.curator.framework.api.ProtectACLCreateModeStatPathAndBytesable;
import org.apache.curator.framework.listen.ListenerManager;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenSecretManager.DelegationTokenInformation;
import org.apache.hadoop.security.token.delegation.web.DelegationTokenIdentifier;
import org.apache.hadoop.security.token.delegation.web.DelegationTokenManager;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.test.LambdaTestUtils;
import org.apache.hadoop.util.ExitUtil;
import org.apache.hadoop.util.Time;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.auth.DigestAuthenticationProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(300)
public class TestZKDelegationTokenSecretManager {
  private static final Logger LOG =
      LoggerFactory.getLogger(TestZKDelegationTokenSecretManager.class);

  protected static final int TEST_RETRIES = 2;

  protected static final int RETRY_COUNT = 5;

  protected static final int RETRY_WAIT = 1000;

  protected static final long DAY_IN_SECS = 86400;

  protected TestingServer zkServer;

  @BeforeEach
  public void setup() throws Exception {
    zkServer = new TestingServer();
    zkServer.start();
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (zkServer != null) {
      zkServer.close();
    }
  }

  /**
   * A token manager leaked past tearDown() would otherwise kill the JVM
   * when its remover thread loses the ZooKeeper connection;
   * checkNoTermination() turns the recorded termination into a test
   * failure instead.
   */
  @BeforeEach
  public void disableSystemExit() {
    ExitUtil.disableSystemExit();
  }

  /**
   * Runs as its own lifecycle method so that the ExitUtil state is checked
   * and reset even when tearDown() fails. A leaked remover thread that
   * terminates after this point is reported by the next test.
   */
  @AfterEach
  public void checkNoTermination() {
    ExitUtil.ExitException ee = ExitUtil.getFirstExitException();
    ExitUtil.resetFirstExitException();
    if (ee != null) {
      fail("ExitUtil.terminate was called", ee);
    }
  }

  protected Configuration getSecretConf(String connectString) {
    Configuration conf = new Configuration();
    conf.setBoolean(DelegationTokenManager.ENABLE_ZK_KEY, true);
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CONNECTION_STRING, connectString);
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH, "testPath");
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_AUTH_TYPE, "none");
    conf.setLong(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_SHUTDOWN_TIMEOUT, 100);
    // The token watcher propagates token znode changes into the local cache.
    // It is on by default, but set it explicitly: the forced-expiry path in
    // testNodesLoadedAfterRestart relies on it.
    conf.setBoolean(ZKDelegationTokenSecretManager.ZK_DTSM_TOKEN_WATCHER_ENABLED, true);
    conf.setLong(DelegationTokenManager.UPDATE_INTERVAL, DAY_IN_SECS);
    conf.setLong(DelegationTokenManager.MAX_LIFETIME, DAY_IN_SECS);
    conf.setLong(DelegationTokenManager.RENEW_INTERVAL, DAY_IN_SECS);
    conf.setLong(DelegationTokenManager.REMOVAL_SCAN_INTERVAL, DAY_IN_SECS);
    // Fail instead of hanging if the cache never initializes.
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CACHE_INIT_TIMEOUT, "10s");
    return conf;
  }

  @SuppressWarnings("unchecked")
  @Test
  @Order(1)
  public void testMultiNodeOperations() throws Exception {
      testMultiNodeOperationsImpl(false);
  }

  @Test
  @Order(2)
  public void testMultiNodeOperationsWithZeroRetry() throws Exception {
      testMultiNodeOperationsImpl(true);
  }

  public void testMultiNodeOperationsImpl(boolean setZeroRetry) throws Exception {
    for (int i = 0; i < TEST_RETRIES; i++) {
      DelegationTokenManager tm1 = null, tm2 = null;
      String connectString = zkServer.getConnectString();
      Configuration conf = getSecretConf(connectString);
      if (setZeroRetry) {
          conf.setInt(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_NUM_RETRIES, 0);
      }
      try {
        tm1 = new DelegationTokenManager(conf, new Text("bla"));
        tm1.init();
        tm2 = new DelegationTokenManager(conf, new Text("bla"));
        tm2.init();

        Token<DelegationTokenIdentifier> token =
            (Token<DelegationTokenIdentifier>) tm1.createToken(
                UserGroupInformation.getCurrentUser(), "foo");
        assertNotNull(token);
        tm2.verifyToken(token);
        tm2.renewToken(token, "foo");
        tm1.verifyToken(token);
        tm1.cancelToken(token, "foo");
        try {
          verifyTokenFail(tm2, token);
          fail("Expected InvalidToken");
        } catch (SecretManager.InvalidToken it) {
          // Ignore
        }

        token = (Token<DelegationTokenIdentifier>) tm2.createToken(
            UserGroupInformation.getCurrentUser(), "bar");
        assertNotNull(token);
        tm1.verifyToken(token);
        tm1.renewToken(token, "bar");
        tm2.verifyToken(token);
        tm2.cancelToken(token, "bar");
        try {
          verifyTokenFail(tm1, token);
          fail("Expected InvalidToken");
        } catch (SecretManager.InvalidToken it) {
          // Ignore
        }
      } finally {
        destroyIfNotNull(tm1, conf);
        destroyIfNotNull(tm2, conf);
      }
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  @Order(5)
  public void testNodeUpAferAWhile() throws Exception {
    for (int i = 0; i < TEST_RETRIES; i++) {
      String connectString = zkServer.getConnectString();
      Configuration conf = getSecretConf(connectString);
      DelegationTokenManager tm1 = null, tm2 = null, tm3 = null;
      try {
        tm1 = new DelegationTokenManager(conf, new Text("bla"));
        tm1.init();
        Token<DelegationTokenIdentifier> token1 =
            (Token<DelegationTokenIdentifier>) tm1.createToken(
                UserGroupInformation.getCurrentUser(), "foo");
        assertNotNull(token1);
        Token<DelegationTokenIdentifier> token2 =
            (Token<DelegationTokenIdentifier>) tm1.createToken(
                UserGroupInformation.getCurrentUser(), "bar");
        assertNotNull(token2);
        Token<DelegationTokenIdentifier> token3 =
            (Token<DelegationTokenIdentifier>) tm1.createToken(
                UserGroupInformation.getCurrentUser(), "boo");
        assertNotNull(token3);

        tm1.verifyToken(token1);
        tm1.verifyToken(token2);
        tm1.verifyToken(token3);

        // Cancel one token
        tm1.cancelToken(token1, "foo");

        // Start second node after some time..
        Thread.sleep(1000);
        tm2 = new DelegationTokenManager(conf, new Text("bla"));
        tm2.init();

        tm2.verifyToken(token2);
        tm2.verifyToken(token3);
        try {
          verifyTokenFail(tm2, token1);
          fail("Expected InvalidToken");
        } catch (SecretManager.InvalidToken it) {
          // Ignore
        }

        // Create a new token thru the new ZKDTSM
        Token<DelegationTokenIdentifier> token4 =
            (Token<DelegationTokenIdentifier>) tm2.createToken(
                UserGroupInformation.getCurrentUser(), "xyz");
        assertNotNull(token4);
        tm2.verifyToken(token4);
        tm1.verifyToken(token4);

        // Bring down tm2
        verifyDestroy(tm2, conf);
        tm2 = null;

        // Start third node after some time..
        Thread.sleep(1000);
        tm3 = new DelegationTokenManager(conf, new Text("bla"));
        tm3.init();

        tm3.verifyToken(token2);
        tm3.verifyToken(token3);
        tm3.verifyToken(token4);
        try {
          verifyTokenFail(tm3, token1);
          fail("Expected InvalidToken");
        } catch (SecretManager.InvalidToken it) {
          // Ignore
        }
      } finally {
        destroyIfNotNull(tm3, conf);
        destroyIfNotNull(tm1, conf);
        destroyIfNotNull(tm2, conf);
      }
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  @Order(6)
  public void testMultiNodeCompeteForSeqNum() throws Exception {
    DelegationTokenManager tm1 = null, tm2 = null;
    String connectString = zkServer.getConnectString();
    Configuration conf = getSecretConf(connectString);
    conf.setInt(
        ZKDelegationTokenSecretManager.ZK_DTSM_TOKEN_SEQNUM_BATCH_SIZE, 1000);
    try {
      tm1 = new DelegationTokenManager(conf, new Text("bla"));
      tm1.init();

      Token<DelegationTokenIdentifier> token1 =
          (Token<DelegationTokenIdentifier>) tm1.createToken(
              UserGroupInformation.getCurrentUser(), "foo");
      assertNotNull(token1);
      AbstractDelegationTokenIdentifier id1 =
          tm1.getDelegationTokenSecretManager().decodeTokenIdentifier(token1);
      assertEquals(1, id1.getSequenceNumber(), "Token seq should be the same");
      Token<DelegationTokenIdentifier> token2 =
          (Token<DelegationTokenIdentifier>) tm1.createToken(
              UserGroupInformation.getCurrentUser(), "foo");
      assertNotNull(token2);
      AbstractDelegationTokenIdentifier id2 =
          tm1.getDelegationTokenSecretManager().decodeTokenIdentifier(token2);
      assertEquals(2, id2.getSequenceNumber(), "Token seq should be the same");

      tm2 = new DelegationTokenManager(conf, new Text("bla"));
      tm2.init();

      Token<DelegationTokenIdentifier> token3 =
          (Token<DelegationTokenIdentifier>) tm2.createToken(
              UserGroupInformation.getCurrentUser(), "foo");
      assertNotNull(token3);
      AbstractDelegationTokenIdentifier id3 =
          tm2.getDelegationTokenSecretManager().decodeTokenIdentifier(token3);
      assertEquals(1001, id3.getSequenceNumber(), "Token seq should be the same");
      Token<DelegationTokenIdentifier> token4 =
          (Token<DelegationTokenIdentifier>) tm2.createToken(
              UserGroupInformation.getCurrentUser(), "foo");
      assertNotNull(token4);
      AbstractDelegationTokenIdentifier id4 =
          tm2.getDelegationTokenSecretManager().decodeTokenIdentifier(token4);
      assertEquals(1002, id4.getSequenceNumber(), "Token seq should be the same");
    } finally {
      destroyIfNotNull(tm1, conf);
      destroyIfNotNull(tm2, conf);
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  @Order(3)
  public void testRenewTokenSingleManager() throws Exception {
    for (int i = 0; i < TEST_RETRIES; i++) {
      DelegationTokenManager tm1 = null;
      String connectString = zkServer.getConnectString();
      Configuration conf = getSecretConf(connectString);
      try {
        tm1 = new DelegationTokenManager(conf, new Text("foo"));
        tm1.init();

        Token<DelegationTokenIdentifier> token =
            (Token<DelegationTokenIdentifier>)
            tm1.createToken(UserGroupInformation.getCurrentUser(), "foo");
        assertNotNull(token);
        tm1.renewToken(token, "foo");
        tm1.verifyToken(token);
      } finally {
        destroyIfNotNull(tm1, conf);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testExpiredCacheEntryAfterPeerRenewal(boolean watcherEnabled) throws Exception {
    Configuration conf = getSecretConf(zkServer.getConnectString());
    conf.setBoolean(ZKDelegationTokenSecretManager.ZK_DTSM_TOKEN_WATCHER_ENABLED, watcherEnabled);
    // Keep the remover from evicting the stale entry before verification.
    conf.setLong(DelegationTokenManager.REMOVAL_SCAN_INTERVAL,
        TimeUnit.MILLISECONDS.toSeconds(Long.MAX_VALUE));
    Text kind = new Text("bla");
    StartupHookSecretManager peer = new StartupHookSecretManager(conf, kind);
    StartupHookSecretManager verifier = new StartupHookSecretManager(conf, kind);
    try {
      peer.startThreads();
      DelegationTokenIdentifier id = new DelegationTokenIdentifier(
          kind, new Text("owner"), new Text("renewer"), null);
      Token<DelegationTokenIdentifier> token = new Token<>(id, peer);
      long renewed = peer.renewToken(token, "renewer");

      verifier.startThreads();
      // Simulate a local cache that has not yet seen the renewal.
      verifier.currentTokens.put(id, new DelegationTokenInformation(0, token.getPassword()));
      verifier.verifyToken(id, token.getPassword());
      assertEquals(renewed, verifier.getTokenInfoFromMemory(id).getRenewDate());
    } finally {
      verifier.stopThreads();
      peer.stopThreads();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  @Order(9)
  public void testCancelTokenSingleManager() throws Exception {
    for (int i = 0; i < TEST_RETRIES; i++) {
      DelegationTokenManager tm1 = null;
      String connectString = zkServer.getConnectString();
      Configuration conf = getSecretConf(connectString);
      try {
        tm1 = new DelegationTokenManager(conf, new Text("foo"));
        tm1.init();

        Token<DelegationTokenIdentifier> token =
            (Token<DelegationTokenIdentifier>)
            tm1.createToken(UserGroupInformation.getCurrentUser(), "foo");
        assertNotNull(token);
        tm1.cancelToken(token, "foo");
        try {
          verifyTokenFail(tm1, token);
          fail("Expected InvalidToken");
        } catch (SecretManager.InvalidToken it) {
          it.printStackTrace();
        }
      } finally {
        destroyIfNotNull(tm1, conf);
      }
    }
  }

  @SuppressWarnings("rawtypes")
  protected void verifyDestroy(DelegationTokenManager tm, Configuration conf)
      throws Exception {
    tm.destroy();
    // wait for the pool to terminate
    long timeout =
        conf.getLong(
            ZKDelegationTokenSecretManager.ZK_DTSM_ZK_SHUTDOWN_TIMEOUT,
            ZKDelegationTokenSecretManager.ZK_DTSM_ZK_SHUTDOWN_TIMEOUT_DEFAULT);
    Thread.sleep(timeout * 3);
  }

  protected void destroyIfNotNull(DelegationTokenManager tm, Configuration conf)
      throws Exception {
    if (tm != null) {
      verifyDestroy(tm, conf);
    }
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  @Test
  @Order(7)
  public void testStopThreads() throws Exception {
    DelegationTokenManager tm1 = null;
    String connectString = zkServer.getConnectString();

    // let's make the update interval short and the shutdown interval
    // comparatively longer, so if the update thread runs after shutdown,
    // it will cause an error.
    final long updateIntervalSeconds = 1;
    final long shutdownTimeoutMillis = updateIntervalSeconds * 1000 * 5;
    Configuration conf = getSecretConf(connectString);
    conf.setLong(DelegationTokenManager.UPDATE_INTERVAL, updateIntervalSeconds);
    conf.setLong(DelegationTokenManager.REMOVAL_SCAN_INTERVAL, updateIntervalSeconds);
    conf.setLong(DelegationTokenManager.RENEW_INTERVAL, updateIntervalSeconds);

    conf.setLong(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_SHUTDOWN_TIMEOUT, shutdownTimeoutMillis);
    try {
      tm1 = new DelegationTokenManager(conf, new Text("foo"));
      tm1.init();

      Token<DelegationTokenIdentifier> token =
          (Token<DelegationTokenIdentifier>)
          tm1.createToken(UserGroupInformation.getCurrentUser(), "foo");
      assertNotNull(token);
    } finally {
      if (tm1 != null) {
        tm1.destroy();
      }
    }
  }

  @Test
  public void testACLs() throws Exception {
    DelegationTokenManager tm1 = null;
    String connectString = zkServer.getConnectString();
    Configuration conf = getSecretConf(connectString);
    RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
    String userPass = "myuser:mypass";
    final ACL digestACL = new ACL(ZooDefs.Perms.ALL, new Id("digest",
      DigestAuthenticationProvider.generateDigest(userPass)));
    ACLProvider digestAclProvider = new ACLProvider() {
      @Override
      public List<ACL> getAclForPath(String path) { return getDefaultAcl(); }

      @Override
      public List<ACL> getDefaultAcl() {
        List<ACL> ret = new ArrayList<ACL>();
        ret.add(digestACL);
        return ret;
      }
    };

    CuratorFramework curatorFramework =
      CuratorFrameworkFactory.builder()
        .connectString(connectString)
        .retryPolicy(retryPolicy)
        .aclProvider(digestAclProvider)
        .authorization("digest", userPass.getBytes(StandardCharsets.UTF_8))
        .build();
    curatorFramework.start();
    ZKDelegationTokenSecretManager.setCurator(curatorFramework);
    try {
      tm1 = new DelegationTokenManager(conf, new Text("bla"));
      tm1.init();

      // check ACL
      String workingPath = conf.get(ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH);
      verifyACL(curatorFramework, "/" + workingPath, digestACL);
    } finally {
      if (tm1 != null) {
        tm1.destroy();
      }
      ZKDelegationTokenSecretManager.setCurator(null);
      curatorFramework.close();
    }
  }

  private void verifyACL(CuratorFramework curatorFramework,
      String path, ACL expectedACL) throws Exception {
    List<ACL> acls = curatorFramework.getACL().forPath(path);
    assertEquals(1, acls.size());
    assertEquals(expectedACL, acls.get(0));
  }

  // Since it is possible that there can be a delay for the cancel token message
  // initiated by one node to reach another node.. The second node can ofcourse
  // verify with ZK directly if the token that needs verification has been
  // cancelled but.. that would mean having to make an RPC call for every
  // verification request.
  // Thus, the eventual consistency tradef-off should be acceptable here...
  protected void verifyTokenFail(DelegationTokenManager tm,
      Token<DelegationTokenIdentifier> token) throws IOException,
      InterruptedException {
    verifyTokenFailWithRetry(tm, token, RETRY_COUNT);
  }

  private void verifyTokenFailWithRetry(DelegationTokenManager tm,
      Token<DelegationTokenIdentifier> token, int retryCount)
      throws IOException, InterruptedException {
    try {
      tm.verifyToken(token);
    } catch (SecretManager.InvalidToken er) {
      throw er;
    }
    if (retryCount > 0) {
      Thread.sleep(RETRY_WAIT);
      verifyTokenFailWithRetry(tm, token, retryCount - 1);
    }
  }

  @SuppressWarnings({ "unchecked" })
  @Test
  @Order(8)
  public void testNodesLoadedAfterRestart() throws Exception {
    final String connectString = zkServer.getConnectString();
    final Configuration conf = getSecretConf(connectString);
    final int removeScan = 1;
    // Set the remove scan interval to remove expired tokens
    conf.setLong(DelegationTokenManager.REMOVAL_SCAN_INTERVAL, removeScan);
    // Set the update interval to trigger background thread to run. The thread
    // is hard-coded to sleep at least 5 seconds.
    conf.setLong(DelegationTokenManager.UPDATE_INTERVAL, 5);
    // Set a generous token expire time so the token cannot expire while the
    // first manager shuts down and the second one starts. Expiry is forced
    // below, after the restarted manager is confirmed to have loaded the
    // token into memory, so the test does not depend on wall-clock timing.
    conf.setLong(DelegationTokenManager.RENEW_INTERVAL, 60);

    DelegationTokenManager tm =
        new DelegationTokenManager(conf, new Text("bla"));
    final Token<DelegationTokenIdentifier> token;
    final Token<DelegationTokenIdentifier> cancelled;
    try {
      tm.init();
      token = (Token<DelegationTokenIdentifier>) tm
          .createToken(UserGroupInformation.getCurrentUser(), "good");
      assertNotNull(token);
      cancelled = (Token<DelegationTokenIdentifier>) tm
          .createToken(UserGroupInformation.getCurrentUser(), "cancelled");
      assertNotNull(cancelled);
      tm.verifyToken(token);
      tm.verifyToken(cancelled);

      // Cancel one token, verify it's gone
      tm.cancelToken(cancelled, "cancelled");
      final AbstractDelegationTokenSecretManager sm =
          tm.getDelegationTokenSecretManager();
      final ZKDelegationTokenSecretManager zksm =
          (ZKDelegationTokenSecretManager) sm;
      final AbstractDelegationTokenIdentifier idCancelled =
          sm.decodeTokenIdentifier(cancelled);
      LOG.info("Waiting for the cancelled token to be removed");

      GenericTestUtils.waitFor(new Supplier<Boolean>() {
        @Override
        public Boolean get() {
          AbstractDelegationTokenSecretManager.DelegationTokenInformation dtinfo =
              zksm.getTokenInfo(idCancelled);
          return dtinfo == null;
        }
      }, 100, 5000);
    } finally {
      tm.destroy();
    }

    // Fake a restart which launches a new tm
    DelegationTokenManager restartedManager =
        new DelegationTokenManager(conf, new Text("bla"));
    try {
      restartedManager.init();
      final AbstractDelegationTokenSecretManager smNew =
          restartedManager.getDelegationTokenSecretManager();
      final ZKDelegationTokenSecretManager zksmNew =
          (ZKDelegationTokenSecretManager) smNew;

      // The cancelled token should be gone, and not loaded.
      AbstractDelegationTokenIdentifier id =
          smNew.decodeTokenIdentifier(cancelled);
      AbstractDelegationTokenSecretManager.DelegationTokenInformation dtinfo =
          zksmNew.getTokenInfo(id);
      assertNull(dtinfo, "canceled dt should be gone!");

      // The good token should be loaded by the time init() returns, and
      // removed after expiry.
      id = smNew.decodeTokenIdentifier(token);
      dtinfo = zksmNew.getTokenInfoFromMemory(id);
      assertNotNull(dtinfo, "good dt should be in memory!");

      // Force its expiry so the removal below does not depend on timing.
      final ZKDelegationTokenSecretManager zksm1 = zksmNew;
      final AbstractDelegationTokenIdentifier id1 = id;
      zksmNew.updateToken(id,
          new AbstractDelegationTokenSecretManager.DelegationTokenInformation(
              Time.now() - 1000, dtinfo.getPassword()));
      GenericTestUtils.waitFor(new Supplier<Boolean>() {
        @Override
        public Boolean get() {
          LOG.info("Waiting for the expired token to be removed...");
          return zksm1.getTokenInfo(id1) == null;
        }
      }, 1000, 30000);
    } finally {
      restartedManager.destroy();
    }
  }

  @Test
  public void testCreatingParentContainersIfNeeded() throws Exception {

    String connectString = zkServer.getConnectString();
    RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
    Configuration conf = getSecretConf(connectString);
    CuratorFramework curatorFramework =
        CuratorFrameworkFactory.builder()
        .connectString(connectString)
        .retryPolicy(retryPolicy)
        .build();
    curatorFramework.start();
    ZKDelegationTokenSecretManager.setCurator(curatorFramework);
    DelegationTokenManager tm1 = null;
    try {
      tm1 = new DelegationTokenManager(conf, new Text("foo"));

      // When the init method is called,
      // the ZKDelegationTokenSecretManager#startThread method will be called,
      // and the creatingParentContainersIfNeeded will be called to create the nameSpace.
      tm1.init();

      String workingPath = "/" + conf.get(ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH,
          ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH_DEAFULT) + "/ZKDTSMRoot";

      // Check if the created NameSpace exists.
      Stat stat = curatorFramework.checkExists().forPath(workingPath);
      assertNotNull(stat);
    } finally {
      if (tm1 != null) {
        tm1.destroy();
      }
      // Restore the default curator so later tests do not see a closed client.
      ZKDelegationTokenSecretManager.setCurator(null);
      curatorFramework.close();
    }
  }

  @Test
  @Order(4)
  public void testCreateNameSpaceRepeatedly() throws Exception {

    String connectString = zkServer.getConnectString();
    RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
    Configuration conf = getSecretConf(connectString);
    CuratorFramework curatorFramework =
        CuratorFrameworkFactory.builder().
        connectString(connectString).
        retryPolicy(retryPolicy).
        build();
    curatorFramework.start();

    try {
      String workingPath = "/" + conf.get(ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH,
          ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH_DEAFULT) + "/ZKDTSMRoot-Test";
      CreateBuilder createBuilder = curatorFramework.create();
      ProtectACLCreateModeStatPathAndBytesable<String> createModeStat =
          createBuilder.creatingParentContainersIfNeeded();
      createModeStat.forPath(workingPath);

      // Check if the created NameSpace exists.
      Stat stat = curatorFramework.checkExists().forPath(workingPath);
      assertNotNull(stat);

      // Repeated creation will throw NodeExists exception
      LambdaTestUtils.intercept(KeeperException.class,
          "KeeperErrorCode = NodeExists for "+workingPath,
          () -> createModeStat.forPath(workingPath));
    } finally {
      curatorFramework.close();
    }
  }

  @Test
  public void testMultipleInit() throws Exception {

    String connectString = zkServer.getConnectString();
    RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
    Configuration conf = getSecretConf(connectString);
    CuratorFramework curatorFramework =
        CuratorFrameworkFactory.builder()
            .connectString(connectString)
            .retryPolicy(retryPolicy)
            .build();
    curatorFramework.start();
    ZKDelegationTokenSecretManager.setCurator(curatorFramework);

    DelegationTokenManager tm1 = new DelegationTokenManager(conf, new Text("foo"));
    DelegationTokenManager tm2 = new DelegationTokenManager(conf, new Text("bar"));
    ExecutorService executorService = null;
    try {
      // When the init method is called,
      // the ZKDelegationTokenSecretManager#startThread method will be called,
      // and the creatingParentContainersIfNeeded will be called to create the nameSpace.
      executorService = Executors.newFixedThreadPool(2);

      Callable<Boolean> tm1Callable = () -> {
        tm1.init();
        return true;
      };
      Callable<Boolean> tm2Callable = () -> {
        tm2.init();
        return true;
      };
      List<Future<Boolean>> futures = executorService.invokeAll(
          Arrays.asList(tm1Callable, tm2Callable));
      for (Future<Boolean> future : futures) {
        assertTrue(future.get());
      }

      String workingPath = "/" + conf.get(ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH,
          ZKDelegationTokenSecretManager.ZK_DTSM_ZNODE_WORKING_PATH_DEAFULT) + "/ZKDTSMRoot";

      // Check if the created NameSpace exists.
      Stat stat = curatorFramework.checkExists().forPath(workingPath);
      assertNotNull(stat);
    } finally {
      if (executorService != null) {
        executorService.shutdownNow();
        executorService.awaitTermination(1, TimeUnit.SECONDS);
      }
      tm1.destroy();
      tm2.destroy();
      // Restore the default curator so later tests do not see a closed client.
      ZKDelegationTokenSecretManager.setCurator(null);
      curatorFramework.close();
    }
  }

  /**
   * A token canceled by a peer while this instance starts must not be
   * restored by an older copy that the starting thread applies.
   */
  @Test
  public void testPeerCancelDuringStartup() throws Exception {
    verifyPeerChangeDuringStartup(true);
  }

  /**
   * A token renewed by a peer while this instance starts must not get its
   * older renew date back from a copy that the starting thread applies.
   */
  @Test
  public void testPeerRenewDuringStartup() throws Exception {
    verifyPeerChangeDuringStartup(false);
  }

  @SuppressWarnings("unchecked")
  private void verifyPeerChangeDuringStartup(boolean cancel) throws Exception {
    Configuration conf = getSecretConf(zkServer.getConnectString());
    // Leave room for a renewal to move the renewal date forward.
    conf.setLong(DelegationTokenManager.MAX_LIFETIME, 2 * DAY_IN_SECS);
    Text kind = new Text("bla");
    DelegationTokenManager peer = new DelegationTokenManager(conf, kind);
    StartupHookSecretManager sm = null;
    try {
      peer.init();
      Token<DelegationTokenIdentifier> token =
          (Token<DelegationTokenIdentifier>) peer.createToken(
              UserGroupInformation.getCurrentUser(), "renewer");
      DelegationTokenIdentifier id = (DelegationTokenIdentifier) peer
          .getDelegationTokenSecretManager().decodeTokenIdentifier(token);
      long[] newRenewDate = new long[1];

      sm = new StartupHookSecretManager(conf, kind);
      final StartupHookSecretManager restarted = sm;
      // Change the token through the peer, then wait until the listener of
      // the starting instance has applied the change.
      Callable<Void> peerChange = () -> {
        if (cancel) {
          peer.cancelToken(token, "renewer");
          GenericTestUtils.waitFor(
              () -> restarted.getTokenInfoFromMemory(id) == null, 10, 10000);
        } else {
          Thread.sleep(10);
          newRenewDate[0] = peer.renewToken(token, "renewer");
          GenericTestUtils.waitFor(() -> {
            AbstractDelegationTokenSecretManager.DelegationTokenInformation
                info = restarted.getTokenInfoFromMemory(id);
            return info != null && info.getRenewDate() == newRenewDate[0];
          }, 10, 10000);
        }
        return null;
      };
      // Runs if the starting thread applies a token itself, between reading
      // its bytes and putting it into memory.
      sm.startupHook = peerChange;
      sm.startThreads();
      if (sm.startupHook != null) {
        sm.startupHook = null;
        peerChange.call();
      }

      if (cancel) {
        assertNull(sm.getTokenInfoFromMemory(id),
            "cancelled dt should not be in memory");
        LambdaTestUtils.intercept(SecretManager.InvalidToken.class,
            () -> restarted.verifyToken(id, token.getPassword()));
      } else {
        assertEquals(newRenewDate[0],
            sm.getTokenInfoFromMemory(id).getRenewDate(),
            "renewed dt should keep the new renew date");
      }
    } finally {
      if (sm != null) {
        sm.stopThreads();
      }
      peer.destroy();
    }
  }

  /**
   * A start that times out waiting for the cache must fail, and release the
   * counters and caches it has already started.
   */
  @Test
  public void testCacheInitTimeoutReleasesResources() throws Exception {
    String connectString = zkServer.getConnectString();
    Configuration conf = getSecretConf(connectString);
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CACHE_INIT_TIMEOUT, "1s");
    CuratorFramework curatorFramework = CuratorFrameworkFactory.builder()
        .connectString(connectString)
        .retryPolicy(new ExponentialBackoffRetry(1000, 3))
        .build();
    curatorFramework.start();
    ZKDelegationTokenSecretManager.setCurator(curatorFramework);
    CountDownLatch unblock = new CountDownLatch(1);
    StartupHookSecretManager sm = null;
    try {
      sm = new StartupHookSecretManager(conf, new Text("bla"));
      ListenerManager<?, ?> connectionListeners =
          (ListenerManager<?, ?>) curatorFramework.getConnectionStateListenable();
      int listenersBefore = connectionListeners.size();
      // Cache listeners run on the client's single runSafe thread; keep it
      // busy so the cache never reports initialized.
      curatorFramework.runSafe(() -> {
        try {
          unblock.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });

      final StartupHookSecretManager starting = sm;
      IOException e = LambdaTestUtils.intercept(IOException.class,
          starting::startThreads);
      GenericTestUtils.assertExceptionContains(
          ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CACHE_INIT_TIMEOUT, e.getCause());
      assertFalse(sm.isRunning());
      // The counters and the cache watcher remove their connection
      // listeners when closed.
      assertEquals(listenersBefore, connectionListeners.size(),
          "counters and caches should be closed after a failed start");
    } finally {
      unblock.countDown();
      if (sm != null) {
        sm.stopThreads();
      }
      ZKDelegationTokenSecretManager.setCurator(null);
      curatorFramework.close();
    }
  }

  /**
   * Roots created before empty data was used carry Curator's default payload
   * (the local address); the listeners must not parse them.
   */
  @Test
  public void testRootPayloadNotParsed() throws Exception {
    String ns = "/testPath/ZKDTSMRoot";
    byte[] payload = "127.0.0.1".getBytes(StandardCharsets.UTF_8);
    try (CuratorFramework zk = CuratorFrameworkFactory.newClient(
        zkServer.getConnectString(), new ExponentialBackoffRetry(1000, 3))) {
      zk.start();
      zk.create().creatingParentsIfNeeded()
          .forPath(ns + "/ZKDTSMMasterKeyRoot", payload);
      zk.create().creatingParentsIfNeeded()
          .forPath(ns + "/ZKDTSMTokensRoot", payload);
    }
    GenericTestUtils.LogCapturer logs = GenericTestUtils.LogCapturer.captureLogs(
        LoggerFactory.getLogger(ZKDelegationTokenSecretManager.class));
    DelegationTokenManager tm = new DelegationTokenManager(
        getSecretConf(zkServer.getConnectString()), new Text("bla"));
    try {
      tm.init();
      assertFalse(logs.getOutput().contains("Error while processing Curator"),
          logs.getOutput());
    } finally {
      tm.destroy();
      logs.stopCapturing();
    }
  }

  @Test
  public void testNegativeCacheInitTimeoutRejected() throws Exception {
    Configuration conf = getSecretConf(zkServer.getConnectString());
    conf.set(ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CACHE_INIT_TIMEOUT, "-1");
    LambdaTestUtils.intercept(IllegalArgumentException.class,
        ZKDelegationTokenSecretManager.ZK_DTSM_ZK_CACHE_INIT_TIMEOUT,
        () -> new StartupHookSecretManager(conf, new Text("bla")));
  }

  /**
   * Runs a hook once when the starting thread applies a token itself.
   */
  private static final class StartupHookSecretManager
      extends ZKDelegationTokenSecretManager<DelegationTokenIdentifier> {
    private final Text tokenKind;
    private final Thread startingThread = Thread.currentThread();
    private volatile Callable<Void> startupHook;

    StartupHookSecretManager(Configuration conf, Text tokenKind) {
      super(conf);
      this.tokenKind = tokenKind;
    }

    @Override
    public DelegationTokenIdentifier createIdentifier() {
      return new DelegationTokenIdentifier(tokenKind);
    }

    @Override
    protected DelegationTokenIdentifier processTokenAddOrUpdate(byte[] data)
        throws IOException {
      Callable<Void> hook = startupHook;
      if (hook != null && Thread.currentThread() == startingThread) {
        startupHook = null;
        try {
          hook.call();
        } catch (Exception e) {
          throw new IOException(e);
        }
      }
      return super.processTokenAddOrUpdate(data);
    }
  }
}
