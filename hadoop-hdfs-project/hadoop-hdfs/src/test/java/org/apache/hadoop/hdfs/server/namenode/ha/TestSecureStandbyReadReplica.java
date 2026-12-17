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

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.FsAction;
import static org.apache.hadoop.fs.permission.AclEntryScope.ACCESS;
import static org.apache.hadoop.fs.permission.AclEntryType.USER;
import static org.apache.hadoop.fs.permission.AclEntryType.GROUP;
import static org.apache.hadoop.fs.permission.AclEntryType.MASK;
import static org.apache.hadoop.fs.permission.AclEntryType.OTHER;
import static org.apache.hadoop.hdfs.server.namenode.AclTestHelpers.aclEntry;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.BlockReader;
import org.apache.hadoop.hdfs.client.AutonomousReadSessionClient;
import org.apache.hadoop.hdfs.NameNodeProxiesClient;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionTestSupport;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.ipc.Client;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferTestCase;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.hdfs.server.namenode.TestAutonomousReadStaticSecurity;
import org.apache.hadoop.hdfs.security.token.delegation.DelegationTokenIdentifier;
import org.apache.hadoop.http.HttpServer2;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.AuthenticationFilterInitializer;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.Groups;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real Kerberos and token-only RPC against an electable readable Standby. */
@Timeout(120)
public class TestSecureStandbyReadReplica extends SaslDataTransferTestCase {
  private Configuration conf;
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem admin;

  @BeforeEach
  public void startCluster(TestInfo testInfo) throws Exception {
    Groups.reset();
    conf = createSecureConfig("authentication");
    String method = testInfo.getTestMethod().orElseThrow().getName();
    if (method.equals("testAutonomousSessionOnActuallyIsolatedSecureStandby")
        || method.equals("testAutomaticExactCutUnderWritesThenIsolation")
        || method.equals("testExactCutDoesNotLimitPromotionCatchup")
        || method.equals("testIsolatedSessionBlockGrants")) {
      conf.set("hadoop.rpc.protection", "integrity");
      conf.setBoolean("hadoop.security.authorization", false);
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_STATIC_SECURITY_ENABLED_KEY, true);
      conf.setBoolean("dfs.namenode.autonomous.reads.sessions.enabled", true);
      conf.setLong("dfs.namenode.autonomous.reads.sessions.max.proof.age.ms", 120000);
      conf.setBoolean("dfs.namenode.autonomous.reads.monitor.enabled", true);
      conf.setBoolean("dfs.namenode.autonomous.reads.monitor.allow-isolated", true);
      conf.setLong("dfs.namenode.autonomous.reads.monitor.interval.ms", 50);
      conf.setInt("dfs.namenode.autonomous.reads.monitor.rpc-timeout.ms", 200);
      conf.setInt("dfs.namenode.autonomous.reads.monitor.journal-budget.ms", 500);
      conf.setLong("dfs.namenode.autonomous.reads.monitor.proof-max-age.ms", 120000);
      conf.setLong("dfs.namenode.autonomous.reads.monitor.minimum-isolation.ms", 50);
      conf.setBoolean(DFSConfigKeys.DFS_HA_TAILEDITS_INPROGRESS_KEY, true);
      conf.set("hadoop.user.group.static.mapping.overrides",
          getUserPrincipal().split("[/@]", 2)[0] + "=readers;"
              + getHdfsPrincipal().split("[/@]", 2)[0] + "=supergroup;");
    }
    if (method.equals("testStaticSecurityBoundaryAttestation")) {
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, true);
      conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_STATIC_SECURITY_ENABLED_KEY, true);
      conf.setBoolean("hadoop.security.authorization", false);
      conf.setInt("ipc.client.rpc-timeout.ms", 1000);
      conf.set("hadoop.user.group.static.mapping.overrides", "known-static-user=readers,analysts;");
    }
    if (method.equals("testExpiredTokenRejectedOnFreshConnection")) {
      conf.setLong(DFSConfigKeys.DFS_NAMENODE_DELEGATION_TOKEN_RENEW_INTERVAL_KEY,
          2000);
    }
    if (method.equals("testTokensSurviveReplicatedMasterKeyRotation")) {
      conf.setLong(DFSConfigKeys.DFS_NAMENODE_DELEGATION_KEY_UPDATE_INTERVAL_KEY,
          1000);
    }
    if (method.equals("testIsolatedSessionBlockGrants")) {
      conf.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, 512);
      conf.setLong("dfs.namenode.autonomous.reads.sessions.clock.skew.ms", 50);
      conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/default-rack=dc2");
      conf.setBoolean("dfs.datanode.autonomous.reads.enabled", true);
      conf.set("dfs.data.transfer.protection", "integrity");
    }
    String spnego = getHdfsPrincipal().replace("hdfs/", "HTTP/");
    conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
        AuthenticationFilterInitializer.class.getName());
    conf.set("hadoop.http.authentication.type", "kerberos");
    conf.set("hadoop.http.authentication.kerberos.keytab", getHdfsKeytab());
    conf.set("hadoop.http.authentication.kerberos.principal", spnego);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KEYTAB_FILE_KEY, getHdfsKeytab());
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_PRINCIPAL_KEY, getHdfsPrincipal());
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_INTERNAL_SPNEGO_PRINCIPAL_KEY,
        spnego);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTPS_ADDRESS_KEY, "localhost:0");
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, true);
    conf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        300, TimeUnit.MILLISECONDS);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, true);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        10, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    // No ALWAYS_USE tokens shortcut: this cluster really requires Kerberos.
    UserGroupInformation.setConfiguration(conf);
    UserGroupInformation.loginUserFromKeytab(getHdfsPrincipal(), getHdfsKeytab());
    qjm = HATestUtil.setUpObserverCluster(conf, 1, 1, true);
    cluster = qjm.getDfsCluster();
    cluster.transitionToStandby(2);
    cluster.getNamesystem(1).getEditLogTailer().stop();
    if (!method.equals("testAutomaticExactCutUnderWritesThenIsolation")
        && !method.equals("testExactCutDoesNotLimitPromotionCatchup")
        && !method.equals("testIsolatedSessionBlockGrants")) {
      cluster.getNamesystem(2).getEditLogTailer().stop();
    }
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, true);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + "." + ns, "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    if (method.equals("testStaticSecurityBoundaryAttestation")) {
      // Servers initially offer auth only; the ordinary client warms an auth-only connection.
      conf.set("hadoop.rpc.protection", "authentication,integrity,privacy");
    }
    admin = newReader();
  }

  private DistributedFileSystem newReader() throws Exception {
    return HATestUtil.configureObserverReadFs(cluster, conf,
        ObserverReadProxyProvider.class, true);
  }

  private void assertSentTo(DistributedFileSystem reader, int index) throws Exception {
    assertTrue(HATestUtil.isSentToAnyOfNameNodes(reader, cluster, index));
  }

  @AfterEach
  public void stopCluster() throws Exception {
    try {
      if (admin != null) {
        admin.close();
      }
    } finally {
      try {
        if (qjm != null) {
          qjm.shutdown();
        }
      } finally {
        UserGroupInformation.reset();
        Groups.reset();
      }
    }
  }

  @Test
  public void testStaticSecurityBoundaryAttestation() throws Exception {
    AutonomousReadBoundary first = admin.getClient().getNamenode()
        .getAutonomousReadBoundary("secure-static-first", 0);
    assertTrue(first.getStaticSecurityDigest() != null
        && first.getStaticSecurityDigest().matches("[0-9a-f]{64}"));
    assertTrue(UserGroupInformation.getStaticGroupMappingsSnapshot()
        .containsKey("known-static-user"));
    long incompatibleStarted = Time.monotonicNow();
    assertThrows(IOException.class, () -> TestAutonomousReadStaticSecurity.protectedDigest(conf,
        cluster.getNameNode(0).getNameNodeAddress(), UserGroupInformation.getLoginUser(),
        first.getBlockPoolId()));
    assertTrue(Time.monotonicNow() - incompatibleStarted < 5000,
        "Incompatible QOP must fail without native SASL retry/backoff");
    cluster.getConfiguration(1).set("hadoop.rpc.protection", "integrity,authentication");
    cluster.restartNameNode(1);
    cluster.rollEditLogAndTail(0);
    cluster.transitionToStandby(0);
    cluster.transitionToActive(1);
    AutonomousReadBoundary successor = admin.getClient().getNamenode()
        .getAutonomousReadBoundary("secure-static-successor", first.getSyncedTxId());
    assertEquals(first.getStaticSecurityDigest(), successor.getStaticSecurityDigest());
    assertTrue(successor.getWriterEpoch() > first.getWriterEpoch());
    assertEquals(first.getStaticSecurityDigest(), TestAutonomousReadStaticSecurity.protectedDigest(
        conf, cluster.getNameNode(1).getNameNodeAddress(), UserGroupInformation.getLoginUser(),
        successor.getBlockPoolId()));
    Configuration privacyOnly = new Configuration(conf);
    privacyOnly.set("hadoop.rpc.protection", "privacy");
    assertThrows(IOException.class, () -> TestAutonomousReadStaticSecurity.protectedDigest(
        privacyOnly, cluster.getNameNode(1).getNameNodeAddress(),
        UserGroupInformation.getLoginUser(), successor.getBlockPoolId()));
    assertEquals("privacy", privacyOnly.get("hadoop.rpc.protection"));
  }

  private ClientProtocol sessionEndpoint(UserGroupInformation user, Configuration config)
      throws IOException {
    return NameNodeProxiesClient.createProxyWithAlignmentContext(
        cluster.getNameNode(2).getNameNodeAddress(), config, user, false, null, null);
  }

  private static AutonomousReadSession sameCall(ClientProtocol proxy, int callId, int retry,
      long lifetime, long proofAge) throws IOException {
    Client.setCallIdAndRetryCount(callId, retry, null);
    try {
      return proxy.openAutonomousReadSession(true, true, 0, 0, lifetime, proofAge);
    } finally {
      Client.setCallIdAndRetryCountUnprotected(null, 0, null);
    }
  }

  @Test
  public void testExactCutDoesNotLimitPromotionCatchup() throws Exception {
    FSNamesystem local = cluster.getNamesystem(2);
    admin.createNewFile(new Path("/before-promotion"));
    long minimum = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(
        () -> AutonomousReadSessionTestSupport.atConfirmedCut(local, minimum), 50, 20000);
    try (AutonomousReadSessionTestSupport.BoundaryGate gate =
        AutonomousReadSessionTestSupport.holdBoundaryResponses(cluster.getNameNode(0))) {
      assertTrue(gate.await());
      Path pending = new Path("/written-after-last-proof");
      long cut = local.getFSImage().getLastAppliedTxId();
      try (DistributedFileSystem writer = cluster.getFileSystem(0)) {
        writer.create(pending).close();
      }
      long written = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
      assertTrue(written > cut);
      cluster.transitionToStandby(0);
      cluster.transitionToActive(2);
      assertTrue(local.getFSImage().getLastAppliedOrWrittenTxId() >= written);
      try (DistributedFileSystem promoted = cluster.getFileSystem(2)) {
        assertTrue(promoted.exists(pending), "Promotion must replay beyond autonomous anchor");
      }
    }
  }

  @Test
  public void testAutomaticExactCutUnderWritesThenIsolation() throws Exception {
    FSNamesystem local = cluster.getNamesystem(2);
    admin.createNewFile(new Path("/exact-cut-start"));
    long initial = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.atConfirmedCut(local, initial),
        50, 20000);
    long heldCut;
    try (AutonomousReadSessionTestSupport.BoundaryGate gate =
        AutonomousReadSessionTestSupport.holdBoundaryResponses(cluster.getNameNode(0))) {
      assertTrue(gate.await(), "A real active proof response must be held");
      GenericTestUtils.waitFor(
          () -> AutonomousReadSessionTestSupport.atConfirmedCut(local, initial), 50, 10000);
      heldCut = local.getFSImage().getLastAppliedTxId();
      try (DistributedFileSystem writer = cluster.getFileSystem(0)) {
        for (int i = 0; i < 20; i++) {
          writer.create(new Path("/beyond-confirmed-cut-" + i)).close();
        }
      }
      assertTrue(cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId() > heldCut);
      // Exercise multiple automatic tail periods while actual durable edits exist.
      Thread.sleep(2200);
      assertEquals(heldCut, local.getFSImage().getLastAppliedTxId(),
          "Periodic tailer must not cross the latest accepted active cut");
    }
    long written = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.atConfirmedCut(local, written),
        50, 20000);
    assertTrue(local.getFSImage().getLastAppliedTxId() > heldCut);
    cluster.shutdownNameNode(0);
    cluster.shutdownNameNode(1);
    qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
    qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
    GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.isolated(local), 50, 20000);
    UserGroupInformation user = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getUserPrincipal(), getUserKeyTab());
    ClientProtocol proxy = sessionEndpoint(user, new Configuration(conf));
    try {
      AutonomousReadSession session = proxy.openAutonomousReadSession(true, true,
          written, 0, 10000, 120000);
      assertEquals(local.getFSImage().getLastAppliedTxId(), session.getConfirmedTxId());
      proxy.closeAutonomousReadSession(session.getBlockPoolId(), session.getServerBootId(),
          session.getHandle());
    } finally {
      RPC.stopProxy(proxy);
      user.logoutUserFromKeytab();
    }
  }

  @Test
  public void testIsolatedSessionBlockGrants() throws Exception {
    Path allowed = new Path("/grants-allowed");
    Path denied = new Path("/grants-denied");
    Path empty = new Path("/grants-empty");
    Path unfinished = new Path("/grants-under-construction");
    DFSTestUtil.createFile(admin, allowed, 4096, 10000, 4096, (short) 1, 37);
    DFSTestUtil.createFile(admin, denied, 1024, (short) 1, 41);
    byte[] expected = DFSTestUtil.readFileBuffer(admin, allowed);
    admin.setPermission(allowed, new FsPermission((short) 0644));
    admin.setPermission(denied, new FsPermission((short) 0000));
    admin.create(empty).close();
    prepareSessionAclFiles();
    admin.allowSnapshot(new Path("/"));
    admin.createSnapshot(new Path("/"), "isolation-cut");
    org.apache.hadoop.fs.FSDataOutputStream pending = admin.create(unfinished);
    try {
      pending.write(5);
      pending.hflush();
      cluster.triggerBlockReports();
      long written = cluster.getNamesystem(0).getFSImage().getLastAppliedOrWrittenTxId();
      FSNamesystem local = cluster.getNamesystem(2);
      GenericTestUtils.waitFor(
          () -> AutonomousReadSessionTestSupport.atConfirmedCut(local, written), 50, 20000);
      // No manufactured proof or controller state: remove actual remote NN/JN reachability.
      cluster.shutdownNameNode(0);
      cluster.shutdownNameNode(1);
      qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.isolated(local), 50, 20000);
      UserGroupInformation user = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
          getUserPrincipal(), getUserKeyTab());
      Configuration enabled = new Configuration(conf);
      enabled.setBoolean(AutonomousReadSessionClient.ENABLED_KEY, true);
      enabled.setBoolean(AutonomousReadSessionClient.STALE_AUTHORIZATION_KEY, true);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "max.proof.age.ms", 120000);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 30000);
      try (AutonomousReadSessionClient client = AutonomousReadSessionClient.connect(enabled,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        assertSessionFileReads(client, allowed, denied, empty, unfinished, written, expected);
      }
      Configuration shortConfig = new Configuration(enabled);
      shortConfig.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 1500);
      try (AutonomousReadSessionClient shortClient = AutonomousReadSessionClient.connect(
          shortConfig, cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        shortClient.open(written, 0);
        try (java.io.InputStream stream = shortClient.openFile(allowed.toString(), "dc2", 3000)) {
          assertEquals(expected[0] & 0xff, stream.read());
          Thread.sleep(1600);
          byte[] remainder = stream.readNBytes(4095);
          org.junit.jupiter.api.Assertions.assertArrayEquals(
              java.util.Arrays.copyOfRange(expected, 1, 4096), remainder,
              "The already started block operation may complete after TTL");
          assertThrows(IOException.class, stream::read,
              "The next block operation must not start after original TTL");
        }
      }
      Configuration authOnly = new Configuration(enabled);
      authOnly.set("dfs.data.transfer.protection", "authentication");
      try (AutonomousReadSessionClient unsafe = AutonomousReadSessionClient.connect(authOnly,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        unsafe.open(written, 0);
        AutonomousReadBlock descriptor = unsafe.getBlock(allowed.toString(), 0, "dc2");
        assertThrows(IOException.class, () -> unsafe.openBlock(descriptor, 1000));
      }
      Configuration privacyOnly = new Configuration(enabled);
      privacyOnly.set("dfs.data.transfer.protection", "privacy");
      try (AutonomousReadSessionClient privateClient = AutonomousReadSessionClient.connect(
          privacyOnly, cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        privateClient.open(written, 0);
        AutonomousReadBlock descriptor = privateClient.getBlock(allowed.toString(), 0, "dc2");
        assertThrows(IOException.class, () -> privateClient.openBlock(descriptor, 1000),
            "Privacy-only must not downgrade to the integrity-only DataNode");
      }
      try (AutonomousReadSessionClient rejoining = AutonomousReadSessionClient.connect(enabled,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        rejoining.open(written, 0);
        rejoining.getBlock(allowed.toString(), 0, "dc2");
        qjm.getJournalCluster().restartJournalNode(0);
        GenericTestUtils.waitFor(() -> !AutonomousReadSessionTestSupport.isolated(local),
            50, 10000);
        assertThrows(IOException.class, () -> rejoining.getBlock(allowed.toString(), 0, "dc2"),
            "Restoring journal quorum revokes old isolation evidence before new grants");
      } finally {
        user.logoutUserFromKeytab();
      }
    } finally {
      // NN is intentionally unreachable; avoid a lease-close RPC to the stopped active.
      admin.getClient().closeAllFilesBeingWritten(true);
    }
  }

  private void prepareSessionAclFiles() throws Exception {
    String shortUser = getUserPrincipal().split("[/@]", 2)[0];
    for (String path : new String[]{"/grants-acl", "/grants-mask-deny"}) {
      Path file = new Path(path);
      DFSTestUtil.createFile(admin, file, 1024, (short) 1, 37);
      admin.setAcl(file, java.util.Arrays.asList(
          aclEntry(ACCESS, USER, FsAction.READ_WRITE),
          aclEntry(ACCESS, USER, shortUser, FsAction.READ),
          aclEntry(ACCESS, GROUP, FsAction.NONE),
          aclEntry(ACCESS, MASK, path.endsWith("mask-deny") ? FsAction.NONE : FsAction.READ),
          aclEntry(ACCESS, OTHER, FsAction.NONE)));
    }
    Path noTraverse = new Path("/grants-private-parent/data");
    DFSTestUtil.createFile(admin, noTraverse, 1024, (short) 1, 37);
    admin.setPermission(noTraverse, new FsPermission((short) 0644));
    admin.setPermission(noTraverse.getParent(), new FsPermission((short) 0700));
  }

  private void assertSessionFileReads(AutonomousReadSessionClient client, Path allowed,
      Path denied, Path empty, Path unfinished, long written, byte[] expected) throws Exception {
    AutonomousReadSession opened = client.open(written, 0);
    AutonomousReadBlock grant = client.getBlock(allowed.toString(), 0, "dc2");
    assertEquals(opened.getHandle(), grant.getSession().getHandle());
    assertEquals(opened.getConfirmedTxId(), grant.getSession().getConfirmedTxId());
    assertEquals(10000, grant.getFileLength());
    assertEquals(1, grant.getBlock().getLocations().length);
    assertEquals("/default-rack", grant.getBlock().getLocations()[0].getNetworkLocation());
    BlockTokenIdentifier token = new BlockTokenIdentifier();
    token.readFields(new DataInputStream(new ByteArrayInputStream(
        grant.getBlock().getBlockToken().getIdentifier())));
    assertTrue(token.isAutonomousRead());
    assertEquals(grant.getBlock().getBlock().getGenerationStamp(),
        token.getReadAtCutGenerationStamp());
    assertEquals(4096, token.getReadAtCutLength());
    byte[] actual = new byte[4096];
    try (BlockReader reader = client.openBlock(grant, 3000)) {
      reader.readFully(actual, 0, actual.length);
      assertEquals(-1, reader.read(new byte[1], 0, 1));
    }
    org.junit.jupiter.api.Assertions.assertArrayEquals(
        java.util.Arrays.copyOf(expected, 4096), actual,
        "Real isolated standby bytes must pass native SASL and captured-version checksums");
    try (java.io.InputStream stream = client.openFile(allowed.toString(), "dc2", 3000)) {
      byte[] streamed = stream.readAllBytes();
      org.junit.jupiter.api.Assertions.assertArrayEquals(expected, streamed);
    }
    try (org.apache.hadoop.fs.FSDataInputStream stream =
        new org.apache.hadoop.fs.FSDataInputStream(
            client.openFile(allowed.toString(), "dc2", 3000))) {
      stream.seek(4000);
      byte[] crossing = new byte[700];
      stream.readFully(crossing);
      org.junit.jupiter.api.Assertions.assertArrayEquals(
          java.util.Arrays.copyOfRange(expected, 4000, 4700), crossing);
      assertEquals(4700, stream.getPos());
      byte[] positioned = new byte[1300];
      stream.readFully(8000, positioned);
      org.junit.jupiter.api.Assertions.assertArrayEquals(
          java.util.Arrays.copyOfRange(expected, 8000, 9300), positioned);
      assertEquals(4700, stream.getPos());
      stream.seek(0);
      assertEquals(expected[0] & 0xff, stream.read());
      assertThrows(IOException.class, () -> stream.seek(-1));
      assertThrows(IOException.class, () -> stream.seek(10001));
    }
    try (java.io.InputStream stream = client.openFile(empty.toString(), "dc2", 3000)) {
      assertEquals(-1, stream.read());
    }
    try (java.io.InputStream acl = client.openFile("/grants-acl", "dc2", 3000)) {
      assertEquals(1024, acl.readAllBytes().length,
          "Named user READ ACL permits a file denied by ordinary owner/group/other bits");
    }
    assertThrows(IOException.class, () -> client.getBlock("/grants-mask-deny", 0, "dc2"));
    assertThrows(IOException.class,
        () -> client.getBlock("/grants-private-parent/data", 0, "dc2"));
    assertThrows(IOException.class,
        () -> client.getBlock("/.snapshot/isolation-cut/grants-allowed", 0, "dc2"));
    assertThrows(IOException.class,
        () -> client.getBlock("/.reserved/raw/grants-allowed", 0, "dc2"));
    long firstDeadline = token.getExpiryDate();
    Thread.sleep(100);
    AutonomousReadBlock repeated = client.getBlock(allowed.toString(), 17, "dc2");
    BlockTokenIdentifier next = new BlockTokenIdentifier();
    next.readFields(new DataInputStream(new ByteArrayInputStream(
        repeated.getBlock().getBlockToken().getIdentifier())));
    assertTrue(next.getExpiryDate() <= firstDeadline + 5,
        "Repeated grants must retain original TTL (5ms clock conversion allowance)");
    assertTrue(repeated.getSession().getRemainingMs() < grant.getSession().getRemainingMs());
    assertEquals(null, client.getBlock(empty.toString(), 0, "dc2").getBlock());
    assertEquals(null, client.getBlock(allowed.toString(), 10000, "dc2").getBlock());
    assertThrows(IOException.class, () -> client.getBlock(denied.toString(), 0, "dc2"));
    assertThrows(IOException.class, () -> client.getBlock(unfinished.toString(), 0, "dc2"));
    assertThrows(IOException.class, () -> client.getBlock(allowed.toString(), 0, "unknown"));
    try (java.io.InputStream old = client.openFile(allowed.toString(), "dc2", 3000)) {
      client.reconnect(cluster.getNameNode(2).getNameNodeAddress());
      client.open(written, 0);
      assertThrows(IOException.class, old::read,
          "A stream must not adopt a replacement session/cut");
    }
    client.observeMinimum(opened.getConfirmedTxId() + 1);
    assertThrows(IOException.class, () -> client.getBlock(allowed.toString(), 0, "dc2"));
  }

  @Test
  public void testAutonomousSessionOnActuallyIsolatedSecureStandby() throws Exception {
    admin.createNewFile(new Path("/session-preparation"));
    cluster.rollEditLogAndTail(0);
    AutonomousReadBoundary boundary = admin.getClient().getNamenode()
        .getAutonomousReadBoundary("native-session-preparation", 0);
    FSNamesystem local = cluster.getNamesystem(2);
    local.getEditLogTailer().doTailEdits();
    assertEquals(boundary.getSyncedTxId(), local.getFSImage().getLastAppliedTxId());
    GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.prepared(local,
        boundary.getSyncedTxId()), 50, 20000);
    UserGroupInformation user = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getUserPrincipal(), getUserKeyTab());
    Configuration clientConf = new Configuration(conf);
    clientConf.setInt("ipc.client.rpc-timeout.ms", 1000);
    clientConf.setInt("ipc.client.connect.max.retries.on.sasl", 0);
    ClientProtocol raw = sessionEndpoint(user, clientConf);
    ClientProtocol root = sessionEndpoint(UserGroupInformation.getLoginUser(), clientConf);
    try {
      assertThrows(IOException.class,
          () -> raw.openAutonomousReadSession(false, true, 0, 0, 10000, 120000));
      assertThrows(IOException.class,
          () -> raw.openAutonomousReadSession(true, false, 0, 0, 10000, 120000));
      assertThrows(IOException.class,
          () -> raw.openAutonomousReadSession(true, true, 0, 0, 10000, 120000));
      // Real transport loss, no injected controller observations or proof objects.
      cluster.shutdownNameNode(0);
      cluster.shutdownNameNode(1);
      qjm.getJournalCluster().getJournalNode(0).stopAndJoin(0);
      qjm.getJournalCluster().getJournalNode(1).stopAndJoin(0);
      GenericTestUtils.waitFor(() -> AutonomousReadSessionTestSupport.isolated(local), 50, 20000);
      int call = Client.nextCallId();
      AutonomousReadSession first = sameCall(raw, call, 0, 10000, 120000);
      AutonomousReadSession replay = sameCall(raw, call, 1, 10000, 120000);
      assertEquals(first.getHandle(), replay.getHandle());
      assertTrue(replay.getRemainingMs() <= first.getRemainingMs());
      assertTrue(first.isDegraded());
      assertEquals(boundary.getSyncedTxId(), first.getConfirmedTxId());
      assertThrows(IOException.class, () -> sameCall(root, call, 2, 10000, 120000));
      assertThrows(IOException.class, () -> root.closeAutonomousReadSession(first.getBlockPoolId(),
          first.getServerBootId(), first.getHandle()));
      assertThrows(IOException.class, () -> sameCall(raw, call, 2, 10000, 60000));
      assertEquals(first.getHandle(), sameCall(raw, call, 3, 10000, 120000).getHandle());
      raw.closeAutonomousReadSession(first.getBlockPoolId(), first.getServerBootId(),
          first.getHandle());
      raw.closeAutonomousReadSession(first.getBlockPoolId(), first.getServerBootId(),
          first.getHandle());
      assertThrows(IOException.class, () -> sameCall(raw, call, 4, 10000, 120000));
      int shortCall = Client.nextCallId();
      AutonomousReadSession shortScope = sameCall(raw, shortCall, 0, 500, 120000);
      Thread.sleep(650);
      assertThrows(IOException.class, () -> sameCall(raw, shortCall, 1, 500, 120000));
      raw.closeAutonomousReadSession(shortScope.getBlockPoolId(), shortScope.getServerBootId(),
          shortScope.getHandle());
      Configuration enabled = new Configuration(clientConf);
      enabled.setBoolean(AutonomousReadSessionClient.ENABLED_KEY, true);
      enabled.setBoolean(AutonomousReadSessionClient.STALE_AUTHORIZATION_KEY, true);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "max.proof.age.ms", 120000);
      enabled.setLong(AutonomousReadSessionClient.PREFIX + "lifetime.ms", 10000);
      try (AutonomousReadSessionClient client = AutonomousReadSessionClient.connect(enabled,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        AutonomousReadSession opened = client.open(0, 0);
        assertEquals(opened.getHandle(), client.open(0, 0).getHandle());
        client.reconnect(cluster.getNameNode(2).getNameNodeAddress());
        AutonomousReadSession reconnected = client.open(0, 0);
        assertEquals(opened.getBlockPoolId(), reconnected.getBlockPoolId());
        assertTrue(client.getMinimumTxId() >= opened.getConfirmedTxId());
        client.observeMinimum(Long.MAX_VALUE);
        client.reconnect(cluster.getNameNode(2).getNameNodeAddress());
        assertThrows(IOException.class, () -> client.open(0, 0));
        assertEquals(Long.MAX_VALUE, client.getMinimumTxId());
      }
      try (AutonomousReadSessionClient independent = AutonomousReadSessionClient.connect(enabled,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000)) {
        assertEquals(first.getConfirmedTxId(), independent.open(0, 0).getConfirmedTxId());
      }
      Configuration disabled = new Configuration(enabled);
      disabled.unset(AutonomousReadSessionClient.ENABLED_KEY);
      assertThrows(IOException.class, () -> AutonomousReadSessionClient.connect(disabled,
          cluster.getNameNode(2).getNameNodeAddress(), user, 1000));
    } finally {
      RPC.stopProxy(raw);
      RPC.stopProxy(root);
      user.logoutUserFromKeytab();
    }
  }

  @Test
  public void testKerberosReadAndPermissionCheck() throws Exception {
    assertThrows(IOException.class, () -> admin.getClient().getNamenode()
        .openAutonomousReadSession(true, true, 0, 0, 1000, 30000));
    Path file = new Path("/kerberos-data");
    DFSTestUtil.createFile(admin, file, 1024, (short) 1, 17);
    admin.setPermission(file, new FsPermission((short) 0644));
    cluster.rollEditLogAndTail(0);
    cluster.triggerBlockReports();
    UserGroupInformation user = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        getUserPrincipal(), getUserKeyTab());
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        assertEquals(1024, DFSTestUtil.readFileBuffer(reader, file).length);
        assertSentTo(reader, 2);
      }
      return null;
    });
    admin.setPermission(file, new FsPermission((short) 0600));
    cluster.rollEditLogAndTail(0);
    user.doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        assertThrows(AccessControlException.class,
            () -> DFSTestUtil.readFileBuffer(reader, file));
      }
      return null;
    });
  }

  private UserGroupInformation tokenUser(Token<DelegationTokenIdentifier> token) {
    UserGroupInformation user = UserGroupInformation.createRemoteUser("token-only");
    user.addToken(token);
    return user;
  }

  @Test
  public void testTokenReplicationRenewalAndCancellation() throws Exception {
    Token<DelegationTokenIdentifier> token = admin.getDelegationToken(
        UserGroupInformation.getLoginUser().getShortUserName());
    // New token is absent from both stopped replicas. Authentication must fall
    // back to Active rather than relaxing validation on the local replica.
    tokenUser(token).doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        reader.getFileStatus(new Path("/"));
        assertSentTo(reader, 0);
      }
      return null;
    });
    cluster.rollEditLogAndTail(0);
    tokenUser(token).doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        reader.getFileStatus(new Path("/"));
        assertSentTo(reader, 2);
      }
      return null;
    });
    assertTrue(token.renew(conf) > 0);
    token.cancel(conf);
    // Each fresh reader must first msync with Active, which knows cancellation,
    // even while the Standby's token cache has not tailed the cancellation yet.
    tokenUser(token).doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        assertThrows(IOException.class, () -> reader.getFileStatus(new Path("/")));
      }
      return null;
    });
    cluster.rollEditLogAndTail(0);
    assertThrows(IOException.class,
        () -> NameNodeAdapter.getDtSecretManager(cluster.getNamesystem(2))
        .retrievePassword(token.decodeIdentifier()));
  }

  @Test
  public void testTamperedTokenCannotAuthenticate() throws Exception {
    Token<DelegationTokenIdentifier> token = admin.getDelegationToken(
        UserGroupInformation.getLoginUser().getShortUserName());
    cluster.rollEditLogAndTail(0);
    byte[] password = token.getPassword().clone();
    password[0] ^= 1;
    Token<DelegationTokenIdentifier> invalid = new Token<>(token.getIdentifier(),
        password, token.getKind(), token.getService());
    tokenUser(invalid).doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        assertThrows(IOException.class, () -> reader.getFileStatus(new Path("/")));
      }
      return null;
    });
  }

  @Test
  public void testExpiredTokenRejectedOnFreshConnection() throws Exception {
    Token<DelegationTokenIdentifier> token = admin.getDelegationToken(
        UserGroupInformation.getLoginUser().getShortUserName());
    cluster.rollEditLogAndTail(0);
    long expiry = NameNodeAdapter.getDtSecretManager(cluster.getNamesystem(0))
        .getTokenExpiryTime(token.decodeIdentifier());
    GenericTestUtils.waitFor(() -> Time.now() > expiry, 20, 10000);
    assertThrows(IOException.class, () -> NameNodeAdapter
        .getDtSecretManager(cluster.getNamesystem(2))
        .retrievePassword(token.decodeIdentifier()));
    tokenUser(token).doAs((PrivilegedExceptionAction<Void>) () -> {
      try (DistributedFileSystem reader = newReader()) {
        assertThrows(IOException.class, () -> reader.getFileStatus(new Path("/")));
      }
      return null;
    });
  }

  @Test
  public void testTokensSurviveReplicatedMasterKeyRotation() throws Exception {
    Token<DelegationTokenIdentifier> before = admin.getDelegationToken(
        UserGroupInformation.getLoginUser().getShortUserName());
    int oldKey = before.decodeIdentifier().getMasterKeyId();
    // Wait for the actual manager timer; do not replace passwords or keys.
    GenericTestUtils.waitFor(() -> java.util.Arrays.stream(NameNodeAdapter
        .getDtSecretManager(cluster.getNamesystem(0)).getAllKeys())
        .anyMatch(key -> key.getKeyId() > oldKey), 20, 10000);
    Token<DelegationTokenIdentifier> after = admin.getDelegationToken(
        UserGroupInformation.getLoginUser().getShortUserName());
    assertTrue(after.decodeIdentifier().getMasterKeyId() > oldKey);
    // Stop rotation during the read assertions to avoid creating new state IDs
    // after manual tailing. Token validation remains enabled on the Standby.
    NameNodeAdapter.getDtSecretManager(cluster.getNamesystem(0)).stopThreads();
    cluster.rollEditLogAndTail(0);
    for (Token<DelegationTokenIdentifier> token : java.util.List.of(before, after)) {
      tokenUser(token).doAs((PrivilegedExceptionAction<Void>) () -> {
        try (DistributedFileSystem reader = newReader()) {
          reader.getFileStatus(new Path("/"));
          assertSentTo(reader, 2);
        }
        return null;
      });
    }
  }

}
