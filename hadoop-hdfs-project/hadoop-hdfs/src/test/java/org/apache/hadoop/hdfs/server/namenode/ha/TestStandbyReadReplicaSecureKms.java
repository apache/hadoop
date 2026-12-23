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
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.io.OutputStream;
import java.io.File;
import java.nio.file.Files;
import java.security.PrivilegedExceptionAction;
import java.util.Arrays;
import java.util.EnumSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.kms.KMSClientProvider;
import org.apache.hadoop.crypto.key.kms.LoadBalancingKMSClientProvider;
import org.apache.hadoop.crypto.key.kms.server.MiniKMS;
import org.apache.hadoop.crypto.key.kms.server.KMSConfiguration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.ssl.KeyStoreTestUtil;
import org.apache.hadoop.security.authorize.AuthorizationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Kerberos KMS service/key ACLs with secured NN/JN/DN and keytab readers across HA. */
@Timeout(180)
public class TestStandbyReadReplicaSecureKms {
  private static final String KEY = "multidc-acl-key";
  private static final Path ZONE = new Path("/kms-acl-zone");
  private static final Path FILE = new Path(ZONE, "file");
  private final TestStandbyReadReplicaPagination fixture = new TestStandbyReadReplicaPagination();
  private UserGroupInformation allowed;
  private UserGroupInformation denied;
  private MiniKdc kdc;
  private String sslDirectory;
  private String keytab;
  @TempDir
  private java.nio.file.Path directory;
  private MiniKMS kms;
  private MiniDFSCluster cluster;
  private DistributedFileSystem administrator;
  private DistributedFileSystem allowedFs;
  private DistributedFileSystem deniedFs;
  private boolean readable;
  private boolean keyAcl;

  @BeforeEach
  public void start(TestInfo info) throws Exception {
    keyAcl = info.getTestMethod().orElseThrow().getName().contains("KeyAcl");
    File kdcDirectory = Files.createDirectory(directory.resolve("kdc")).toFile();
    kdc = new MiniKdc(MiniKdc.createConf(), kdcDirectory);
    kdc.start();
    File keytabFile = directory.resolve("services.keytab").toFile();
    kdc.createPrincipal(keytabFile, "hdfs/localhost", "HTTP/localhost",
        "kms-allowed", "kms-denied");
    keytab = keytabFile.getAbsolutePath();
    Configuration conf = new Configuration();
    conf.set("hadoop.security.authentication", "kerberos");
    conf.set("hadoop.security.auth_to_local", "DEFAULT");
    conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    UserGroupInformation.setConfiguration(conf);
    UserGroupInformation.loginUserFromKeytab("hdfs/localhost@" + kdc.getRealm(), keytab);
    allowed = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        "kms-allowed@" + kdc.getRealm(), keytab);
    denied = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        "kms-denied@" + kdc.getRealm(), keytab);
    assertTrue(UserGroupInformation.isSecurityEnabled());
    assertTrue(allowed.hasKerberosCredentials());
    assertTrue(denied.hasKerberosCredentials());
    assertEquals(UserGroupInformation.AuthenticationMethod.KERBEROS,
        allowed.getAuthenticationMethod());
    assertEquals(UserGroupInformation.AuthenticationMethod.KERBEROS,
        denied.getAuthenticationMethod());
    try (OutputStream output = Files.newOutputStream(directory.resolve("core-site.xml"))) {
      conf.writeXml(output);
    }
    Configuration kmsConf = new Configuration(false);
    kmsConf.set(KMSConfiguration.KEY_PROVIDER_URI,
        "jceks://file" + directory.resolve("kms.keystore").toUri().getPath());
    kmsConf.set("hadoop.kms.authentication.type", "kerberos");
    kmsConf.set("hadoop.kms.authentication.kerberos.keytab", keytab);
    kmsConf.set("hadoop.kms.authentication.kerberos.principal", "HTTP/localhost");
    kmsConf.set("hadoop.kms.authentication.kerberos.name.rules", "DEFAULT");
    try (OutputStream output = Files.newOutputStream(directory.resolve("kms-site.xml"))) {
      kmsConf.writeXml(output);
    }
    Configuration acls = new Configuration(false);
    acls.addResource("mini-kms-acls-default.xml");
    String admin = UserGroupInformation.getCurrentUser().getShortUserName();
    String permitted = admin + ",kms-allowed";
    acls.set("hadoop.kms.acl.GET", admin);
    if (keyAcl) {
      acls.set("key.acl." + KEY + ".MANAGEMENT", admin);
      acls.set("key.acl." + KEY + ".GENERATE_EEK", admin);
      acls.set("key.acl." + KEY + ".READ", admin);
      acls.set("key.acl." + KEY + ".DECRYPT_EEK", permitted);
    } else {
      acls.set("hadoop.kms.acl.DECRYPT_EEK", permitted);
    }
    try (OutputStream output = Files.newOutputStream(directory.resolve("kms-acls.xml"))) {
      acls.writeXml(output);
    }
    kms = new MiniKMS.Builder().setKmsConfDir(directory.toFile()).build();
    kms.start();
    String service = "hdfs/localhost@" + kdc.getRealm();
    conf.set(DFSConfigKeys.DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY, service);
    conf.set(DFSConfigKeys.DFS_NAMENODE_KEYTAB_FILE_KEY, keytab);
    conf.set(DFSConfigKeys.DFS_DATANODE_KERBEROS_PRINCIPAL_KEY, service);
    conf.set(DFSConfigKeys.DFS_DATANODE_KEYTAB_FILE_KEY, keytab);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_PRINCIPAL_KEY, service);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KEYTAB_FILE_KEY, keytab);
    conf.set(DFSConfigKeys.DFS_WEB_AUTHENTICATION_KERBEROS_PRINCIPAL_KEY,
        "HTTP/localhost@" + kdc.getRealm());
    conf.set("dfs.web.authentication.kerberos.keytab", keytab);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_KERBEROS_INTERNAL_SPNEGO_PRINCIPAL_KEY,
        "HTTP/localhost@" + kdc.getRealm());
    conf.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, true);
    conf.set("dfs.data.transfer.protection", "authentication");
    conf.set(DFSConfigKeys.DFS_HTTP_POLICY_KEY, "HTTPS_ONLY");
    conf.set(DFSConfigKeys.DFS_NAMENODE_HTTPS_ADDRESS_KEY, "localhost:0");
    conf.set(DFSConfigKeys.DFS_DATANODE_HTTPS_ADDRESS_KEY, "localhost:0");
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTPS_ADDRESS_KEY, "localhost:0");
    sslDirectory = KeyStoreTestUtil.getClasspathDir(TestStandbyReadReplicaSecureKms.class);
    KeyStoreTestUtil.setupSSLConfig(directory.toString(), sslDirectory, conf, false);
    conf.set(DFSConfigKeys.DFS_CLIENT_HTTPS_KEYSTORE_RESOURCE_KEY,
        KeyStoreTestUtil.getClientSSLConfigFileName());
    conf.set(DFSConfigKeys.DFS_SERVER_HTTPS_KEYSTORE_RESOURCE_KEY,
        KeyStoreTestUtil.getServerSSLConfigFileName());
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH,
        KMSClientProvider.SCHEME_NAME + "://"
            + kms.getKMSUrl().toExternalForm().replace("://", "@"));
    conf.setInt(CommonConfigurationKeysPublic.KMS_CLIENT_TIMEOUT_SECONDS, 2);
    conf.setInt(CommonConfigurationKeysPublic.KMS_CLIENT_FAILOVER_MAX_RETRIES_KEY, 0);
    fixture.start(info, conf);
    cluster = fixture.clusterForAclTests();
    administrator = fixture.filesystemForAclTests();
    readable = fixture.readableForAclTests();
    assertEquals("standby", cluster.getNamesystem(2).getHAState());
    for (int i = 0; i < 3; i++) {
      assertEquals("kerberos", cluster.getNameNode(i).getConf()
          .get("hadoop.security.authentication"));
      assertTrue(!cluster.getNameNode(i).getConf()
          .getBoolean("ipc.client.fallback-to-simple-auth-allowed", true));
    }
    DFSTestUtil.createKey(KEY, cluster, 0, conf);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      try {
        if (allowedFs != null) {
          allowedFs.close();
        }
      } finally {
        if (deniedFs != null) {
          deniedFs.close();
        }
      }
    } finally {
      try {
        fixture.stop();
      } finally {
        try {
          if (kms != null) {
            kms.stop();
          }
        } finally {
          if (allowed != null) {
            allowed.logoutUserFromKeytab();
          }
          if (denied != null) {
            denied.logoutUserFromKeytab();
          }
          if (kdc != null) {
            kdc.stop();
          }
          UserGroupInformation.reset();
          if (sslDirectory != null) {
            KeyStoreTestUtil.cleanupSSLConfig(directory.toString(), sslDirectory);
          }
        }
      }
    }
  }

  @Test
  public void testServiceAclCurrentLocal() throws Exception {
    assertAcl(true);
  }

  @Test
  public void testServiceAclLaggingLocal() throws Exception {
    assertAcl(false);
  }

  @Test
  public void testServiceAclBaseline() throws Exception {
    assertAcl(false);
  }

  @Test
  public void testKeyAclCurrentLocal() throws Exception {
    assertAcl(true);
  }

  @Test
  public void testKeyAclLaggingLocal() throws Exception {
    assertAcl(false);
  }

  @Test
  public void testKeyAclBaseline() throws Exception {
    assertAcl(false);
  }

  private DistributedFileSystem reader(UserGroupInformation subject) throws Exception {
    Configuration conf = new Configuration(administrator.getConf());
    conf.set(HdfsClientConfigKeys.DFS_CLIENT_CONTEXT,
        "kms-acl-" + directory.getFileName() + "-" + subject.getShortUserName());
    return subject.doAs((PrivilegedExceptionAction<DistributedFileSystem>)
        () -> (DistributedFileSystem) FileSystem.newInstance(administrator.getUri(), conf));
  }

  private void metadata(UserGroupInformation subject, DistributedFileSystem fs, int target)
      throws Exception {
    subject.doAs((PrivilegedExceptionAction<Void>) () -> {
      LocatedBlocks blocks = fs.getClient().getNamenode()
          .getBlockLocations(FILE.toString(), 0, Long.MAX_VALUE);
      assertEquals(3, blocks.locatedBlockCount());
      assertEquals(KEY, blocks.getFileEncryptionInfo().getKeyName());
      fixture.assertReaderTarget(fs, target);
      return null;
    });
  }

  private void deniedRead(int target) throws Exception {
    metadata(denied, deniedFs, target);
    AuthorizationException failure = assertThrows(AuthorizationException.class,
        () -> denied.doAs((PrivilegedExceptionAction<byte[]>)
            () -> DFSTestUtil.readFileBuffer(deniedFs, FILE)));
    assertTrue(failure.getMessage().contains("kms-denied"), failure.toString());
    assertTrue(failure.getMessage().contains("DECRYPT_EEK"), failure.toString());
    assertTrue(failure.getMessage().contains(keyAcl ? "ACL name" : "not allowed"),
        failure.toString());
    metadata(denied, deniedFs, target);
  }

  private void assertAcl(boolean currentLocal) throws Exception {
    byte[] bytes = new byte[8197];
    Arrays.fill(bytes, (byte) 43);
    administrator.mkdirs(ZONE);
    administrator.setPermission(ZONE, new FsPermission((short) 0755));
    new HdfsAdmin(administrator.getUri(), administrator.getConf()).createEncryptionZone(
        ZONE, KEY, EnumSet.of(CreateEncryptionZoneFlag.NO_TRASH));
    try (FSDataOutputStream stream = administrator.create(FILE, true, 4096, (short) 1, 4096)) {
      stream.write(bytes);
    }
    administrator.setPermission(FILE, new FsPermission((short) 0644));
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    fixture.tail(1, 0);
    fixture.tail(2, 0);
    cluster.triggerBlockReports();
    allowedFs = reader(allowed);
    deniedFs = reader(denied);
    KeyProvider allowedProvider = allowed.doAs((PrivilegedExceptionAction<KeyProvider>)
        () -> allowedFs.getClient().getKeyProvider());
    KeyProvider deniedProvider = denied.doAs((PrivilegedExceptionAction<KeyProvider>)
        () -> deniedFs.getClient().getKeyProvider());
    assertTrue(allowedProvider instanceof LoadBalancingKMSClientProvider);
    assertTrue(deniedProvider instanceof LoadBalancingKMSClientProvider);
    assertNotSame(allowedProvider, deniedProvider);
    Object allowedProxy = allowedFs.getClient().getNamenode();
    Object deniedProxy = deniedFs.getClient().getNamenode();
    int target = readable ? 2 : 0;
    deniedRead(target);
    metadata(allowed, allowedFs, target);
    assertArrayEquals(bytes, allowed.doAs((PrivilegedExceptionAction<byte[]>)
        () -> DFSTestUtil.readFileBuffer(allowedFs, FILE)));
    deniedRead(target);
    fixture.switchActive(currentLocal, false);
    target = readable && currentLocal ? 2 : 1;
    metadata(allowed, allowedFs, target);
    assertArrayEquals(bytes, allowed.doAs((PrivilegedExceptionAction<byte[]>)
        () -> DFSTestUtil.readFileBuffer(allowedFs, FILE)));
    deniedRead(target);
    assertArrayEquals(bytes, allowed.doAs((PrivilegedExceptionAction<byte[]>)
        () -> DFSTestUtil.readFileBuffer(allowedFs, FILE)));
    assertSame(allowedProxy, allowedFs.getClient().getNamenode());
    assertSame(deniedProxy, deniedFs.getClient().getNamenode());
    assertSame(allowedProvider, allowed.doAs((PrivilegedExceptionAction<KeyProvider>)
        () -> allowedFs.getClient().getKeyProvider()));
    assertSame(deniedProvider, denied.doAs((PrivilegedExceptionAction<KeyProvider>)
        () -> deniedFs.getClient().getKeyProvider()));
    System.out.println("SECURE_KMS_HA_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " keyAcl=" + keyAcl + " kerberos=true hdfsMetadataAllowedBoth=true"
        + " decryptDenied=3 allowedByteReads=3 denialUserAndOperation=true"
        + " independentUserProviders=true noCrossUserCacheGrant=true sameReaders=true"
        + " blocks=3 roleChange=0to1");
  }
}
