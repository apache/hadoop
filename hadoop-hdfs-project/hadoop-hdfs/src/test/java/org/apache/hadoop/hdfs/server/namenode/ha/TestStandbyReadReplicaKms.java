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

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.kms.KMSClientProvider;
import org.apache.hadoop.crypto.key.kms.LoadBalancingKMSClientProvider;
import org.apache.hadoop.crypto.key.kms.server.MiniKMS;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real HTTP KMS outage/restart, independently from NameNode HA routing. */
@Timeout(180)
public class TestStandbyReadReplicaKms {
  private static final String KEY = "multidc-kms-key";
  private static final Path ZONE = new Path("/kms-zone");
  private static final Path ENCRYPTED = new Path(ZONE, "file");
  private static final Path PLAIN = new Path("/plain-file");
  private final TestStandbyReadReplicaPagination fixture = new TestStandbyReadReplicaPagination();
  @TempDir
  private java.nio.file.Path directory;
  private MiniKMS kms;
  private MiniDFSCluster cluster;
  private DistributedFileSystem administrator;
  private DistributedFileSystem reader;
  private boolean readable;

  @BeforeEach
  public void start(TestInfo info) throws Exception {
    kms = new MiniKMS.Builder().setKmsConfDir(directory.toFile()).build();
    kms.start();
    Configuration conf = new Configuration();
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH,
        KMSClientProvider.SCHEME_NAME + "://"
            + kms.getKMSUrl().toExternalForm().replace("://", "@"));
    conf.setInt(CommonConfigurationKeysPublic.KMS_CLIENT_TIMEOUT_SECONDS, 1);
    conf.setInt(CommonConfigurationKeysPublic.KMS_CLIENT_FAILOVER_MAX_RETRIES_KEY, 0);
    fixture.start(info, conf);
    cluster = fixture.clusterForAclTests();
    administrator = fixture.filesystemForAclTests();
    readable = fixture.readableForAclTests();
    DFSTestUtil.createKey(KEY, cluster, 0, conf);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      try {
        if (reader != null) {
          reader.close();
        }
      } finally {
        fixture.stop();
      }
    } finally {
      if (kms != null) {
        kms.stop();
      }
    }
  }

  @Test
  public void testKmsOutageCurrentLocal() throws Exception {
    assertKmsOutage(true);
  }

  @Test
  public void testKmsOutageLaggingLocal() throws Exception {
    assertKmsOutage(false);
  }

  @Test
  public void testKmsOutageBaseline() throws Exception {
    assertKmsOutage(false);
  }

  private void write(Path path, byte[] bytes) throws Exception {
    try (FSDataOutputStream stream = administrator.create(path, true, 4096, (short) 1, 4096)) {
      stream.write(bytes);
    }
  }

  private void metadata(int target) throws Exception {
    LocatedBlocks blocks = reader.getClient().getNamenode()
        .getBlockLocations(ENCRYPTED.toString(), 0, Long.MAX_VALUE);
    fixture.assertReaderTarget(reader, target);
    assertEquals(3, blocks.locatedBlockCount());
    assertNotNull(blocks.getFileEncryptionInfo());
    assertEquals(KEY, blocks.getFileEncryptionInfo().getKeyName());
    assertEquals(ZONE.toString(), reader.getClient().getNamenode()
        .getEZForPath(ENCRYPTED.toString()).getPath());
    fixture.assertReaderTarget(reader, target);
  }

  private static boolean networkFailure(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof ConnectException || cause instanceof SocketTimeoutException) {
        return true;
      }
    }
    return false;
  }

  private void assertKmsOutage(boolean currentLocal) throws Exception {
    byte[] bytes = new byte[8197];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i * 37 + 5);
    }
    byte[] plain = Arrays.copyOf(bytes, 777);
    administrator.mkdirs(ZONE);
    new HdfsAdmin(administrator.getUri(), administrator.getConf()).createEncryptionZone(
        ZONE, KEY, EnumSet.of(CreateEncryptionZoneFlag.NO_TRASH));
    write(ENCRYPTED, bytes);
    write(PLAIN, plain);
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    fixture.tail(1, 0);
    fixture.tail(2, 0);
    cluster.triggerBlockReports();
    Configuration conf = new Configuration(administrator.getConf());
    conf.set(HdfsClientConfigKeys.DFS_CLIENT_CONTEXT, "kms-reader-" + directory.getFileName());
    reader = (DistributedFileSystem) FileSystem.newInstance(administrator.getUri(), conf);
    KeyProvider provider = reader.getClient().getKeyProvider();
    assertTrue(provider instanceof LoadBalancingKMSClientProvider);
    for (int i = 0; i < 3; i++) {
      assertTrue(provider != cluster.getNamesystem(i).getProvider());
    }
    Object proxy = reader.getClient().getNamenode();
    metadata(readable ? 2 : 0);
    assertArrayEquals(bytes, DFSTestUtil.readFileBuffer(reader, ENCRYPTED));
    try (FSDataInputStream opened = reader.open(ENCRYPTED)) {
      byte[] prefix = new byte[513];
      opened.readFully(prefix);
      assertArrayEquals(Arrays.copyOf(bytes, 513), prefix);
      fixture.switchActive(currentLocal, false);
      int target = readable && currentLocal ? 2 : 1;
      metadata(target);
      assertArrayEquals(bytes, DFSTestUtil.readFileBuffer(reader, ENCRYPTED));
      int port = kms.getKMSUrl().getPort();
      String url = kms.getKMSUrl().toExternalForm();
      kms.stop();
      metadata(target);
      long started = System.nanoTime();
      IOException failure = assertThrows(IOException.class,
          () -> DFSTestUtil.readFileBuffer(reader, ENCRYPTED));
      long failedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
      assertTrue(networkFailure(failure), failure.toString());
      assertTrue(failedMs < 10000, "KMS failure exceeded test bound: " + failedMs);
      metadata(target);
      assertArrayEquals(plain, DFSTestUtil.readFileBuffer(reader, PLAIN));
      byte[] remainder = new byte[bytes.length - 513];
      opened.readFully(remainder);
      assertArrayEquals(Arrays.copyOfRange(bytes, 513, bytes.length), remainder);
      kms = new MiniKMS.Builder().setKmsConfDir(directory.toFile()).setPort(port).build();
      kms.start();
      assertEquals(url, kms.getKMSUrl().toExternalForm());
      assertSame(provider, reader.getClient().getKeyProvider());
      assertArrayEquals(bytes, DFSTestUtil.readFileBuffer(reader, ENCRYPTED));
      metadata(target);
      assertSame(proxy, reader.getClient().getNamenode());
      System.out.println("KMS_HA_PROOF readable=" + readable + " localCurrent=" + currentLocal
          + " kmsHttp=true independentClientContext=true metadataDuringOutage=true"
          + " freshOpenNetworkFailure=true failureMs=" + failedMs
          + " plainReadDuringOutage=true openedStreamContinues=true"
          + " restartedSameEndpoint=true sameProviderAndReader=true recoveredBytes=true"
          + " blocks=3 roleChange=0to1");
    }
  }
}
