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

import java.nio.file.Files;
import java.util.Arrays;
import java.util.EnumSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.KeyProviderCryptoExtension;
import org.apache.hadoop.crypto.key.KeyProviderFactory;
import org.apache.hadoop.fs.BatchedRemoteIterator.BatchedEntries;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileEncryptionInfo;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.EncryptionZone;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Encryption metadata and bytes using independent JCEKS providers across HA. */
@Timeout(180)
public class TestStandbyReadReplicaEncryption {
  private static final String KEY = "multidc-test-key";
  private static final Path ZONE = new Path("/encrypted");
  private static final Path LIVE = new Path(ZONE, "file");
  private static final Path ROTATED = new Path(ZONE, "rotated");
  private final TestStandbyReadReplicaPagination fixture = new TestStandbyReadReplicaPagination();
  @TempDir
  private java.nio.file.Path directory;
  private MiniDFSCluster cluster;
  private DistributedFileSystem administrator;
  private DistributedFileSystem reader;
  private KeyProviderCryptoExtension clientProvider;
  private Configuration conf;
  private boolean readable;

  @BeforeEach
  public void start(TestInfo info) throws Exception {
    conf = new Configuration();
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH,
        "jceks://file" + directory.resolve("keys.jceks").toUri().getPath());
    fixture.start(info, conf);
    cluster = fixture.clusterForAclTests();
    administrator = fixture.filesystemForAclTests();
    readable = fixture.readableForAclTests();
    byte[] material = new byte[16];
    Arrays.fill(material, (byte) 17);
    for (int i = 0; i < 3; i++) {
      KeyProvider provider = cluster.getNamesystem(i).getProvider();
      assertNotNull(provider);
      provider.createKey(KEY, material, KeyProvider.options(conf).setBitLength(128));
      provider.flush();
    }
    administrator.getClient().setKeyProvider(cluster.getNamesystem(0).getProvider());
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (reader != null) {
        reader.close();
      }
      if (clientProvider != null) {
        clientProvider.close();
      }
    } finally {
      fixture.stop();
    }
  }

  @Test
  public void testEncryptedSnapshotCurrentLocal() throws Exception {
    assertEncryptedSnapshot(true);
  }

  @Test
  public void testEncryptedSnapshotLaggingLocal() throws Exception {
    assertEncryptedSnapshot(false);
  }

  @Test
  public void testEncryptedSnapshotBaseline() throws Exception {
    assertEncryptedSnapshot(false);
  }

  private static byte[] payload(int length, int salt) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (i * 31 + salt);
    }
    return bytes;
  }

  private void write(Path path, byte[] bytes) throws Exception {
    try (FSDataOutputStream stream = administrator.create(path, true, 4096, (short) 1, 4096)) {
      stream.write(bytes);
    }
  }

  private void tailInitial() throws Exception {
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    fixture.tail(1, 0);
    fixture.tail(2, 0);
    cluster.triggerBlockReports();
  }

  private FileEncryptionInfo encryption(Path path, int expected) throws Exception {
    LocatedBlocks blocks = reader.getClient().getNamenode()
        .getBlockLocations(path.toString(), 0, Long.MAX_VALUE);
    fixture.assertReaderTarget(reader, expected);
    assertEquals(3, blocks.locatedBlockCount());
    assertNotNull(blocks.getFileEncryptionInfo());
    assertEquals(KEY, blocks.getFileEncryptionInfo().getKeyName());
    return blocks.getFileEncryptionInfo();
  }

  private void assertEncryptedSnapshot(boolean currentLocal) throws Exception {
    byte[] oldBytes = payload(8197, 3);
    byte[] rotatedBytes = payload(8203, 7);
    byte[] replacement = payload(8211, 11);
    administrator.mkdirs(ZONE);
    new HdfsAdmin(administrator.getUri(), administrator.getConf()).createEncryptionZone(
        ZONE, KEY, EnumSet.of(CreateEncryptionZoneFlag.NO_TRASH));
    write(LIVE, oldBytes);
    administrator.allowSnapshot(ZONE);
    Path snapshot = new Path(administrator.createSnapshot(ZONE, "before"), "file");
    byte[] material = new byte[16];
    Arrays.fill(material, (byte) 29);
    for (int i = 0; i < 3; i++) {
      cluster.getNamesystem(i).getProvider().rollNewVersion(KEY, material);
      cluster.getNamesystem(i).getProvider().flush();
    }
    write(ROTATED, rotatedBytes);
    tailInitial();
    Configuration readerConf = new Configuration(administrator.getConf());
    readerConf.set(HdfsClientConfigKeys.DFS_CLIENT_CONTEXT,
        "encrypted-reader-" + directory.getFileName());
    reader = (DistributedFileSystem) FileSystem.newInstance(administrator.getUri(), readerConf);
    clientProvider = KeyProviderCryptoExtension.createKeyProviderCryptoExtension(
        KeyProviderFactory.getProviders(conf).get(0));
    reader.getClient().setKeyProvider(clientProvider);
    assertNotSameProvider();
    assertSame(clientProvider, reader.getClient().getKeyProvider());
    Object proxy = reader.getClient().getNamenode();
    int first = readable ? 2 : 0;
    zone(first);
    FileEncryptionInfo oldInfo = encryption(LIVE, first);
    FileEncryptionInfo rotatedInfo = encryption(ROTATED, first);
    assertNotEquals(oldInfo.getEzKeyVersionName(), rotatedInfo.getEzKeyVersionName());
    long originalId = cluster.getNamesystem(0).getFSDirectory().getINode(LIVE.toString()).getId();
    try (FSDataInputStream opened = reader.open(LIVE)) {
      byte[] firstBytes = new byte[513];
      opened.readFully(firstBytes);
      assertArrayEquals(Arrays.copyOf(oldBytes, 513), firstBytes);
      fixture.switchActive(currentLocal, false);
      assertTrue(administrator.delete(LIVE, false));
      write(LIVE, replacement);
      cluster.getNameNode(1).getRpcServer().rollEditLog();
      long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
      if (readable && currentLocal) {
        fixture.tail(2, 1);
      } else {
        assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
      }
      long replacementId = cluster.getNamesystem(1).getFSDirectory()
          .getINode(LIVE.toString()).getId();
      assertNotEquals(originalId, replacementId);
      assertEquals(originalId, cluster.getNamesystem(0).getFSDirectory()
          .getINode(LIVE.toString()).getId());
      assertEquals(readable && currentLocal ? replacementId : originalId,
          cluster.getNamesystem(2).getFSDirectory().getINode(LIVE.toString()).getId());
      cluster.triggerBlockReports();
      int target = readable && currentLocal ? 2 : 1;
      zone(target);
      FileEncryptionInfo newInfo = encryption(LIVE, target);
      FileEncryptionInfo snapshotInfo = encryption(snapshot, target);
      assertEquals(rotatedInfo.getEzKeyVersionName(), newInfo.getEzKeyVersionName());
      assertEquals(oldInfo.getEzKeyVersionName(), snapshotInfo.getEzKeyVersionName());
      assertArrayEquals(oldInfo.getEncryptedDataEncryptionKey(),
          snapshotInfo.getEncryptedDataEncryptionKey());
      assertFalse(Arrays.equals(oldInfo.getEncryptedDataEncryptionKey(),
          newInfo.getEncryptedDataEncryptionKey()));
      byte[] remainder = new byte[oldBytes.length - 513];
      opened.readFully(remainder);
      assertArrayEquals(Arrays.copyOfRange(oldBytes, 513, oldBytes.length), remainder);
      assertArrayEquals(replacement, DFSTestUtil.readFileBuffer(reader, LIVE));
      assertArrayEquals(oldBytes, DFSTestUtil.readFileBuffer(reader, snapshot));
      assertArrayEquals(rotatedBytes, DFSTestUtil.readFileBuffer(reader, ROTATED));
      Path raw = new Path("/.reserved/raw" + LIVE);
      byte[] ciphertext = DFSTestUtil.readFileBuffer(reader, raw);
      assertEquals(replacement.length, ciphertext.length);
      assertFalse(Arrays.equals(replacement, ciphertext));
      assertSame(proxy, reader.getClient().getNamenode());
      System.out.println("ENCRYPTION_HA_PROOF readable=" + readable + " localCurrent="
          + currentLocal + " required=" + required + " blocksPerFile=3"
          + " keyVersions=2 snapshotEdekPreserved=true replacementEdekChanged=true"
          + " staleOldInodeProven=true"
          + " openedStreamOldBytes=true freshOpenNewBytes=true snapshotOldBytes=true"
          + " rawCiphertextDiffers=true independentClientProvider=true zoneRpcs=true"
          + " sameReader=true roleChange=0to1");
    }
    assertTrue(Files.exists(directory.resolve("keys.jceks")));
  }

  private void zone(int target) throws Exception {
    EncryptionZone zone = reader.getClient().getNamenode().getEZForPath(LIVE.toString());
    fixture.assertReaderTarget(reader, target);
    assertEquals(ZONE.toString(), zone.getPath());
    assertEquals(KEY, zone.getKeyName());
    BatchedEntries<EncryptionZone> zones = reader.getClient().getNamenode().listEncryptionZones(-1);
    fixture.assertReaderTarget(reader, target);
    assertEquals(1, zones.size());
    assertEquals(zone.getId(), zones.get(0).getId());
    assertFalse(zones.hasMore());
  }

  private void assertNotSameProvider() {
    for (int i = 0; i < 3; i++) {
      assertFalse(clientProvider == cluster.getNamesystem(i).getProvider());
    }
  }
}
