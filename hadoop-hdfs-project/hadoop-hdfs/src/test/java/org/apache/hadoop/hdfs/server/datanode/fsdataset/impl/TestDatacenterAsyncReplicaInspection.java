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
package org.apache.hadoop.hdfs.server.datanode.fsdataset.impl;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Options.ChecksumOpt;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.FileIoProvider;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaEvidence;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real native bytes, checksums and force calls; not yet an async write/receipt RPC. */
@Timeout(90)
public class TestDatacenterAsyncReplicaInspection {
  @Test
  public void testStagedWriterChecksumsExcludeTailAtPartialChunk() throws Exception {
    byte[] raw = new byte[1025];
    Arrays.fill(raw, (byte) 73);
    Arrays.fill(raw, 513, raw.length, (byte) 19);
    byte[] prefix = Arrays.copyOf(raw, 513);
    for (DataChecksum.Type type : new DataChecksum.Type[]{
        DataChecksum.Type.CRC32, DataChecksum.Type.CRC32C}) {
      var checksum = DataChecksum.newDataChecksum(type, 512);
      var bytes = new ByteArrayOutputStream();
      try (var input = new DataInputStream(new ByteArrayInputStream(raw));
          var metadata = new DataOutputStream(bytes)) {
        assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(prefix),
            DatacenterAsyncWriterAdopter.writeCutMetadata(input, metadata, checksum, 513,
                () -> { }));
        assertEquals(512, input.available());
      }
      try (var metadata = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
        var header = org.apache.hadoop.hdfs.server.datanode.BlockMetadataHeader
            .readHeader(metadata);
        assertEquals(type, header.getChecksum().getChecksumType());
        assertEquals(512, header.getChecksum().getBytesPerChecksum());
        checksum.reset();
        checksum.update(prefix, 0, 512);
        assertEquals((int) checksum.getValue(), metadata.readInt());
        checksum.reset();
        checksum.update(prefix, 512, 1);
        assertEquals((int) checksum.getValue(), metadata.readInt());
        assertEquals(-1, metadata.read());
      }
    }
  }

  @Test
  public void testInstalledRbwLoadsPartialTailChecksum(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
    byte[] contents = new byte[513];
    Arrays.fill(contents, (byte) 73);
    var checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    var data = Files.write(dir.resolve("blk_1"), contents);
    var bytes = new ByteArrayOutputStream();
    try (var in = new DataInputStream(new ByteArrayInputStream(contents));
        var out = new DataOutputStream(bytes)) {
      DatacenterAsyncWriterAdopter.writeCutMetadata(in, out, checksum, contents.length, () -> { });
    }
    byte[] sums = bytes.toByteArray();
    var meta = Files.write(dir.resolve("blk_1_1.meta"), sums);
    assertArrayEquals(Arrays.copyOfRange(sums, sums.length - Integer.BYTES, sums.length),
        DatacenterAsyncWriterAdopter.verifyInstalledRbwTail(
            data, meta, contents.length, checksum, () -> { }));
    contents[512] ^= 1;
    Files.write(data, contents);
    assertThrows(IOException.class, () -> DatacenterAsyncWriterAdopter.verifyInstalledRbwTail(
        data, meta, contents.length, checksum, () -> { }));
  }

  public static AutoCloseable failNextPrefixRepairAfterRename() {
    AtomicInteger calls = new AtomicInteger();
    DatacenterAsyncPrefixRebuilder.Hook old = DatacenterAsyncPrefixRebuilder.setHookForTests(
        phase -> {
          if (phase.equals("afterChecksumRename") && calls.getAndIncrement() == 0) {
            throw new IOException("Injected repair failure after metadata rename,before dir sync");
          }
        });
    return () -> DatacenterAsyncPrefixRebuilder.setHookForTests(old);
  }

  private MiniDFSCluster cluster() throws IOException {
    Configuration conf = new Configuration();
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 8192);
    conf.setInt(DFSConfigKeys.DFS_BYTES_PER_CHECKSUM_KEY, 512);
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    return new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
  }

  private byte[] data(int length) {
    byte[] b = new byte[length];
    for (int i = 0; i < length; i++) {
      b[i] = (byte) (31 * i + 17);
    }
    return b;
  }

  private ExtendedBlock create(DistributedFileSystem fs, Path path, int length,
      DataChecksum.Type type) throws IOException {
    try (FSDataOutputStream out = fs.create(path, FsPermission.getFileDefault(),
        EnumSet.of(CreateFlag.CREATE), 4096, (short) 1, 8192, null,
        new ChecksumOpt(type, 512))) {
      out.write(data(length));
    }
    return new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 8192)
        .get(0).getBlock());
  }

  private FinalizedReplica live(FsDatasetSpi<?> dataset, ExtendedBlock block) {
    return (FinalizedReplica) dataset.getReplica(block.getBlockPoolId(), block.getBlockId());
  }

  private FinalizedReplicaEvidence inspect(FsDatasetSpi<?> dataset, ExtendedBlock block,
      boolean sync) throws IOException {
    return dataset.inspectFinalizedReplica(block, live(dataset, block).getStorageUuid(),
        sync, Time.now() + 30000);
  }

  private void noPins(FsDatasetSpi<?> dataset, ExtendedBlock block) throws IOException {
    File tmp = ((FsVolumeImpl) live(dataset, block).getVolume()).getTmpDir(block.getBlockPoolId());
    assertEquals(0, Arrays.stream(tmp.listFiles()).filter(f ->
        f.getName().startsWith(".autonomous-read-")).count());
  }

  @Test
  public void testDirectoryForceRefusesMissingAndNonDirectoryPaths() throws Exception {
    java.nio.file.Path root = Files.createTempDirectory("async-strict-sync-");
    FileIoProvider io = new FileIoProvider(null, null);
    try {
      io.dirSyncStrict(null, root.toFile());
      assertThrows(IOException.class,
          () -> io.dirSyncStrict(null, root.resolve("missing").toFile()));
      java.nio.file.Path file = Files.write(root.resolve("file"), new byte[]{1});
      assertThrows(IOException.class, () -> io.dirSyncStrict(null, file.toFile()));
      Files.delete(file);
    } finally {
      Files.delete(root);
    }
  }

  @Test
  public void testPartialChecksumsBothTypesAndIndependentSync() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      for (DataChecksum.Type type : new DataChecksum.Type[]{DataChecksum.Type.CRC32,
          DataChecksum.Type.CRC32C}) {
        for (int length : new int[]{1, 511, 512, 513, 4095, 8192}) {
          ExtendedBlock block = create(fs,
              new Path("/physical-" + type + "-" + length), length, type);
          AtomicInteger files = new AtomicInteger();
          AtomicInteger directories = new AtomicInteger();
          DatacenterAsyncReplicaVerifier.Hook previous = DatacenterAsyncReplicaVerifier
              .setHookForTests(phase -> {
                if (phase.equals("afterFileSync")) {
                  files.incrementAndGet();
                }
                if (phase.equals("afterDirectorySync")) {
                  directories.incrementAndGet();
                }
              });
          try {
            FinalizedReplicaEvidence visible = inspect(dataset, block, false);
            assertFalse(visible.isSynced());
            assertEquals(0, files.get());
            assertEquals(0, directories.get());
            FinalizedReplicaEvidence synced = inspect(dataset, block, true);
            assertTrue(synced.isSynced());
            assertEquals(1, files.get());
            assertEquals(1, directories.get());
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(data(length));
            assertArrayEquals(digest, visible.getContentDigest());
            assertArrayEquals(digest, synced.getContentDigest());
            synced.getContentDigest()[0] ^= 1;
            synced.getBlock().setNumBytes(7);
            assertArrayEquals(digest, synced.getContentDigest());
            assertEquals(length, synced.getBlock().getNumBytes());
            noPins(dataset, block);
          } finally {
            DatacenterAsyncReplicaVerifier.setHookForTests(previous);
          }
        }
      }
    }
  }

  @Test
  public void testCorruptionAndPartialSyncFailureNeverReturnEvidence() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      ExtendedBlock block = create(fs, new Path("/corrupt"), 1025, DataChecksum.Type.CRC32C);
      FinalizedReplica source = live(dataset, block);
      File bytes = new File(source.getBlockURI());
      File meta = new File(source.getMetadataURI());
      byte[] originalData = Files.readAllBytes(bytes.toPath());
      byte[] originalMeta = Files.readAllBytes(meta.toPath());
      try (RandomAccessFile file = new RandomAccessFile(bytes, "rw")) {
        file.write(originalData[0] ^ 1);
      }
      assertThrows(IOException.class, () -> inspect(dataset, block, true));
      Files.write(bytes.toPath(), originalData);
      try (RandomAccessFile file = new RandomAccessFile(meta, "rw")) {
        file.writeShort(77);
      }
      assertThrows(IOException.class, () -> inspect(dataset, block, false));
      Files.write(meta.toPath(), originalMeta);
      try (RandomAccessFile file = new RandomAccessFile(meta, "rw")) {
        file.seek(file.length());
        file.write(0);
      }
      assertThrows(IOException.class, () -> inspect(dataset, block, false));
      Files.write(meta.toPath(), originalMeta);
      try (RandomAccessFile file = new RandomAccessFile(bytes, "rw")) {
        file.setLength(originalData.length - 1);
      }
      assertThrows(IOException.class, () -> inspect(dataset, block, false));
      Files.write(bytes.toPath(), originalData);
      for (String failure : new String[]{"beforeFileSync", "afterFileSync", "afterDirectorySync"}) {
        DatacenterAsyncReplicaVerifier.Hook previous = DatacenterAsyncReplicaVerifier
            .setHookForTests(phase -> {
              if (phase.equals(failure)) {
                throw new IOException("Injected sync failure: " + failure);
              }
            });
        try {
          assertThrows(IOException.class, () -> inspect(dataset, block, true));
          noPins(dataset, block);
        } finally {
          DatacenterAsyncReplicaVerifier.setHookForTests(previous);
        }
      }
      assertTrue(inspect(dataset, block, true).isSynced());
      noPins(dataset, block);
    }
  }

  @Test
  public void testAppendRaceWrongScopeAndDeadlineRefuse() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      Path path = new Path("/race");
      ExtendedBlock block = create(fs, path, 4095, DataChecksum.Type.CRC32C);
      String storage = live(dataset, block).getStorageUuid();
      assertThrows(IOException.class, () -> dataset.inspectFinalizedReplica(block,
          "wrong-storage", true, Time.now() + 30000));
      ExtendedBlock wrong = new ExtendedBlock(block);
      wrong.setGenerationStamp(block.getGenerationStamp() + 1);
      assertThrows(IOException.class, () -> dataset.inspectFinalizedReplica(wrong,
          storage, false, Time.now() + 30000));
      AtomicInteger changed = new AtomicInteger();
      DatacenterAsyncReplicaVerifier.Hook previous = DatacenterAsyncReplicaVerifier
          .setHookForTests(phase -> {
            if (phase.equals("afterHash") && changed.getAndIncrement() == 0) {
              try (FSDataOutputStream out = fs.append(path)) {
                out.write(99);
              }
            }
          });
      try {
        assertThrows(IOException.class, () -> dataset.inspectFinalizedReplica(block,
            storage, true, Time.now() + 30000));
        assertTrue(changed.get() > 0);
      } finally {
        DatacenterAsyncReplicaVerifier.setHookForTests(previous);
      }
      byte[] expected = Arrays.copyOf(data(4095), 4096);
      expected[4095] = 99;
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, path));
      ExtendedBlock current = new ExtendedBlock(fs.getClient().getLocatedBlocks(
          path.toString(), 0, 8192).get(0).getBlock());
      assertTrue(current.getGenerationStamp() > block.getGenerationStamp());
      assertTrue(inspect(dataset, current, true).isSynced());
      AtomicInteger reached = new AtomicInteger();
      long deadline = Time.now() + 2000;
      previous = DatacenterAsyncReplicaVerifier.setHookForTests(phase -> {
        if (phase.equals("afterHash")) {
          reached.incrementAndGet();
          try {
            GenericTestUtils.waitFor(() -> Time.now() >= deadline, 10, 5000);
          } catch (Exception failure) {
            throw new IOException(failure);
          }
        }
      });
      try {
        assertThrows(IOException.class,
            () -> dataset.inspectFinalizedReplica(current, storage, true, deadline));
        assertEquals(1, reached.get());
        noPins(dataset, current);
      } finally {
        DatacenterAsyncReplicaVerifier.setHookForTests(previous);
      }
      try (FSDataOutputStream out = fs.create(new Path("/rbw"))) {
        out.write(data(512));
        out.hflush();
        ExtendedBlock rbw = new ExtendedBlock(fs.getClient().getLocatedBlocks(
            "/rbw", 0, 8192).get(0).getBlock());
        assertThrows(IOException.class, () -> dataset.inspectFinalizedReplica(rbw,
            storage, true, Time.now() + 30000));
      }
    }
  }
}
