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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.HardLink;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.common.DataNodeLockManager.LockLevel;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState;
import org.apache.hadoop.hdfs.server.datanode.FinalizedReplica;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.LengthInputStream;
import org.apache.hadoop.hdfs.server.namenode.TestFileTruncate;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.AutoCloseableLock;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native dataset/append/recovery; no mock block bytes or autonomous authorization. */
@Timeout(90)
public class TestFinalizedReplicaRead {
  private MiniDFSCluster cluster() throws IOException {
    Configuration conf = new Configuration();
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 8192);
    conf.setInt(DFSConfigKeys.DFS_BYTES_PER_CHECKSUM_KEY, 512);
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    return new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
  }

  private static ExtendedBlock block(DistributedFileSystem fs, Path path) throws IOException {
    return new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 8192)
        .get(0).getBlock());
  }

  private static byte[] bytes(FinalizedReplicaRead read) throws IOException {
    try (InputStream input = read.getReplica().getDataInputStream(0)) {
      return input.readAllBytes();
    }
  }

  private static byte[] metadata(FinalizedReplicaRead read) throws IOException {
    try (LengthInputStream input = read.getReplica().getMetadataInputStream(0)) {
      return input.getWrappedStream().readAllBytes();
    }
  }

  private static byte[] data(int size, int seed) {
    byte[] bytes = new byte[size];
    for (int i = 0; i < size; i++) {
      bytes[i] = (byte) (i * 31 + seed);
    }
    return bytes;
  }

  @Test
  public void testAppendTruncateDeletePreservePinnedBytesAndChecksum() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      Path path = new Path("/versioned");
      byte[] original = data(4095, 7);
      try (FSDataOutputStream out = fs.create(path)) {
        out.write(original);
      }
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      ExtendedBlock first = block(fs, path);
      File firstDirectory;
      File secondDirectory;
      try (FinalizedReplicaRead firstRead = dataset.pinFinalizedReplicaRead(
          first, Time.now() + 30000)) {
        firstDirectory = firstRead.getReplica().getBlockFile().getParentFile();
        assertEquals(PosixFilePermissions.fromString("rwx------"),
            Files.getPosixFilePermissions(firstDirectory.toPath()));
        FinalizedReplica live = (FinalizedReplica) dataset.getReplica(
            first.getBlockPoolId(), first.getBlockId());
        assertTrue(Files.isSameFile(live.getBlockFile().toPath(),
            firstRead.getReplica().getBlockFile().toPath()));
        byte[] firstMeta = metadata(firstRead);
        byte[] appended = data(512, 19);
        try (FSDataOutputStream out = fs.append(path)) {
          out.write(appended);
        }
        byte[] combined = Arrays.copyOf(original, original.length + appended.length);
        System.arraycopy(appended, 0, combined, original.length, appended.length);
        assertArrayEquals(combined, DFSTestUtil.readFileBuffer(fs, path));
        assertArrayEquals(original, bytes(firstRead));
        assertArrayEquals(firstMeta, metadata(firstRead));
        assertThrows(IOException.class,
            () -> dataset.pinFinalizedReplicaRead(first, Time.now() + 30000));
        ExtendedBlock second = block(fs, path);
        assertTrue(second.getGenerationStamp() > first.getGenerationStamp());
        try (FinalizedReplicaRead secondRead = dataset.pinFinalizedReplicaRead(
            second, Time.now() + 30000)) {
          secondDirectory = secondRead.getReplica().getBlockFile().getParentFile();
          byte[] secondMeta = metadata(secondRead);
          if (!fs.truncate(path, 1024)) {
            TestFileTruncate.checkBlockRecovery(path, fs, 100, 100);
          }
          assertArrayEquals(Arrays.copyOf(combined, 1024), DFSTestUtil.readFileBuffer(fs, path));
          assertArrayEquals(combined, bytes(secondRead));
          assertArrayEquals(secondMeta, metadata(secondRead));
          assertArrayEquals(original, bytes(firstRead));
          assertArrayEquals(firstMeta, metadata(firstRead));
          assertTrue(fs.delete(path, false));
          cluster.triggerHeartbeats();
          GenericTestUtils.waitFor(() -> dataset.getReplica(
              first.getBlockPoolId(), first.getBlockId()) == null, 50, 10000);
          try (FSDataOutputStream out = fs.create(path)) {
            out.write(data(123, 99));
          }
          assertTrue(block(fs, path).getBlockId() != first.getBlockId());
          assertArrayEquals(combined, bytes(secondRead));
          assertArrayEquals(secondMeta, metadata(secondRead));
          assertArrayEquals(original, bytes(firstRead));
          assertArrayEquals(firstMeta, metadata(firstRead));
        }
        assertFalse(secondDirectory.exists());
      }
      assertFalse(firstDirectory.exists());
    }
  }

  @Test
  public void testVersionStateAndDeadlineAfterLockWaitRefuse() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      Path path = new Path("/deadline");
      try (FSDataOutputStream out = fs.create(path)) {
        out.write(data(1025, 3));
      }
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      ExtendedBlock expected = block(fs, path);
      assertThrows(IOException.class,
          () -> dataset.pinFinalizedReplicaRead(expected, Time.now()));
      ExtendedBlock wrong = new ExtendedBlock(expected);
      wrong.setNumBytes(expected.getNumBytes() + 1);
      assertThrows(IOException.class,
          () -> dataset.pinFinalizedReplicaRead(wrong, Time.now() + 30000));
      wrong.setNumBytes(expected.getNumBytes());
      wrong.setGenerationStamp(expected.getGenerationStamp() + 1);
      assertThrows(IOException.class,
          () -> dataset.pinFinalizedReplicaRead(wrong, Time.now() + 30000));
      AtomicReference<Throwable> result = new AtomicReference<>();
      long deadline = Time.now() + 1000;
      Thread worker = new Thread(() -> {
        try (FinalizedReplicaRead ignored = dataset.pinFinalizedReplicaRead(expected, deadline)) {
          result.set(new AssertionError("Read started after lock-wait deadline"));
        } catch (Throwable failure) {
          result.set(failure);
        }
      }, "expired-finalized-pin");
      worker.setDaemon(true);
      try (AutoCloseableLock lock = cluster.getDataNodes().get(0).getDataSetLockManager()
          .writeLock(LockLevel.BLOCK_POOl, expected.getBlockPoolId())) {
        worker.start();
        GenericTestUtils.waitFor(() -> worker.getState() == Thread.State.WAITING, 10, 5000);
        GenericTestUtils.waitFor(() -> Time.now() >= deadline, 10, 5000);
      }
      worker.join(5000);
      assertFalse(worker.isAlive());
      assertTrue(result.get() instanceof IOException, String.valueOf(result.get()));
      assertTrue(result.get().getMessage().contains("waiting for dataset lock"));
      Path open = new Path("/under-construction");
      try (FSDataOutputStream out = fs.create(open)) {
        out.write(data(512, 5));
        out.hflush();
        ExtendedBlock rbw = block(fs, open);
        assertEquals(ReplicaState.RBW,
            dataset.getReplica(rbw.getBlockPoolId(), rbw.getBlockId()).getState());
        assertThrows(IOException.class,
            () -> dataset.pinFinalizedReplicaRead(rbw, Time.now() + 30000));
      }
      try (FinalizedReplicaRead read = dataset.pinFinalizedReplicaRead(expected,
          Time.now() + 30000)) {
        assertArrayEquals(data(1025, 3), bytes(read));
        read.close();
        read.close();
        assertThrows(IOException.class, read::getReplica);
      }
    }
  }

  @Test
  public void testNativeStartupRemovesOrphanPrivateHardlinks() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      Path path = new Path("/restart");
      try (FSDataOutputStream out = fs.create(path)) {
        out.write(data(1025, 11));
      }
      FsDatasetSpi<?> dataset = cluster.getDataNodes().get(0).getFSDataset();
      ExtendedBlock expected = block(fs, path);
      File orphan;
      try (FinalizedReplicaRead read = dataset.pinFinalizedReplicaRead(expected,
          Time.now() + 30000)) {
        FinalizedReplica replica = read.getReplica();
        orphan = Files.createTempDirectory(
            ((FsVolumeImpl) replica.getVolume()).getTmpDir(expected.getBlockPoolId()).toPath(),
            ".autonomous-read-orphan-").toFile();
        HardLink.createHardLink(replica.getBlockFile(), new File(orphan, replica.getBlockName()));
        HardLink.createHardLink(replica.getMetaFile(),
            new File(orphan, replica.getMetaFile().getName()));
      }
      assertTrue(orphan.exists());
      assertTrue(cluster.restartDataNode(0));
      cluster.waitActive();
      assertFalse(orphan.exists(), "Native tmp startup cleanup must remove orphan pins");
      assertArrayEquals(data(1025, 11), DFSTestUtil.readFileBuffer(fs, path));
    }
  }
}
