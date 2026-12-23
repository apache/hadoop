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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumException;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.PacketReceiver;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual BlockSender packet stream over captured native files; no public data RPC yet. */
@Timeout(60)
public class TestAutonomousBlockSender {
  private static MiniDFSCluster cluster() throws IOException {
    Configuration conf = new Configuration();
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 8192);
    conf.setInt(DFSConfigKeys.DFS_BYTES_PER_CHECKSUM_KEY, 512);
    conf.setInt(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    return new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
  }

  private static byte[] data() {
    byte[] bytes = new byte[4095];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i * 31 + 7);
    }
    return bytes;
  }

  private static ExtendedBlock block(DistributedFileSystem fs, Path path) throws IOException {
    return new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 8192)
        .get(0).getBlock());
  }

  private static byte[] packets(BlockSender sender) throws IOException {
    ByteArrayOutputStream wire = new ByteArrayOutputStream();
    DataChecksum checksum = sender.getChecksum();
    sender.sendBlock(new DataOutputStream(wire), wire, null);
    ByteArrayOutputStream data = new ByteArrayOutputStream();
    ByteArrayInputStream input = new ByteArrayInputStream(wire.toByteArray());
    try (PacketReceiver receiver = new PacketReceiver(false)) {
      do {
        receiver.receiveNextPacket(input);
        ByteBuffer bytes = receiver.getDataSlice().duplicate();
        if (bytes.hasRemaining()) {
          checksum.verifyChunkedSums(bytes.duplicate(), receiver.getChecksumSlice().duplicate(),
              "captured", receiver.getHeader().getOffsetInBlock());
          byte[] packet = new byte[bytes.remaining()];
          bytes.get(packet);
          data.write(packet);
        }
      } while (!receiver.getHeader().isLastPacketInBlock());
    }
    assertEquals(0, input.available());
    sender.close(); // sendBlock already closes; explicit cleanup remains harmless.
    return data.toByteArray();
  }

  @Test
  public void testCapturedPacketBytesAcrossAppendAndNativeDeletion() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      Path path = new Path("/sender");
      try (FSDataOutputStream out = fs.create(path)) {
        out.write(data());
      }
      DataNode dn = cluster.getDataNodes().get(0);
      ExtendedBlock expected = block(fs, path);
      try (FinalizedReplicaRead captured = dn.getFSDataset().pinFinalizedReplicaRead(
          expected, Time.now() + 30000)) {
        BlockSender started = BlockSender.forAutonomousRead(captured, expected, 0,
            expected.getNumBytes(), dn, CachingStrategy.newDefaultStrategy());
        try (FSDataOutputStream out = fs.append(path)) {
          out.write(new byte[513]);
        }
        assertArrayEquals(data(), packets(started));
        assertEquals(4608, DFSTestUtil.readFileBuffer(fs, path).length,
            "Ordinary native read/close remains compatible");
        assertTrue(fs.delete(path, false));
        cluster.triggerHeartbeats();
        GenericTestUtils.waitFor(() -> dn.getFSDataset().getReplica(
            expected.getBlockPoolId(), expected.getBlockId()) == null, 50, 10000);
        // This is the same retained operation owner, not a new DN admission.
        BlockSender afterRemoval = BlockSender.forAutonomousRead(captured, expected, 511,
            513, dn, CachingStrategy.newDefaultStrategy());
        assertArrayEquals(Arrays.copyOf(data(), 1024), packets(afterRemoval),
            "Native checksum alignment includes the preceding partial request chunk");
        for (ExtendedBlock wrong : new ExtendedBlock[]{
            new ExtendedBlock("foreign-pool", expected.getBlockId(), expected.getNumBytes(),
                expected.getGenerationStamp()),
            new ExtendedBlock(expected.getBlockPoolId(), expected.getBlockId() + 1,
                expected.getNumBytes(), expected.getGenerationStamp()),
            new ExtendedBlock(expected.getBlockPoolId(), expected.getBlockId(),
                expected.getNumBytes(), expected.getGenerationStamp() + 1),
            new ExtendedBlock(expected.getBlockPoolId(), expected.getBlockId(),
                expected.getNumBytes() + 1, expected.getGenerationStamp())}) {
          assertThrows(IOException.class, () -> BlockSender.forAutonomousRead(captured, wrong,
              0, 1, dn, CachingStrategy.newDefaultStrategy()));
        }
        assertThrows(IOException.class, () -> BlockSender.forAutonomousRead(captured, expected,
            0, Long.MAX_VALUE, dn, CachingStrategy.newDefaultStrategy()));
        assertThrows(IOException.class, () -> BlockSender.forAutonomousRead(captured, expected,
            -1, 1, dn, CachingStrategy.newDefaultStrategy()));
      }
    }
  }

  @Test
  public void testCapturedChecksumCorruptionAndMissingMetadataRefuse() throws Exception {
    try (MiniDFSCluster cluster = cluster(); DistributedFileSystem fs = cluster.getFileSystem()) {
      Path path = new Path("/checksum");
      try (FSDataOutputStream out = fs.create(path)) {
        out.write(data());
      }
      DataNode dn = cluster.getDataNodes().get(0);
      ExtendedBlock expected = block(fs, path);
      try (FinalizedReplicaRead captured = dn.getFSDataset().pinFinalizedReplicaRead(
          expected, Time.now() + 30000)) {
        FinalizedReplica pinned = captured.getReplica();
        pinned.breakHardLinksIfNeeded(); // Inject fault only into private copies, not live files.
        try (RandomAccessFile metadata = new RandomAccessFile(pinned.getMetaFile(), "rw")) {
          metadata.seek(BlockMetadataHeader.getHeaderSize());
          int value = metadata.readUnsignedByte();
          metadata.seek(BlockMetadataHeader.getHeaderSize());
          metadata.write(value ^ 1);
        }
        BlockSender corrupted = BlockSender.forAutonomousRead(captured, expected, 0,
            expected.getNumBytes(), dn, CachingStrategy.newDefaultStrategy());
        assertThrows(ChecksumException.class, () -> packets(corrupted));
        assertDoesNotThrow(corrupted::close);
        Files.delete(pinned.getMetaFile().toPath());
        assertThrows(IOException.class, () -> BlockSender.forAutonomousRead(captured, expected,
            0, expected.getNumBytes(), dn, CachingStrategy.newDefaultStrategy()));
        assertArrayEquals(data(), DFSTestUtil.readFileBuffer(fs, path));
      }
    }
  }
}
