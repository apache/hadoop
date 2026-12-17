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
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.EnumSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;

import org.apache.hadoop.hdfs.protocol.datatransfer.DataTransferProtocol;
import org.apache.hadoop.hdfs.protocol.datatransfer.DataTransferProtoUtil;
import org.apache.hadoop.hdfs.protocol.datatransfer.Op;
import org.apache.hadoop.hdfs.protocol.datatransfer.PacketReceiver;
import org.apache.hadoop.hdfs.protocol.datatransfer.Sender;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BaseHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.ClientOperationHeaderProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.ClientReadStatusProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpReadBlockProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TCP, signed tokens and native pinned packets; SIMPLE transport qualification. */
@Timeout(90)
public class TestReadBlockAtCutTransfer {
  private static final String ENABLED = "dfs.datanode.autonomous.reads.enabled";

  private static MiniDFSCluster cluster(boolean enabled, boolean tokens) throws IOException {
    Configuration conf = new Configuration();
    conf.setBoolean(ENABLED, enabled);
    conf.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, tokens);
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 8192);
    conf.setInt(DFSConfigKeys.DFS_BYTES_PER_CHECKSUM_KEY, 512);
    return new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
  }

  private static byte[] data() {
    byte[] bytes = new byte[4095];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i * 31 + 7);
    }
    return bytes;
  }

  private static ExtendedBlock create(DistributedFileSystem fs) throws IOException {
    Path path = new Path("/wire");
    try (FSDataOutputStream out = fs.create(path)) {
      out.write(data());
    }
    return new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 8192)
        .get(0).getBlock());
  }

  private static final class Result {
    private final Status status;
    private final byte[] bytes;

    private Result(Status status, byte[] bytes) {
      this.status = status;
      this.bytes = bytes;
    }
  }

  private static Result exchange(DataNode dn, ExtendedBlock block,
      Token<BlockTokenIdentifier> token, boolean atCut) throws IOException {
    try (Socket socket = new Socket()) {
      NetUtils.connect(socket, dn.getXferAddress(), 5000);
      socket.setSoTimeout(5000);
      DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      DataInputStream input = new DataInputStream(socket.getInputStream());
      Sender sender = new Sender(out);
      if (atCut) {
        sender.readBlockAtCut(block, token, "wire-test", 0, block.getNumBytes(),
            CachingStrategy.newDefaultStrategy());
      } else {
        sender.readBlock(block, token, "wire-test", 0, block.getNumBytes(), true,
            CachingStrategy.newDefaultStrategy());
      }
      BlockOpResponseProto response = BlockOpResponseProto.parseDelimitedFrom(input);
      if (response == null) {
        throw new EOFException("No block operation response");
      }
      if (response.getStatus() != Status.SUCCESS) {
        return new Result(response.getStatus(), new byte[0]);
      }
      assertTrue(response.hasReadOpChecksumInfo());
      assertEquals(0, response.getReadOpChecksumInfo().getChunkOffset());
      DataChecksum checksum = DataTransferProtoUtil.fromProto(
          response.getReadOpChecksumInfo().getChecksum());
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (PacketReceiver receiver = new PacketReceiver(false)) {
        do {
          receiver.receiveNextPacket(input);
          ByteBuffer packet = receiver.getDataSlice().duplicate();
          if (packet.hasRemaining()) {
            checksum.verifyChunkedSums(packet.duplicate(), receiver.getChecksumSlice().duplicate(),
                "wire", receiver.getHeader().getOffsetInBlock());
            byte[] copy = new byte[packet.remaining()];
            packet.get(copy);
            bytes.write(copy);
          }
        } while (!receiver.getHeader().isLastPacketInBlock());
      }
      ClientReadStatusProto.newBuilder().setStatus(Status.CHECKSUM_OK).build()
          .writeDelimitedTo(out);
      out.flush();
      return new Result(response.getStatus(), bytes.toByteArray());
    }
  }

  private static void assertNoChecksumDowngrade(DataNode dn, ExtendedBlock block,
      Token<BlockTokenIdentifier> token) throws IOException {
    try (Socket socket = new Socket()) {
      NetUtils.connect(socket, dn.getXferAddress(), 5000);
      socket.setSoTimeout(5000);
      DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      out.writeShort(DataTransferProtocol.DATA_TRANSFER_VERSION);
      Op.READ_BLOCK_AT_CUT.write(out);
      OpReadBlockProto.newBuilder()
          .setHeader(ClientOperationHeaderProto.newBuilder().setClientName("downgrade")
              .setBaseHeader(BaseHeaderProto.newBuilder().setBlock(PBHelperClient.convert(block))
                  .setToken(PBHelperClient.convert(token))).build())
          .setOffset(0).setLen(block.getNumBytes()).setSendChecksums(false).build()
          .writeDelimitedTo(out);
      out.flush();
      assertEquals(-1, socket.getInputStream().read(), "Checksum downgrade must close the request");
    }
  }

  private static long pins(FsVolumeSpi volume) throws IOException {
    try (Stream<java.nio.file.Path> paths = Files.walk(
        java.nio.file.Path.of(volume.getBaseURI()), 6)) {
      return paths.filter(path -> path.getFileName().toString().startsWith(".autonomous-read-"))
          .count();
    }
  }

  @Test
  public void testDefaultOffAndNoDowngradeToOrdinaryRead() throws Exception {
    try (MiniDFSCluster cluster = cluster(false, true);
        DistributedFileSystem fs = cluster.getFileSystem()) {
      ExtendedBlock block = create(fs);
      DataNode dn = cluster.getDataNodes().get(0);
      BlockTokenSecretManager signer = cluster.getNamesystem().getBlockManager()
          .getBlockTokenSecretManager();
      Token<BlockTokenIdentifier> token = signer.generateAutonomousReadToken("reader", block,
          Time.now() + 30000);
      assertEquals(Status.ERROR, exchange(dn, block, token, true).status);
      assertArrayEquals(data(), DFSTestUtil.readFileBuffer(fs, new Path("/wire")));
      // Fixture opt-in; this does not qualify a deployment hot-switch API.
      dn.getConf().setBoolean(ENABLED, true);
      assertArrayEquals(data(), exchange(dn, block, token, true).bytes);
      assertEquals(Status.ERROR_ACCESS_TOKEN, exchange(dn, block, token, false).status);
      assertNoChecksumDowngrade(dn, block, token);
      assertArrayEquals(data(), exchange(dn, block, token, true).bytes);
      assertEquals(Op.READ_BLOCK_AT_CUT,
          Op.read(new DataInputStream(new ByteArrayInputStream(new byte[]{91}))));
      assertEquals(Op.DATACENTER_ASYNC_WRITE_BLOCK,
          Op.read(new DataInputStream(new ByteArrayInputStream(new byte[]{92}))));
      assertNull(Op.read(new DataInputStream(new ByteArrayInputStream(new byte[]{95}))));
    }
  }

  @Test
  public void testVerifiedDeadlineAndBegunOperationAcrossAppend() throws Exception {
    try (MiniDFSCluster cluster = cluster(true, true);
        DistributedFileSystem fs = cluster.getFileSystem()) {
      ExtendedBlock block = create(fs);
      DataNode dn = cluster.getDataNodes().get(0);
      FsVolumeSpi volume = dn.getFSDataset().getVolume(block);
      BlockTokenSecretManager signer = cluster.getNamesystem().getBlockManager()
          .getBlockTokenSecretManager();
      Token<BlockTokenIdentifier> ordinary = signer.generateToken("reader", block,
          EnumSet.of(BlockTokenIdentifier.AccessMode.READ), null, null);
      assertEquals(Status.ERROR_ACCESS_TOKEN, exchange(dn, block, ordinary, true).status);
      Token<BlockTokenIdentifier> version = signer.generateAutonomousReadToken("reader", block,
          Time.now() + 30000);
      Token<BlockTokenIdentifier> tampered = new Token<>(version);
      tampered.getPassword()[0] ^= 1;
      assertEquals(Status.ERROR_ACCESS_TOKEN, exchange(dn, block, tampered, true).status);
      ExtendedBlock wrong = new ExtendedBlock(block);
      wrong.setGenerationStamp(block.getGenerationStamp() + 1);
      assertEquals(Status.ERROR_ACCESS_TOKEN, exchange(dn, wrong, version, true).status);
      CountDownLatch admitted = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      AtomicInteger captures = new AtomicInteger();
      DataNodeFaultInjector old = DataNodeFaultInjector.get();
      ExecutorService executor = Executors.newSingleThreadExecutor();
      DataNodeFaultInjector.set(new DataNodeFaultInjector() {
        @Override
        public void afterAutonomousReadCapture(ExtendedBlock captured) throws IOException {
          captures.incrementAndGet();
          admitted.countDown();
          try {
            if (!release.await(10, TimeUnit.SECONDS)) {
              throw new IOException("Test capture hold expired");
            }
          } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted test capture hold", failure);
          }
        }
      });
      try {
        long deadline = Time.now() + 1500;
        Token<BlockTokenIdentifier> shortToken = signer.generateAutonomousReadToken(
            "reader", block, deadline);
        Future<Result> begun = executor.submit(() -> exchange(dn, block, shortToken, true));
        assertTrue(admitted.await(5, TimeUnit.SECONDS));
        assertEquals(1, pins(volume));
        try (FSDataOutputStream out = fs.append(new Path("/wire"))) {
          out.write(new byte[513]);
        }
        GenericTestUtils.waitFor(() -> Time.now() >= deadline, 10, 5000);
        release.countDown();
        Result completed = begun.get(5, TimeUnit.SECONDS);
        assertEquals(Status.SUCCESS, completed.status);
        assertArrayEquals(data(), completed.bytes,
            "Operation captured before expiry may finish old bytes after append and expiry");
        assertEquals(Status.ERROR_ACCESS_TOKEN, exchange(dn, block, shortToken, true).status);
        assertEquals(Status.ERROR, exchange(dn, block, version, true).status,
            "Fresh token for an unavailable old GS cannot start another capture");
        try (FSDataOutputStream out = fs.create(new Path("/open"))) {
          out.write(new byte[512]);
          out.hflush();
          ExtendedBlock rbw = fs.getClient().getLocatedBlocks("/open", 0, 8192).get(0).getBlock();
          Token<BlockTokenIdentifier> openToken = signer.generateAutonomousReadToken(
              "reader", rbw, Time.now() + 30000);
          assertEquals(Status.ERROR, exchange(dn, rbw, openToken, true).status);
        }
        assertEquals(1, captures.get(), "Rejected requests must not start a capture");
        GenericTestUtils.waitFor(() -> {
          try {
            return pins(volume) == 0;
          } catch (IOException failure) {
            throw new IllegalStateException(failure);
          }
        }, 20, 5000);
      } finally {
        release.countDown();
        DataNodeFaultInjector.set(old);
        executor.shutdownNow();
      }
      assertEquals(4608, DFSTestUtil.readFileBuffer(fs, new Path("/wire")).length);
    }
  }

  @Test
  public void testEnabledWithoutBlockTokensStillRefuses() throws Exception {
    try (MiniDFSCluster cluster = cluster(true, false);
        DistributedFileSystem fs = cluster.getFileSystem()) {
      ExtendedBlock block = create(fs);
      assertEquals(Status.ERROR, exchange(cluster.getDataNodes().get(0), block,
          new Token<BlockTokenIdentifier>(), true).status);
      assertArrayEquals(data(), DFSTestUtil.readFileBuffer(fs, new Path("/wire")));
    }
  }
}
