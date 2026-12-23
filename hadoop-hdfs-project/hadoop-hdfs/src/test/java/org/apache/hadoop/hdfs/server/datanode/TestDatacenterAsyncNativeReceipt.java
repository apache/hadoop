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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native keys/storage/guard/receipt; grant and authority bootstrap are test-issued seams. */
@Timeout(120)
public class TestDatacenterAsyncNativeReceipt {
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private DataNode dn;
  private DatacenterAsyncEpochGuard guard;
  private DatacenterAsyncReplicaReceiptService receipts;
  private BlockTokenSecretManager master;
  private ExtendedBlock block;
  private long fileId;
  private Target target;
  private final byte[] contract = new byte[32];
  private final byte[] data = new byte[1025];
  private static final String OP = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";

  private void start() throws Exception {
    Configuration c = new Configuration();
    c.setBoolean(DFSConfigKeys.DFS_BLOCK_ACCESS_TOKEN_ENABLE_KEY, true);
    c.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    c.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 8192);
    c.setInt(DFSConfigKeys.DFS_BYTES_PER_CHECKSUM_KEY, 512);
    cluster = new MiniDFSCluster.Builder(c).numDataNodes(1).build();
    fs = cluster.getFileSystem();
    dn = cluster.getDataNodes().get(0);
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (31 * i + 3);
    }
    org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path("/native-receipt");
    try (FSDataOutputStream out = fs.create(path)) {
      out.write(data);
    }
    block = new ExtendedBlock(fs.getClient().getLocatedBlocks(path.toString(), 0, 8192)
        .get(0).getBlock());
    fileId = fs.getClient().getFileInfo(path.toString()).getFileId();
    ReplicaInfo local = (ReplicaInfo) dn.getFSDataset().getReplica(
        block.getBlockPoolId(), block.getBlockId());
    target = new Target(dn.getDatanodeUuid(), local.getStorageUuid());
    master = cluster.getNamesystem().getBlockManager().getBlockTokenSecretManager();
    List<Path> roots = new ArrayList<>();
    try (FsVolumeReferences volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (FsVolumeSpi volume : volumes) {
        Path current = new File(volume.getBaseURI()).toPath().resolve("current")
            .resolve(block.getBlockPoolId()).resolve("current");
        assertTrue(Files.isDirectory(current));
        roots.add(current.resolve("async-receipt-test-guard"));
      }
    }
    guard = DatacenterAsyncEpochGuard.create(roots, block.getBlockPoolId(),
        dn.getDatanodeUuid(), 3);
    guard.installAuthority(3, 1000); // Explicit test seam, NOT fresh NN/QJM bootstrap proof.
    receipts = new DatacenterAsyncReplicaReceiptService(dn, guard, block.getBlockPoolId());
    contract[0] = 11; // Test grant; namespace reservation/profile admission is still CLOSED.
  }

  private byte[] grant(long epoch, boolean sync, Target named) throws IOException {
    ExtendedBlock allocated = new ExtendedBlock(block);
    allocated.setNumBytes(0);
    return master.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(fileId,
        allocated, 8192, epoch, OP, contract, Collections.singletonList(named), sync),
        Time.now() + 30000);
  }

  private VerifiedAsyncProof verify(byte[] receipt, long epoch, boolean sync) throws IOException {
    VerifiedAsyncProof verified = master.verifyDatacenterAsyncProof(receipt,
        Purpose.LOCAL_FINALIZED_RECEIPT);
    verified.requireScope(fileId, block, epoch, OP, contract, target, sync);
    return verified;
  }

  @AfterEach
  public void close() throws Exception {
    try {
      if (guard != null) {
        guard.close();
      }
    } finally {
      try {
        if (fs != null) {
          fs.close();
        }
      } finally {
        if (cluster != null) {
          cluster.shutdown();
        }
      }
    }
  }

  @Test
  public void testNativeDataAndKeysProduceOnlyOwnExactReceiptWithSyncFloor() throws Exception {
    start();
    byte[] noSync = grant(3, false, target);
    VerifiedAsyncProof visible = verify(receipts.finalizedReceipt(noSync, block, false,
        Time.now() + 30000), 3, false);
    assertFalse(visible.getClaims().getSync());
    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(data),
        visible.getClaims().getContentDigest());
    assertTrue(verify(receipts.finalizedReceipt(noSync, block, true,
        Time.now() + 30000), 3, true).getClaims().getSync());
    byte[] mustSync = grant(3, true, target);
    assertTrue(verify(receipts.finalizedReceipt(mustSync, block, false,
        Time.now() + 30000), 3, true).getClaims().getSync());
    Target otherDn = new Target("other-dn", target.getStorageId());
    assertThrows(IOException.class, () -> receipts.finalizedReceipt(grant(3, true, otherDn),
        block, true, Time.now() + 30000));
    Target otherStorage = new Target(dn.getDatanodeUuid(), "other-storage");
    assertThrows(IOException.class, () -> receipts.finalizedReceipt(grant(3, true, otherStorage),
        block, true, Time.now() + 30000));
    ExtendedBlock wrong = new ExtendedBlock(block);
    wrong.setNumBytes(block.getNumBytes() - 1);
    assertThrows(IOException.class, () -> receipts.finalizedReceipt(mustSync, wrong,
        true, Time.now() + 30000));
    assertThrows(IOException.class, () -> receipts.finalizedReceipt(mustSync, block,
        true, Time.now()));
    assertThrows(IOException.class, () -> guard.requireOwner("wrong-pool", dn.getDatanodeUuid()));
    assertThrows(IOException.class, () -> guard.requireOwner(block.getBlockPoolId(), "wrong-dn"));
    guard.installAuthority(4, 1000);
    assertThrows(IOException.class, () -> receipts.finalizedReceipt(mustSync, block,
        true, Time.now() + 30000));
    verify(receipts.finalizedReceipt(grant(4, true, target), block, true,
        Time.now() + 30000), 4, true);
    assertArrayEquals(data, DFSTestUtil.readFileBuffer(fs,
        new org.apache.hadoop.fs.Path("/native-receipt")));
  }

  private boolean fenced(long epoch) {
    try (DatacenterAsyncEpochGuard.Lease ignored = guard.acquireMutation(epoch)) {
      return false;
    } catch (IOException closed) {
      return true;
    }
  }

  @Test
  public void testEpochAdvanceDrainsRealInspectionAndSuppressesLateOldReceipt() throws Exception {
    start();
    byte[] oldGrant = grant(3, true, target);
    CountDownLatch inspected = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    DatacenterAsyncReplicaReceiptService.Hook previous =
        DatacenterAsyncReplicaReceiptService.setHookForTests(() -> {
          inspected.countDown();
          try {
            if (!release.await(10, TimeUnit.SECONDS)) {
              throw new IOException("Native receipt gate timed out");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException(interrupted);
          }
        });
    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      Future<byte[]> pending = threads.submit(() -> receipts.finalizedReceipt(oldGrant, block,
          true, Time.now() + 30000));
      assertTrue(inspected.await(10, TimeUnit.SECONDS));
      Future<?> advance = threads.submit(() -> {
        guard.installAuthority(4, 10000);
        return null;
      });
      GenericTestUtils.waitFor(() -> fenced(3), 5, 5000);
      assertThrows(TimeoutException.class, () -> advance.get(100, TimeUnit.MILLISECONDS));
      release.countDown();
      ExecutionException rejected = assertThrows(ExecutionException.class,
          () -> pending.get(10, TimeUnit.SECONDS));
      assertTrue(rejected.getCause() instanceof IOException);
      advance.get(10, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      DatacenterAsyncReplicaReceiptService.setHookForTests(previous);
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(10, TimeUnit.SECONDS));
    }
    verify(receipts.finalizedReceipt(grant(4, true, target), block, true,
        Time.now() + 30000), 4, true);
  }
}
