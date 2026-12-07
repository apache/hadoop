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

import java.io.IOException;

/** Native failure point between the two atomic file moves. */
public final class DatacenterAsyncPrefixPublicationTestPeer {
  private DatacenterAsyncPrefixPublicationTestPeer() { }

  /** Test-only native pair pin; caller fixture has completed the reboot writer barrier. */
  public static byte[] inspectFrozenWriter(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery head,
      String storage, long cut) throws IOException {
    var block = head.getSource().getAllocatedBlock();
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        var nativeVolume = (FsVolumeImpl) volume;
        var dir = nativeVolume.getRbwDir(block.getBlockPoolId());
        var source = new org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten(
            block.getLocalBlock(), volume, dir, null);
        var store = dn.openDatacenterAsyncReplicaStateStore(block.getBlockPoolId(), volume);
        return DatacenterAsyncFrozenWriterInspection.inspect(source, head,
            store.read(block.getBlockId()), cut, org.apache.hadoop.util.Time.now() + 30000,
            () -> { }); // NOT a production native lease/authority adapter.
      }
    }
    throw new IOException("Missing fixture storage");
  }

  public static long refreshReplicaUsage(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      String pool) throws IOException {
    long total = 0;
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        var usage = ((FsVolumeImpl) volume).getBlockPoolSlice(pool).getDfsUsage();
        if (!(usage instanceof ReplicaCachingGetSpaceUsed)) {
          throw new IOException("Fixture requires ReplicaCachingGetSpaceUsed");
        }
        ((ReplicaCachingGetSpaceUsed) usage).refresh();
        total = Math.addExact(total, usage.getUsed());
      }
    }
    return total;
  }

  public static long nativeBlockCount(org.apache.hadoop.hdfs.server.datanode.DataNode dn)
      throws IOException {
    long count = 0;
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        count += ((FsVolumeImpl) volume).getNumBlocks();
      }
    }
    return count;
  }

  public static AutoCloseable failRetirementAt(String point) {
    var old = DatacenterAsyncRetirementMover.setHookForTests(phase -> {
      if (phase.equals(point)) {
        throw new IOException("Injected retirement interruption: " + point);
      }
    });
    return () -> DatacenterAsyncRetirementMover.setHookForTests(old);
  }

  public static AutoCloseable pauseRetirementAt(String point,
      java.util.concurrent.CountDownLatch entered, java.util.concurrent.CountDownLatch release) {
    var old = DatacenterAsyncRetirementMover.setHookForTests(phase -> {
      if (phase.equals(point)) {
        entered.countDown();
        try {
          if (!release.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
            throw new IOException("Retirement pause expired");
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException(interrupted);
        }
      }
    });
    return () -> DatacenterAsyncRetirementMover.setHookForTests(old);
  }

  public static AutoCloseable failAfterDataMove() {
    var old = DatacenterAsyncPrefixPublisher.setHookForTests(phase -> {
      if (phase.equals("afterDataMove")) {
        throw new IOException("Injected prefix pair publication interruption");
      }
    });
    return () -> DatacenterAsyncPrefixPublisher.setHookForTests(old);
  }
}
