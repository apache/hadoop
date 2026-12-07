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
package org.apache.hadoop.hdfs.server.datanode.fsdataset;

import java.io.IOException;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;

/** Native dataset inspection result, not an authenticated receipt or write grant. */
public final class FinalizedReplicaEvidence {
  private final ExtendedBlock block;
  private final String storageId;
  private final byte[] contentDigest;
  private final boolean synced;

  public FinalizedReplicaEvidence(ExtendedBlock block, String storageId, byte[] contentDigest,
      boolean synced) throws IOException {
    if (block == null || block.getNumBytes() <= 0 || storageId == null || storageId.isEmpty()
        || contentDigest == null || contentDigest.length != 32) {
      throw new IOException("Invalid finalized replica evidence");
    }
    this.block = new ExtendedBlock(block);
    this.storageId = storageId;
    this.contentDigest = contentDigest.clone();
    this.synced = synced;
  }
  public ExtendedBlock getBlock() {
    return new ExtendedBlock(block);
  }
  public String getStorageId() {
    return storageId;
  }
  public byte[] getContentDigest() {
    return contentDigest.clone();
  }
  public boolean isSynced() {
    return synced;
  }
}
