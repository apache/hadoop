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
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncReplicaState;

/** Actual local prefix/checksum repair result,not a FINALIZED receipt or writer permission. */
@InterfaceAudience.Private
public final class ProtectedPrefixEvidence {
  @FunctionalInterface
  public interface Guard {
    void check() throws IOException;
  }
  /** Persist the checked local boundary before publishing a readable replica. */
  public interface Transaction extends Guard {
    void commit(ProtectedPrefixEvidence evidence) throws IOException;
  }
  private final ExtendedBlock prefix;
  private final DatacenterAsyncReplicaState state;
  private final long physicalLength;
  private final byte[] digest;
  private final byte[] lastVisibleChecksum;
  private final boolean synced;

  public ProtectedPrefixEvidence(ExtendedBlock prefix, DatacenterAsyncReplicaState state,
      long physicalLength, byte[] digest, byte[] lastVisibleChecksum, boolean synced)
      throws IOException {
    if (prefix == null || state == null || digest == null || digest.length != 32
        || lastVisibleChecksum == null || lastVisibleChecksum.length != 4
        || prefix.getNumBytes() <= 0 || prefix.getNumBytes() > state.getVisiblePrefix()
        || physicalLength < state.getVisiblePrefix()
        || physicalLength > state.getMaximumLength()
        || !prefix.getBlockPoolId().equals(state.getBlock().getBlockPoolId())
        || prefix.getBlockId() != state.getBlock().getBlockId()
        || prefix.getGenerationStamp() != state.getBlock().getGenerationStamp()) {
      throw new IOException("Invalid protected physical prefix result");
    }
    this.prefix = new ExtendedBlock(prefix);
    this.state = state;
    this.physicalLength = physicalLength;
    this.digest = digest.clone();
    this.lastVisibleChecksum = lastVisibleChecksum.clone();
    this.synced = synced;
  }
  public ExtendedBlock getPrefix() {
    return new ExtendedBlock(prefix);
  }
  public DatacenterAsyncReplicaState getState() {
    return state;
  }
  public long getPhysicalLength() {
    return physicalLength;
  }
  public byte[] getDigest() {
    return digest.clone();
  }
  public byte[] getLastVisibleChecksum() {
    return lastVisibleChecksum.clone();
  }
  public boolean isSynced() {
    return synced;
  }
}
