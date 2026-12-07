/*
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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/** Volatile negative inventory evidence, never receipt credit or mutation authority. */
final class DatacenterAsyncReplicaAbsenceTracker {
  private static final class Observation {
    private final Object registration;
    private final long epoch;
    private final long sequence;

    Observation(DatanodeStorageInfo storage, long epoch) {
      registration = storage.getAsyncReportRegistration();
      this.epoch = epoch;
      sequence = storage.getAsyncReportSequence();
    }
  }

  private final ConcurrentMap<List<Object>, Observation> missing = new ConcurrentHashMap<>();

  private List<Object> key(DatacenterAsyncBlockRecord.Identity id, String uuid, String storage) {
    var block = id.getBlock();
    return Arrays.asList(id.getFileId(), block.getBlockPoolId(), block.getBlockId(),
        block.getGenerationStamp(), block.getNumBytes(), uuid, storage);
  }

  boolean confirmed(DatacenterAsyncBlockRecord.Identity id, DatanodeStorageInfo storage,
      long epoch) {
    var key = key(id, storage.getDatanodeDescriptor().getDatanodeUuid(), storage.getStorageID());
    var observation = missing.compute(key, (unused, old) -> old == null
        || old.registration != storage.getAsyncReportRegistration() || old.epoch != epoch
        || storage.getAsyncReportSequence() < old.sequence ? new Observation(storage, epoch) : old);
    // The first future report may already have been in flight at the floor. The native
    // BPServiceActor collects the next report after the preceding report RPC completes.
    return storage.getAsyncReportSequence() - observation.sequence >= 2;
  }

  void reset(DatacenterAsyncBlockRecord.Identity id, String uuid, String storage) {
    missing.remove(key(id, uuid, storage));
  }

  void clear() {
    missing.clear();
  }
}
