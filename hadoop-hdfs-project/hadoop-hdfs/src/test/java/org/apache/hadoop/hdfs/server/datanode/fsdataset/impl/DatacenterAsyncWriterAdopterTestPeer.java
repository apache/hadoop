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

/** Injected IO failures, not power-cut simulation. */
public final class DatacenterAsyncWriterAdopterTestPeer {
  private DatacenterAsyncWriterAdopterTestPeer() { }
  public static org.apache.hadoop.hdfs.server.datanode.ReplicaBeingWritten preparedWriter(
      org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi<?> dataset,
      String pool, long block) {
    return ((FsDatasetImpl) dataset).getPreparedAsyncWriterForTesting(pool, block);
  }

  public static AutoCloseable failAt(String phase) {
    var old = DatacenterAsyncWriterAdopter.setHookForTests(current -> {
      if (current.equals(phase)) {
        throw new IOException("Injected adopted pair failure: " + phase);
      }
    });
    return () -> DatacenterAsyncWriterAdopter.setHookForTests(old);
  }
}
