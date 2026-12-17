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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdfs.ExtendedBlockId;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;

/**
 * DN-local exclusion of overlapping guarded replacements.
 * This does not reserve the namespace or exclude other block operations.
 */
final class DatacenterMovementTargetGuard {
  private final Set<ExtendedBlockId> inFlight = ConcurrentHashMap.newKeySet();

  Lease acquire(ExtendedBlock block) {
    ExtendedBlockId id = ExtendedBlockId.fromExtendedBlock(block);
    return inFlight.add(id) ? new Lease(id) : null;
  }

  int pending() {
    return inFlight.size();
  }

  final class Lease implements AutoCloseable {
    private final ExtendedBlockId id;
    private final AtomicBoolean closed = new AtomicBoolean();

    private Lease(ExtendedBlockId id) {
      this.id = id;
    }

    @Override
    public void close() {
      if (closed.compareAndSet(false, true)) {
        inFlight.remove(id);
      }
    }
  }
}
