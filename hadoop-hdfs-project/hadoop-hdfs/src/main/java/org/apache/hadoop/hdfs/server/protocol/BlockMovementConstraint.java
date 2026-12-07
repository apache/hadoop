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
package org.apache.hadoop.hdfs.server.protocol;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.net.NodeBase;

/** A source-bound rack allowlist for opt-in, same-DC block movement. */
@InterfaceAudience.Private
public final class BlockMovementConstraint {
  private final String sourceUuid;
  private final Set<String> destinationRacks;

  public BlockMovementConstraint(String sourceUuid, Collection<String> destinationRacks) {
    if (sourceUuid == null || sourceUuid.isEmpty() || destinationRacks == null) {
      throw new IllegalArgumentException("Missing movement source or rack allowlist");
    }
    Set<String> racks = new TreeSet<>();
    for (String rack : destinationRacks) {
      if (rack == null || !rack.startsWith("/") || !rack.equals(NodeBase.normalize(rack))) {
        throw new IllegalArgumentException("Movement racks must be normalized absolute paths");
      }
      racks.add(rack);
    }
    this.sourceUuid = sourceUuid;
    this.destinationRacks = Collections.unmodifiableSet(racks);
  }

  public String getSourceUuid() {
    return sourceUuid;
  }

  public Set<String> getDestinationRacks() {
    return destinationRacks;
  }

  public boolean allows(DatanodeInfo source, DatanodeInfo target) {
    return sourceUuid.equals(source.getDatanodeUuid())
        && destinationRacks.contains(target.getNetworkLocation());
  }
}
