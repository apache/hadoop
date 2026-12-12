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
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.DatanodeInfoWithStorage;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Caller;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Info;
import org.apache.hadoop.net.NodeBase;
import org.apache.hadoop.util.Time;

/** Native permissions at exact C, bounded one-block materialization, no network under GLOBAL. */
final class AutonomousReadBlockGrants {
  private final FSNamesystem namesystem;
  private final AutonomousReadSessionRegistry registry;
  private final String boot;
  private final long skewMs;
  private final Map<String, String> rackMap;

  AutonomousReadBlockGrants(FSNamesystem namesystem, AutonomousReadSessionRegistry registry,
      String boot, Configuration conf, long skewMs) {
    this.namesystem = namesystem;
    this.registry = registry;
    this.boot = boot;
    this.skewMs = skewMs;
    String ns = DFSUtil.getNamenodeNameServiceId(conf);
    String key = BlockPlacementPolicyDatacenter.RACK_MAP_KEY;
    if (ns != null && conf.get(key + "." + ns) != null) {
      key += "." + ns;
    }
    Map<String, String> mapping = new HashMap<>();
    for (String value : conf.getTrimmedStringCollection(key)) {
      int separator = value.indexOf('=');
      if (separator <= 0 || separator == value.length() - 1) {
        throw new IllegalArgumentException("Invalid autonomous rack/datacenter mapping");
      }
      String rack = value.substring(0, separator).trim();
      String dc = value.substring(separator + 1).trim();
      if (!rack.startsWith("/") || dc.isEmpty()) {
        throw new IllegalArgumentException("Invalid autonomous rack/datacenter mapping");
      }
      String previous = mapping.putIfAbsent(NodeBase.normalize(rack), dc);
      if (previous != null && !previous.equals(dc)) {
        throw new IllegalArgumentException("Conflicting autonomous rack/datacenter mapping");
      }
    }
    rackMap = Collections.unmodifiableMap(mapping);
  }

  AutonomousReadBlock get(String cookie, Caller caller, String path, long offset,
      long minimum, String dc) throws IOException {
    if (path == null || path.length() > 8000 || !DFSUtil.isValidName(path)
        || offset < 0 || offset == Long.MAX_VALUE || minimum < 0
        || dc == null || dc.isEmpty() || dc.length() > 128 || !rackMap.containsValue(dc)) {
      throw new IOException("Invalid autonomous file request or unknown datacenter mapping");
    }
    return registry.readBound(cookie, caller, minimum, security -> {
      AutonomousReadNativeAuthorization.Binding binding = security.getNativeBinding();
      return new AutonomousReadView.MetadataOperation<AutonomousReadBlock>() {
        private FSDirStatAndListingOp.GetBlockLocationsResult nativeResult;
        private INodeFile inode;
        private long fileLength;
        private LocatedBlock selected;

        @Override
        public AutonomousReadAdmission.FileState fileState() throws IOException {
          nativeResult = FSDirStatAndListingOp.getBlockLocations(namesystem.getFSDirectory(),
              binding.permissionChecker(), path, offset, 1, false);
          INodesInPath iip = nativeResult.getIIp();
          inode = iip.getLastINode().asFile();
          if (iip.isRaw() || iip.isSnapshot()) {
            return AutonomousReadAdmission.FileState.UNKNOWN;
          }
          if (inode.isUnderConstruction()) {
            return AutonomousReadAdmission.FileState.UNDER_CONSTRUCTION;
          }
          if (inode.isStriped()) {
            return AutonomousReadAdmission.FileState.ERASURE_CODED;
          }
          if (FSDirEncryptionZoneOp.isInAnEZ(namesystem.getFSDirectory(), iip)) {
            return AutonomousReadAdmission.FileState.ENCRYPTED;
          }
          fileLength = nativeResult.blocks == null ? inode.computeFileSizeNotIncludingLastUcBlock()
              : nativeResult.blocks.getFileLength();
          if (nativeResult.blocks != null && nativeResult.blocks.locatedBlockCount() > 0) {
            LocatedBlock original = nativeResult.blocks.get(0);
            BlockInfo stored = namesystem.getBlockManager().getStoredBlock(
                original.getBlock().getLocalBlock());
            if (stored == null || !stored.isComplete()) {
              return AutonomousReadAdmission.FileState.UNDER_CONSTRUCTION;
            }
            selected = localCandidates(original, dc);
          }
          return AutonomousReadAdmission.FileState.CLOSED_REPLICATED;
        }

        @Override
        public AutonomousReadAdmission.Access access() {
          // This is candidate presence, not a promise of future reachability or
          // physical GS. The DN checks its exact FINALIZED pair before serving.
          boolean eof = offset >= fileLength;
          return new AutonomousReadAdmission.Access(eof || selected != null, true);
        }

        @Override
        public AutonomousReadBlock materialize(AutonomousReadAdmission.Decision decision)
            throws IOException {
          long wallStart = Time.now();
          Info info = registry.describe(cookie, caller);
          if (selected != null) {
            long remaining = info.getRemainingMs();
            if (remaining <= skewMs) {
              throw new IOException("Insufficient original budget for DataNode clock margin");
            }
            final long expiry;
            try {
              expiry = Math.addExact(wallStart, remaining - skewMs);
            } catch (ArithmeticException overflow) {
              throw new IOException("Invalid autonomous block deadline", overflow);
            }
            if (namesystem.getBlockManager().getBlockTokenSecretManager() == null) {
              throw new IOException("Autonomous blocks require native block-token security");
            }
            selected.setBlockToken(namesystem.getBlockManager().getBlockTokenSecretManager()
                .generateAutonomousReadToken(caller.getPrincipal(), selected.getBlock(), expiry));
          }
          // Original proof/security/caller lifetime is checked again by readBound.
          Info finalInfo = registry.describe(cookie, caller);
          AutonomousReadSession scope = new AutonomousReadSession(namesystem.getBlockPoolId(),
              boot, cookie, finalInfo.getTxId(), finalInfo.getEpoch(), finalInfo.getRemainingMs());
          return new AutonomousReadBlock(scope, inode.getId(), fileLength,
              offset, dc, selected);
        }
      };
    });
  }

  private LocatedBlock localCandidates(LocatedBlock original, String dc) {
    if (original.isCorrupt() || original.isStriped()) {
      return null;
    }
    List<DatanodeInfo> nodes = new ArrayList<>();
    List<String> ids = new ArrayList<>();
    List<StorageType> types = new ArrayList<>();
    for (DatanodeInfoWithStorage node : original.getLocations()) {
      if (dc.equals(rackMap.get(NodeBase.normalize(node.getNetworkLocation())))) {
        nodes.add(node);
        ids.add(node.getStorageID());
        types.add(node.getStorageType());
      }
    }
    if (nodes.isEmpty()) {
      return null;
    }
    return new LocatedBlock(original.getBlock(), nodes.toArray(new DatanodeInfo[0]),
        ids.toArray(new String[0]), types.toArray(new StorageType[0]),
        original.getStartOffset(), false, null);
  }
}
