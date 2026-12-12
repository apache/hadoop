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

import java.io.Closeable;
import java.io.IOException;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Caller;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Info;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;

/** Ephemeral per-NameNode session owner. No data RPC, journal write or persistent lease. */
@InterfaceAudience.Private
final class AutonomousReadSessions implements Closeable {
  static final String ENABLED_KEY = DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_ENABLED;

  /** Complete owner/request binding for the native same-call retry cache. */
  static final class OpenRequest {
    private final Caller caller;
    private final long minimum;
    private final long epochFloor;
    private final long lifetime;
    private final long maxAge;

    private OpenRequest(Caller caller, long minimum, long epochFloor, long lifetime, long maxAge) {
      this.caller = caller;
      this.minimum = minimum;
      this.epochFloor = epochFloor;
      this.lifetime = lifetime;
      this.maxAge = maxAge;
    }

    boolean sameRequest(OpenRequest other) {
      return other != null && caller.getPrincipal().equals(other.caller.getPrincipal())
          && minimum == other.minimum && epochFloor == other.epochFloor
          && lifetime == other.lifetime && maxAge == other.maxAge;
    }
  }

  static final class OpenResult {
    private final OpenRequest request;
    private final String handle;

    OpenResult(OpenRequest request, String handle) {
      this.request = request;
      this.handle = handle;
    }
  }

  private final FSNamesystem namesystem;
  private final String bootId = UUID.randomUUID().toString();
  private final AutonomousReadSessionRegistry registry;
  private final AutonomousReadNativeAuthorization authorization;
  private final AutonomousReadBlockGrants blocks;

  static AutonomousReadSessions create(FSNamesystem namesystem, Configuration conf) {
    if (!conf.getBoolean(ENABLED_KEY, false)) {
      return null;
    }
    if (!conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_READS_ENABLED_KEY, false)
        || !conf.getBoolean(DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_STATIC_SECURITY_ENABLED_KEY,
            false)
        || !conf.getBoolean(AutonomousReadNodeService.ENABLED_KEY, false)
        || !conf.getBoolean(
            DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_MONITOR_ALLOW_ISOLATED, false)
        || !UserGroupInformation.isSecurityEnabled() || !namesystem.isPermissionEnabled()
        || conf.getBoolean("hadoop.security.authorization", false)
        || !conf.getTrimmed(DFSConfigKeys.DFS_NAMENODE_INODE_ATTRIBUTES_PROVIDER_KEY,
            "").isEmpty()) {
      throw new IllegalArgumentException("Autonomous sessions require explicit monitor/isolation, "
          + "Kerberos and supported native static authorization; external/service policy "
          + "unsupported");
    }
    return new AutonomousReadSessions(namesystem, conf);
  }

  private AutonomousReadSessions(FSNamesystem namesystem, Configuration conf) {
    this.namesystem = namesystem;
    long maxAge = conf.getLong(
        DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_MAX_PROOF_AGE_MS, 30000);
    AutonomousReadSessionRegistry.Options options = new AutonomousReadSessionRegistry.Options(true,
        conf.getInt(DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_MAXIMUM, 1024),
        conf.getInt(DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_PER_PRINCIPAL, 64),
        conf.getLong(
            DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_LIFETIME_MS, 30000), maxAge,
        conf.getLong(DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_CLOCK_SKEW_MS, 5000));
    registry = new AutonomousReadSessionRegistry(options,
        namesystem.getAutonomousReadNodeService()::exportNodeEvidence,
        Time::monotonicNow, Time::now);
    authorization = new AutonomousReadNativeAuthorization(namesystem, maxAge);
    blocks = new AutonomousReadBlockGrants(namesystem, registry, bootId, conf,
        conf.getLong(DatacenterConfigKeys.NAMENODE_AUTONOMOUS_READS_SESSIONS_CLOCK_SKEW_MS, 5000));
  }

  OpenRequest prepare(boolean optedIn, boolean allowStaleAuthorization, long minimum,
      long epochFloor, long lifetime, long maxAge) throws IOException {
    Caller caller = Caller.fromCurrentRpc();
    if (!optedIn || !allowStaleAuthorization || !caller.hasProtectedTicket() || minimum < 0
        || epochFloor < 0 || lifetime <= 0 || maxAge <= 0) {
      throw unavailable();
    }
    return new OpenRequest(caller, minimum, epochFloor, lifetime, maxAge);
  }

  OpenResult open(OpenRequest request) throws IOException {
    String handle = registry.open(request.caller, true, request.minimum, request.epochFloor,
        request.lifetime, request.maxAge, authorization);
    return new OpenResult(request, handle);
  }

  AutonomousReadSession describe(OpenResult result, OpenRequest current) throws IOException {
    if (result == null || !result.request.sameRequest(current)) {
      throw unavailable();
    }
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      registry.nativeBinding(result.handle, current.caller).requireCurrent();
      Info info = registry.describe(result.handle, current.caller);
      return new AutonomousReadSession(namesystem.getBlockPoolId(), bootId, info.getHandle(),
          info.getTxId(), info.getEpoch(), info.getRemainingMs());
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "describeAutonomousSession");
    }
  }

  AutonomousReadBlock getBlock(String pool, String boot, String cookie, String path,
      long offset, long minimum, String dc) throws IOException {
    Caller caller = Caller.fromCurrentRpc();
    if (!caller.hasProtectedTicket() || !namesystem.getBlockPoolId().equals(pool)
        || !bootId.equals(boot)) {
      throw unavailable();
    }
    return blocks.get(cookie, caller, path, offset, minimum, dc);
  }

  void closeSession(String pool, String boot, String handle) throws IOException {
    Caller caller = Caller.fromCurrentRpc();
    if (!caller.hasProtectedTicket() || !namesystem.getBlockPoolId().equals(pool)
        || !bootId.equals(boot)) {
      throw unavailable();
    }
    registry.closeSession(handle, caller);
  }

  void invalidate() {
    registry.invalidate();
  }

  @Override
  public void close() {
    registry.close();
  }

  private static IOException unavailable() {
    return new IOException("Autonomous session request unavailable");
  }
}
