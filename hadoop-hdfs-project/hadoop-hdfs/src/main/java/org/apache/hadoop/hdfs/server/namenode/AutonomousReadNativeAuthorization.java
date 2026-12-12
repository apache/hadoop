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
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Caller;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecurityEvidence;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecurityGeneration;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecuritySource;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.security.HadoopKerberosName;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;

/**
 * Restricted native static authorization attestation. Does not issue block tokens,
 * grant data access or attest external providers, service policies or dynamic groups.
 */
@InterfaceAudience.Private
final class AutonomousReadNativeAuthorization implements SecuritySource {
  interface IdentitySource {
    Identity current() throws IOException;
  }

  /** Server-only current authentication capture; never client-deserialized. */
  static final class Identity {
    private final Caller caller;
    private final UserGroupInformation user;

    Identity(Caller caller, UserGroupInformation user) {
      this.caller = caller;
      this.user = user;
    }
  }

  static final class Binding {
    private final AutonomousReadNativeAuthorization owner;
    private final AutonomousReadNodeEvidence node;
    private final String digest;
    private final String principal;
    private final Object generation;
    private final long maxAgeMs;
    private final FSPermissionChecker checker;

    private Binding(AutonomousReadNativeAuthorization owner, AutonomousReadNodeEvidence node,
        String digest, String principal, Object generation, long maxAgeMs,
        FSPermissionChecker checker) {
      this.owner = owner;
      this.node = node;
      this.digest = digest;
      this.principal = principal;
      this.generation = generation;
      this.maxAgeMs = maxAgeMs;
      this.checker = checker;
    }

    boolean isGenerationCurrent() {
      return owner.generation.matches(generation);
    }

    void requireCurrent() throws IOException {
      if (!owner.namesystem.hasReadLock(RwLockMode.GLOBAL)) {
        throw new IOException("Autonomous authorization requires GLOBAL read lock");
      }
      AutonomousReadStaticSecurity.Snapshot profile = owner.currentProfile();
      Identity identity = owner.identity.current();
      if (!isGenerationCurrent() || !node.belongsTo(owner.namesystem)
          || node.getRemainingMs(maxAgeMs) <= 0 || !digest.equals(profile.getDigest())
          || !owner.matchesIdentity(identity, principal)) {
        throw unavailable();
      }
    }

    FSPermissionChecker permissionChecker() throws IOException {
      requireCurrent();
      return checker;
    }
  }

  private final FSNamesystem namesystem;
  private final long maximumAgeMs;
  private final IdentitySource identity;
  private final SecurityGeneration generation = new SecurityGeneration();
  private String lastDigest;

  AutonomousReadNativeAuthorization(FSNamesystem namesystem, long maximumAgeMs) {
    this(namesystem, maximumAgeMs,
        () -> new Identity(Caller.fromCurrentRpc(), Server.getRemoteUser()));
  }

  AutonomousReadNativeAuthorization(FSNamesystem namesystem, long maximumAgeMs,
      IdentitySource identity) {
    if (maximumAgeMs <= 0) {
      throw new IllegalArgumentException("Positive original authorization age cap required");
    }
    this.namesystem = Objects.requireNonNull(namesystem);
    this.maximumAgeMs = maximumAgeMs;
    this.identity = Objects.requireNonNull(identity);
  }

  @Override
  public SecurityEvidence attest(Caller caller, AutonomousReadNodeEvidence node, long maxAgeMs)
      throws IOException {
    long cap = Math.min(maxAgeMs, maximumAgeMs);
    if (caller == null || node == null || !node.belongsTo(namesystem) || cap <= 0) {
      throw unavailable();
    }
    namesystem.readLock(RwLockMode.GLOBAL);
    try {
      AutonomousReadStaticSecurity.Snapshot profile = currentProfile();
      String verifiedDigest = node.getStaticSecurityDigest();
      if (verifiedDigest == null || !verifiedDigest.equals(profile.getDigest())
          || node.getRemainingMs(cap) <= 0) {
        throw unavailable();
      }
      Object stamp = generation.snapshot();
      Identity current = identity.current();
      String principal = caller.getPrincipal();
      if (!matchesIdentity(current, principal)) {
        throw unavailable();
      }
      String shortName = new HadoopKerberosName(principal).getShortName();
      if (!shortName.equals(current.user.getShortUserName())) {
        throw unavailable();
      }
      Set<String> groups = profile.getExplicitGroups(shortName);
      if (groups == null) {
        throw unavailable();
      }
      FSPermissionChecker nativeChecker = namesystem.getPermissionChecker();
      if (!shortName.equals(nativeChecker.getUser())) {
        throw unavailable();
      }
      FSPermissionChecker frozen = nativeChecker.forAutonomousRead(principal, profile.getFsOwner(),
          profile.getSupergroup(), groups);
      Binding binding = new Binding(this, node, verifiedDigest, principal, stamp, cap, frozen);
      binding.requireCurrent();
      // Preserve the original active proof timestamp, never the local bind/open time.
      return new SecurityEvidence(principal, node, node.getVerifiedAtMs(), cap, generation,
          binding);
    } finally {
      namesystem.readUnlock(RwLockMode.GLOBAL, "bindAutonomousAuthorization");
    }
  }

  private boolean matchesIdentity(Identity current, String principal) {
    return current != null && current.caller != null && current.caller.hasProtectedTicket()
        && current.user != null && principal != null
        && principal.equals(current.caller.getPrincipal())
        && principal.equals(current.user.getUserName()) && current.user.getRealUser() == null
        && current.user.getAuthenticationMethod() == AuthenticationMethod.KERBEROS;
  }

  /** Memory-only profile capture under GLOBAL; changed/unsupported context revokes old bindings. */
  private AutonomousReadStaticSecurity.Snapshot currentProfile() throws IOException {
    AutonomousReadStaticSecurity.Snapshot snapshot =
        namesystem.getAutonomousStaticSecuritySnapshot();
    String digest = snapshot == null ? null : snapshot.getDigest();
    synchronized (this) {
      if (!Objects.equals(lastDigest, digest)) {
        generation.revoke();
        lastDigest = digest;
      }
    }
    if (snapshot == null) {
      throw unavailable();
    }
    return snapshot;
  }

  private static IOException unavailable() {
    return new IOException("Autonomous native authorization evidence unavailable");
  }
}
