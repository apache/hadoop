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
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongSupplier;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;

/**
 * Server-owned bounded sessions. No wire request can supply Caller, SecurityEvidence
 * or node evidence. Production group/provider attestation and the RPC adapter must
 * establish these before this registry can be exposed to clients.
 * Lock order: no namespace acquisition or user operation while holding this monitor.
 */
@InterfaceAudience.Private
final class AutonomousReadSessionRegistry implements Closeable {
  interface EvidenceSource {
    AutonomousReadNodeEvidence export(long minimumTxId, long epochFloor) throws IOException;
  }

  interface SecuritySource {
    SecurityEvidence attest(Caller caller, AutonomousReadNodeEvidence node, long maxAgeMs)
        throws IOException;
  }

  interface OperationFactory<T> {
    AutonomousReadView.MetadataOperation<T> create(SecurityEvidence evidence) throws IOException;
  }

  /** Exact authenticated identity and ticket bound; no short-name ownership. */
  static final class Caller {
    private final String principal;
    private final long ticketEndTime;
    private final String qop;

    Caller(String principal, long ticketEndTime, String qop) {
      this.principal = principal;
      this.ticketEndTime = ticketEndTime;
      this.qop = qop;
    }

    String getPrincipal() {
      return principal;
    }

    boolean hasProtectedTicket() {
      return ticketEndTime > 0 && ("auth-int".equals(qop) || "auth-conf".equals(qop));
    }

    static Caller fromCurrentRpc() throws IOException {
      UserGroupInformation remote = Server.getRemoteUser();
      if (remote == null || remote.getRealUser() != null
          || remote.getAuthenticationMethod() != AuthenticationMethod.KERBEROS) {
        throw unavailable();
      }
      return new Caller(remote.getUserName(), Server.getRemoteKerberosTicketExpiryTime(),
          Server.getRemoteEstablishedQOP());
    }
  }

  /** Provider/config owner rotates this stamp; a revoked generation never returns. */
  static final class SecurityGeneration {
    private volatile Object current = new Object();

    void revoke() {
      current = new Object();
    }

    Object snapshot() {
      return current;
    }

    boolean matches(Object stamp) {
      return current == stamp;
    }
  }

  /**
   * Server-only ORIGINAL-age group/provider attestation at this namespace cut.
   * Constructing this from current lookup time in an isolated DC is forbidden.
   * The adapter must bind the actual permission checker to these same identities,
   * groups and provider/config generation. Its owner must revoke on provider/config
   * changes. This class does not implement that adapter.
   */
  static final class SecurityEvidence {
    private final String principal;
    private final AutonomousReadNodeEvidence node;
    private final AutonomousReadNativeAuthorization.Binding binding;
    private final long verifiedAtMs;
    private final long validForMs;
    private final SecurityGeneration owner;
    private final Object generation;

    SecurityEvidence(String principal, AutonomousReadNodeEvidence node, long verifiedAtMs,
        long validForMs, SecurityGeneration owner) {
      this(principal, node, verifiedAtMs, validForMs, owner, null);
    }

    SecurityEvidence(String principal, AutonomousReadNodeEvidence node, long verifiedAtMs,
        long validForMs, SecurityGeneration owner,
        AutonomousReadNativeAuthorization.Binding binding) {
      this.principal = principal;
      this.node = node;
      this.binding = binding;
      this.verifiedAtMs = verifiedAtMs;
      this.validForMs = validForMs;
      this.owner = owner;
      this.generation = owner == null ? null : owner.current;
    }

    AutonomousReadNativeAuthorization.Binding getNativeBinding() throws IOException {
      if (binding == null) {
        throw unavailable();
      }
      return binding;
    }

    private long remaining(long now) {
      try {
        long age = Math.subtractExact(now, verifiedAtMs);
        return validForMs > 0 && age >= 0 && age < validForMs
            && owner != null && generation == owner.current && node != null
            && node.getRemainingMs() > 0 && (binding == null || binding.isGenerationCurrent())
            ? validForMs - age : -1;
      } catch (RuntimeException invalid) {
        return -1;
      }
    }
  }

  static final class Options {
    private final boolean enabled;
    private final int maximum;
    private final int perPrincipal;
    private final long lifetimeMs;
    private final long proofAgeMs;
    private final long clockSkewMs;

    Options(boolean enabled, int maximum, int perPrincipal, long lifetimeMs,
        long proofAgeMs, long clockSkewMs) {
      if (maximum <= 0 || perPrincipal <= 0 || perPrincipal > maximum
          || lifetimeMs <= 0 || proofAgeMs <= 0 || clockSkewMs < 0) {
        throw new IllegalArgumentException("Invalid autonomous session bounds");
      }
      this.enabled = enabled;
      this.maximum = maximum;
      this.perPrincipal = perPrincipal;
      this.lifetimeMs = lifetimeMs;
      this.proofAgeMs = proofAgeMs;
      this.clockSkewMs = clockSkewMs;
    }
  }

  private static final class Entry {
    private final String handle = UUID.randomUUID().toString();
    private final Caller owner;
    private final AutonomousReadNodeEvidence node;
    private final SecurityEvidence security;
    private final long deadline;
    private final long maxAgeMs;
    private long minimum;

    private Entry(Caller owner, AutonomousReadNodeEvidence node, SecurityEvidence security,
        long deadline, long maxAgeMs, long minimum) {
      this.owner = owner;
      this.node = node;
      this.security = security;
      this.deadline = deadline;
      this.maxAgeMs = maxAgeMs;
      this.minimum = minimum;
    }
  }

  static final class Info {
    private final String handle;
    private final long txId;
    private final long epoch;
    private final long remainingMs;

    private Info(Entry entry, long remainingMs) {
      this.handle = entry.handle;
      this.txId = entry.node.getTxId();
      this.epoch = entry.node.getEpoch();
      this.remainingMs = remainingMs;
    }

    String getHandle() {
      return handle;
    }

    long getTxId() {
      return txId;
    }

    long getEpoch() {
      return epoch;
    }

    long getRemainingMs() {
      return remainingMs;
    }
  }

  private static final class Now {
    private final long mono;
    private final long wall;

    private Now(long mono, long wall) {
      this.mono = mono;
      this.wall = wall;
    }
  }

  private final Options options;
  private final EvidenceSource source;
  private final LongSupplier monotonic;
  private final LongSupplier wall;
  private final Map<String, Entry> sessions = new HashMap<>();
  private Object generation = new Object();
  private boolean closed;
  private boolean clockSeen;
  private boolean clockFault;
  private long lastMono;
  private long lastWall;

  AutonomousReadSessionRegistry(Options options, EvidenceSource source,
      LongSupplier monotonic, LongSupplier wall) {
    this.options = options;
    this.source = source;
    this.monotonic = monotonic;
    this.wall = wall;
  }

  String open(Caller caller, boolean optedIn, long minimum, long epochFloor,
      long requestedLifetimeMs, long requestedMaxAgeMs, SecuritySource securitySource)
      throws IOException {
    final Object openingGeneration;
    final long maxAge = Math.min(requestedMaxAgeMs, options.proofAgeMs);
    synchronized (this) {
      Now now = now();
      requireEnabled();
      if (!optedIn || minimum < 0 || epochFloor < 0 || requestedLifetimeMs <= 0 || maxAge <= 0
          || !validCaller(caller, now) || securitySource == null) {
        throw unavailable();
      }
      purge(now);
      requireCapacity(caller.principal);
      openingGeneration = generation;
    }
    // Source may take the namespace lock. Never do this under the registry monitor.
    AutonomousReadNodeEvidence node = source.export(minimum, epochFloor);
    synchronized (this) {
      requireEnabled();
      if (openingGeneration != generation || node == null) {
        throw unavailable();
      }
    }
    // Attestation may acquire GLOBAL. It receives this exact server-selected witness.
    SecurityEvidence security = securitySource.attest(caller, node, maxAge);
    synchronized (this) {
      Now now = now();
      requireEnabled();
      if (openingGeneration != generation || node == null || node.getTxId() < minimum
          || node.getEpoch() < epochFloor || security == null
          || !caller.principal.equals(security.principal) || security.node == null
          || !security.node.sameProof(node) || !validCaller(caller, now)) {
        throw unavailable();
      }
      long remaining = Math.min(Math.min(node.getRemainingMs(maxAge), security.remaining(now.mono)),
          Math.min(ticketRemaining(caller, now),
              Math.min(options.lifetimeMs, requestedLifetimeMs)));
      if (remaining <= 0) {
        throw unavailable();
      }
      final long deadline;
      try {
        deadline = Math.addExact(now.mono, remaining);
      } catch (ArithmeticException overflow) {
        throw unavailable();
      }
      purge(now);
      requireCapacity(caller.principal);
      Entry entry = new Entry(caller, node, security, deadline, maxAge, minimum);
      if (sessions.putIfAbsent(entry.handle, entry) != null) {
        throw unavailable();
      }
      return entry.handle;
    }
  }

  <T> T read(String handle, Caller caller, long minimum,
      AutonomousReadView.MetadataOperation<T> operation) throws IOException {
    return readBound(handle, caller, minimum, security -> operation);
  }

  <T> T readBound(String handle, Caller caller, long minimum, OperationFactory<T> factory)
      throws IOException {
    final Entry entry;
    final long floor;
    synchronized (this) {
      entry = lookup(handle, caller);
      if (minimum < 0 || factory == null) {
        throw unavailable();
      }
      // Even a rejected high-minimum attempt must not silently regress this session.
      entry.minimum = Math.max(entry.minimum, minimum);
      floor = entry.minimum;
    }
    AutonomousReadView.MetadataOperation<T> operation = factory.create(entry.security);
    if (operation == null) {
      throw unavailable();
    }
    check(entry, caller);
    T result = entry.node.read(new AutonomousReadAdmission.Limits(true, options.proofAgeMs),
        true, floor, entry.maxAgeMs, new AutonomousReadView.MetadataOperation<T>() {
          @Override
          public AutonomousReadAdmission.FileState fileState() throws IOException {
            check(entry, caller);
            checkBinding(entry);
            return operation.fileState();
          }

          @Override
          public AutonomousReadAdmission.Access access() throws IOException {
            check(entry, caller);
            checkBinding(entry);
            return operation.access();
          }

          @Override
          public T materialize(AutonomousReadAdmission.Decision decision) throws IOException {
            check(entry, caller);
            checkBinding(entry);
            T value = operation.materialize(decision);
            checkBinding(entry);
            check(entry, caller);
            return value;
          }
        });
    check(entry, caller);
    return result;
  }

  synchronized AutonomousReadNativeAuthorization.Binding nativeBinding(String handle, Caller caller)
      throws IOException {
    return lookup(handle, caller).security.getNativeBinding();
  }

  synchronized Info describe(String handle, Caller caller) throws IOException {
    Entry entry = lookup(handle, caller);
    Now now = now();
    if (!live(entry, now) || entry.node.getTxId() < entry.minimum) {
      throw unavailable();
    }
    long remaining = Math.min(entry.deadline - now.mono,
        Math.min(entry.node.getRemainingMs(entry.maxAgeMs), entry.security.remaining(now.mono)));
    remaining = Math.min(remaining, ticketRemaining(caller, now));
    if (remaining <= 0) {
      throw unavailable();
    }
    return new Info(entry, remaining);
  }

  synchronized void closeSession(String handle, Caller caller) throws IOException {
    if (handle == null || handle.length() != 36 || caller == null || caller.principal == null) {
      throw unavailable();
    }
    Entry entry = sessions.get(handle);
    if (entry != null && !entry.owner.principal.equals(caller.principal)) {
      throw unavailable();
    }
    sessions.remove(handle);
  }

  synchronized void invalidate() {
    generation = new Object();
    sessions.clear();
  }

  @Override
  public synchronized void close() {
    closed = true;
    invalidate();
  }

  synchronized int size() throws IOException {
    purge(now());
    return sessions.size();
  }

  /** Called only by metadata callbacks under GLOBAL, never under the registry monitor. */
  private void checkBinding(Entry entry) throws IOException {
    if (entry.security.binding != null) {
      entry.security.binding.requireCurrent();
    }
  }

  private synchronized void check(Entry entry, Caller caller) throws IOException {
    if (lookup(entry.handle, caller) != entry || entry.node.getTxId() < entry.minimum) {
      throw unavailable();
    }
  }

  private Entry lookup(String handle, Caller caller) throws IOException {
    Now now = now();
    requireEnabled();
    if (handle == null || handle.length() != 36 || !validCaller(caller, now)) {
      throw unavailable();
    }
    Entry entry = sessions.get(handle);
    if (entry == null || !entry.owner.principal.equals(caller.principal)) {
      throw unavailable();
    }
    if (!live(entry, now)) {
      sessions.remove(handle);
      throw unavailable();
    }
    return entry;
  }

  private boolean live(Entry entry, Now now) {
    return now.mono < entry.deadline && validCaller(entry.owner, now)
        && entry.node.getRemainingMs(entry.maxAgeMs) > 0 && entry.security.remaining(now.mono) > 0;
  }

  private void purge(Now now) {
    Iterator<Entry> iterator = sessions.values().iterator();
    while (iterator.hasNext()) {
      if (!live(iterator.next(), now)) {
        iterator.remove();
      }
    }
  }

  private boolean validCaller(Caller caller, Now now) {
    return caller != null && caller.principal != null && !caller.principal.isEmpty()
        && ("auth-int".equals(caller.qop) || "auth-conf".equals(caller.qop))
        && ticketRemaining(caller, now) > 0;
  }

  private long ticketRemaining(Caller caller, Now now) {
    try {
      return Math.subtractExact(Math.subtractExact(caller.ticketEndTime, now.wall),
          options.clockSkewMs);
    } catch (ArithmeticException overflow) {
      return -1;
    }
  }

  private void requireCapacity(String principal) throws IOException {
    long owned = sessions.values().stream()
        .filter(e -> e.owner.principal.equals(principal)).count();
    if (sessions.size() >= options.maximum || owned >= options.perPrincipal) {
      throw unavailable();
    }
  }

  private void requireEnabled() throws IOException {
    if (!options.enabled || closed || clockFault) {
      throw unavailable();
    }
  }

  private Now now() throws IOException {
    long mono = monotonic.getAsLong();
    long real = wall.getAsLong();
    if (clockFault || (clockSeen && (mono < lastMono || real < lastWall))) {
      clockFault = true;
      invalidate();
      throw unavailable();
    }
    clockSeen = true;
    lastMono = mono;
    lastWall = real;
    return new Now(mono, real);
  }

  private static IOException unavailable() {
    return new IOException("Autonomous read session unavailable");
  }
}
