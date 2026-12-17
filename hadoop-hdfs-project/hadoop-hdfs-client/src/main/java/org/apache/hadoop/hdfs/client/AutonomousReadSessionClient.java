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
package org.apache.hadoop.hdfs.client;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.apache.hadoop.ipc.RpcCallDeadline;
import javax.net.SocketFactory;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.ClientGSIContext;
import org.apache.hadoop.hdfs.BlockReader;
import org.apache.hadoop.hdfs.client.impl.AutonomousReadBlockReader;
import org.apache.hadoop.hdfs.NameNodeProxiesClient;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.apache.hadoop.util.Time;

/**
 * Explicit physical-peer session and single-block client. No automatic stale
 * fallback. Reconnect keeps namespace, minimum TXID and epoch; it cannot reset
 * causal history or carry an old cookie to another NameNode. Both client opt-ins
 * are mandatory. Original proof age is never replaced with local open time.
 */
@InterfaceAudience.Private
public final class AutonomousReadSessionClient implements Closeable {
  public static final String PREFIX = "dfs.client.autonomous.reads.";
  public static final String ENABLED_KEY = DatacenterConfigKeys.CLIENT_AUTONOMOUS_READS_ENABLED;
  public static final String STALE_AUTHORIZATION_KEY =
      DatacenterConfigKeys.CLIENT_AUTONOMOUS_READS_ALLOW_STALE_AUTHORIZATION;
  private final Configuration conf;
  private final Configuration securityConfiguration;
  private AutonomousReadRpcProtection rpcProtection;
  private final UserGroupInformation user;
  private final long maxProofAgeMs;
  private final long lifetimeMs;
  private final AtomicLong minimum = new AtomicLong();
  private ClientProtocol proxy;
  private ClientGSIContext context;
  private AutonomousReadSession session;
  private String expectedPool;
  private long epochFloor;
  private long deadline;
  private long lastTime;
  private boolean clockSeen;
  private boolean clockFault;
  private boolean closed;

  public static AutonomousReadSessionClient connect(Configuration original,
      InetSocketAddress peer, UserGroupInformation user, int rpcTimeoutMs) throws IOException {
    requireSupportedClient(original, user);
    return new AutonomousReadSessionClient(original, peer, user, rpcTimeoutMs);
  }

  /** Validate opt-in/identity before attempting ordinary integrated open. */
  public static void requireSupportedClient(Configuration original, UserGroupInformation user)
      throws IOException {
    if (!original.getBoolean(ENABLED_KEY, false)
        || !original.getBoolean(STALE_AUTHORIZATION_KEY, false)) {
      throw new IOException(
          "Autonomous reads and bounded-stale authorization require client opt-in");
    }
    if (!UserGroupInformation.isSecurityEnabled() || user.getRealUser() != null
        || user.getAuthenticationMethod() != AuthenticationMethod.KERBEROS) {
      throw new IOException("Autonomous sessions require direct Kerberos client credentials");
    }
  }

  // Integration shares the logical client's causal floor; it never shares cookies.
  private LongSupplier minimumSource = () -> 0;
  private LongSupplier epochSource = () -> 0;
  private final int rpcTimeoutMs;

  synchronized void setMinimumSource(LongSupplier source, LongSupplier epoch) {
    minimumSource = source;
    epochSource = epoch;
  }

  private <T> T rpc(RpcCallDeadline.Invocation<T> operation) throws IOException {
    try {
      return RpcCallDeadline.invoke(rpcTimeoutMs, operation);
    } catch (IOException | RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IOException("Autonomous RPC failed", failure);
    }
  }

  private AutonomousReadSessionClient(Configuration original, InetSocketAddress peer,
      UserGroupInformation user, int rpcTimeoutMs) throws IOException {
    conf = new Configuration(original);
    securityConfiguration = new Configuration(original);
    this.user = user;
    this.rpcTimeoutMs = rpcTimeoutMs;
    maxProofAgeMs = conf.getLong(
        DatacenterConfigKeys.CLIENT_AUTONOMOUS_READS_MAX_PROOF_AGE_MS, 30000);
    lifetimeMs = conf.getLong(DatacenterConfigKeys.CLIENT_AUTONOMOUS_READS_LIFETIME_MS, 30000);
    if (maxProofAgeMs <= 0 || lifetimeMs <= 0 || rpcTimeoutMs <= 0) {
      throw new IllegalArgumentException("Positive autonomous client bounds required");
    }
    conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    conf.setInt("ipc.client.rpc-timeout.ms", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.timeout", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setInt("ipc.client.connect.max.retries.on.sasl", 0);
    createPeer(peer);
  }

  private synchronized void createPeer(InetSocketAddress peer) throws IOException {
    if (peer == null || peer.isUnresolved()) {
      throw new IllegalArgumentException("Resolved physical NameNode endpoint required");
    }
    rpcProtection = AutonomousReadRpcProtection.forPeer(securityConfiguration, peer.getAddress());
    rpcProtection.configure(conf);
    context = new ClientGSIContext();
    proxy = NameNodeProxiesClient.createProxyWithAlignmentContext(peer, conf, user, false, null,
        context, new IsolatedSocketFactory(NetUtils.getDefaultSocketFactory(conf)));
  }

  public void observeMinimum(long txId) {
    if (txId < 0) {
      throw new IllegalArgumentException("Negative client minimum");
    }
    minimum.accumulateAndGet(txId, Math::max);
  }

  public synchronized long getMinimumTxId() {
    if (context != null) {
      minimum.accumulateAndGet(Math.max(0, context.getLastSeenStateId()), Math::max);
    }
    observeMinimum(Math.max(0, minimumSource.getAsLong()));
    return minimum.get();
  }

  public synchronized AutonomousReadSession open(long minimumTxId, long minimumEpoch)
      throws IOException {
    requireOpen();
    observeMinimum(minimumTxId);
    if (minimumEpoch < 0) {
      throw new IllegalArgumentException("Negative epoch floor");
    }
    epochFloor = Math.max(Math.max(epochFloor, minimumEpoch), epochSource.getAsLong());
    long started = now();
    if (session != null && started < deadline && session.getConfirmedTxId() >= getMinimumTxId()
        && session.getWriterEpoch() >= epochFloor) {
      return current();
    }
    closeCookie();
    started = now();
    long requestedMinimum = getMinimumTxId();
    long requestedEpoch = epochFloor;
    ClientProtocol owner = proxy;
    AutonomousReadSession reply = rpc(() -> owner.openAutonomousReadSession(true, true,
        requestedMinimum, requestedEpoch, lifetimeMs, maxProofAgeMs));
    try {
      rpcProtection.verify(proxy);
      long expires = Math.addExact(started, reply.getRemainingMs());
      if ((expectedPool != null && !expectedPool.equals(reply.getBlockPoolId()))
          || reply.getConfirmedTxId() < getMinimumTxId() || reply.getWriterEpoch() < epochFloor
          || now() >= expires) {
        throw new IOException("Late or regressing autonomous session response");
      }
      expectedPool = reply.getBlockPoolId();
      epochFloor = Math.max(epochFloor, reply.getWriterEpoch());
      observeMinimum(reply.getConfirmedTxId());
      session = reply;
      deadline = expires;
      return current();
    } catch (ArithmeticException overflow) {
      discard(reply);
      throw new IOException("Invalid autonomous client deadline");
    } catch (IOException invalid) {
      discard(reply);
      throw invalid;
    }
  }

  public synchronized AutonomousReadSession current() throws IOException {
    requireOpen();
    epochFloor = Math.max(epochFloor, epochSource.getAsLong());
    long remaining = deadline - now();
    if (session == null || remaining <= 0 || session.getConfirmedTxId() < getMinimumTxId()
        || session.getWriterEpoch() < epochFloor) {
      throw new IOException("Autonomous session expired or below client minimum");
    }
    return new AutonomousReadSession(session.getBlockPoolId(), session.getServerBootId(),
        session.getHandle(), session.getConfirmedTxId(), session.getWriterEpoch(), remaining);
  }

  /** Issue one block attempt under the already open, unchanged session/cut. */
  public synchronized AutonomousReadBlock getBlock(String path, long offset, String datacenter)
      throws IOException {
    AutonomousReadSession requested = current();
    long started = now();
    long requestedMinimum = getMinimumTxId();
    ClientProtocol owner = proxy;
    AutonomousReadBlock reply = rpc(() -> owner.getAutonomousReadBlock(requested.getBlockPoolId(),
        requested.getServerBootId(), requested.getHandle(), path, offset, requestedMinimum,
        datacenter));
    rpcProtection.verify(proxy);
    AutonomousReadSession scope = reply.getSession();
    if (!requested.getBlockPoolId().equals(scope.getBlockPoolId())
        || !requested.getServerBootId().equals(scope.getServerBootId())
        || !requested.getHandle().equals(scope.getHandle())
        || requested.getConfirmedTxId() != scope.getConfirmedTxId()
        || requested.getWriterEpoch() != scope.getWriterEpoch()) {
      throw new IOException("Autonomous block reply changed the open session/cut");
    }
    try {
      deadline = Math.min(deadline, Math.addExact(started, scope.getRemainingMs()));
    } catch (ArithmeticException overflow) {
      throw new IOException("Invalid autonomous block reply deadline", overflow);
    }
    current();
    return reply;
  }

  /** Explicit file stream; never renews or reconnects the open session. */
  public synchronized AutonomousReadInputStream openFile(String path, String datacenter,
      int timeoutMs) throws IOException {
    return new AutonomousReadInputStream(this, path, datacenter, timeoutMs);
  }

  /** Start one DN operation under the unchanged, live session. No implicit reopen. */
  public synchronized BlockReader openBlock(AutonomousReadBlock grant, int timeoutMs)
      throws IOException {
    AutonomousReadSession scope = current();
    AutonomousReadSession supplied = grant.getSession();
    if (!scope.getHandle().equals(supplied.getHandle())
        || !scope.getBlockPoolId().equals(supplied.getBlockPoolId())
        || !scope.getServerBootId().equals(supplied.getServerBootId())
        || scope.getConfirmedTxId() != supplied.getConfirmedTxId()
        || scope.getWriterEpoch() != supplied.getWriterEpoch()) {
      throw new IOException("Block descriptor belongs to a different autonomous session");
    }
    return AutonomousReadBlockReader.open(securityConfiguration, grant, timeoutMs,
        () -> current());
  }

  public synchronized void reconnect(InetSocketAddress peer) throws IOException {
    if (closed || clockFault) {
      throw new IOException("Autonomous logical client is closed or invalid");
    }
    if (peer == null || peer.isUnresolved()) {
      throw new IllegalArgumentException("Resolved physical NameNode endpoint required");
    }
    getMinimumTxId();
    try {
      closeCookie();
    } finally {
      if (proxy != null) {
        RPC.stopProxy(proxy);
        getMinimumTxId();
        proxy = null;
      }
    }
    createPeer(peer);
  }

  private void closeCookie() {
    if (session != null) {
      AutonomousReadSession previous = session;
      session = null;
      discard(previous);
    }
  }

  private void discard(AutonomousReadSession previous) {
    try {
      ClientProtocol owner = proxy;
      rpc(() -> {
        owner.closeAutonomousReadSession(previous.getBlockPoolId(), previous.getServerBootId(),
            previous.getHandle());
        return null;
      });
    } catch (IOException unavailable) {
      // Server expiry/quotas/lifecycle bound unreachable cleanup; no local renewal.
    }
  }

  private long now() throws IOException {
    long value = Time.monotonicNow();
    if (clockFault || (clockSeen && value < lastTime)) {
      clockFault = true;
      throw new IOException("Autonomous client clock invalid");
    }
    clockSeen = true;
    lastTime = value;
    return value;
  }

  private void requireOpen() throws IOException {
    if (closed || proxy == null || clockFault) {
      throw new IOException("Autonomous client is closed or invalid");
    }
  }

  @Override
  public synchronized void close() {
    if (!closed) {
      closed = true;
      try {
        closeCookie();
      } finally {
        if (proxy != null) {
          RPC.stopProxy(proxy);
          proxy = null;
        }
      }
    }
  }

  /** Per-owner cache key; delegates the configured transport without shared auth-only reuse. */
  private static final class IsolatedSocketFactory extends SocketFactory {
    private final SocketFactory delegate;

    private IsolatedSocketFactory(SocketFactory delegate) {
      this.delegate = delegate;
    }

    @Override
    public Socket createSocket() throws IOException {
      return delegate.createSocket();
    }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
      return delegate.createSocket(host, port);
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress local, int localPort)
        throws IOException {
      return delegate.createSocket(host, port, local, localPort);
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
      return delegate.createSocket(host, port);
    }

    @Override
    public Socket createSocket(InetAddress host, int port, InetAddress local, int localPort)
        throws IOException {
      return delegate.createSocket(host, port, local, localPort);
    }
  }
}
