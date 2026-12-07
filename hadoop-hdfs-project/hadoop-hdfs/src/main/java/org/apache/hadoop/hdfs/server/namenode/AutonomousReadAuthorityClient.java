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
import java.net.InetSocketAddress;
import java.net.InetAddress;
import java.net.Socket;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import javax.net.SocketFactory;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.AutonomousReadRpcProtection;
import org.apache.hadoop.hdfs.ClientGSIContext;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.apache.hadoop.hdfs.NameNodeProxiesClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcResponseHeaderProto;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;

/** Owned direct authority connection with bounded native RPCs and aligned barriers. */
@InterfaceAudience.Private
final class AutonomousReadAuthorityClient implements Closeable {
  static final class StateContext extends ClientGSIContext {
    private volatile long latestResponse = -1;

    @Override
    public synchronized void receiveResponseState(RpcResponseHeaderProto header) {
      latestResponse = header.hasStateId() && !header.hasRouterFederatedState()
          ? header.getStateId() : -1;
      super.receiveResponseState(header);
    }
  }

  private final ClientProtocol proxy;
  private final StateContext context;
  private final Closeable closer;
  private final AtomicBoolean closed = new AtomicBoolean();

  static AutonomousReadAuthorityClient open(Configuration original, InetSocketAddress address,
      UserGroupInformation user, int rpcTimeoutMs) throws IOException {
    if (rpcTimeoutMs <= 0 || address.isUnresolved()) {
      throw new IllegalArgumentException("Resolved endpoint and positive RPC timeout required");
    }
    Configuration conf = new Configuration(original);
    conf.setInt("ipc.client.rpc-timeout.ms", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.timeout", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setBoolean(HdfsClientConfigKeys.Retry.POLICY_ENABLED_KEY, false);
    conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    StateContext state = new StateContext();
    ClientProtocol protocol = createOwnedProxy(conf, address, user, state);
    return new AutonomousReadAuthorityClient(protocol, state, () -> RPC.stopProxy(protocol));
  }

  /** All endpoints belong to the same configured namespace;no data RPC is routed. */
  static AutonomousReadAuthorityClient openCandidates(Configuration original,
      List<InetSocketAddress> addresses, String blockPoolId, UserGroupInformation user,
      int rpcTimeoutMs) throws IOException {
    if (rpcTimeoutMs <= 0 || addresses.isEmpty()
        || new HashSet<>(addresses).size() != addresses.size()
        || addresses.stream().anyMatch(InetSocketAddress::isUnresolved)) {
      throw new IllegalArgumentException(
          "Distinct resolved candidates and positive timeout required");
    }
    Configuration conf = new Configuration(original);
    conf.setInt("ipc.client.rpc-timeout.ms", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.timeout", rpcTimeoutMs);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.connect.max.retries.on.timeouts", 0);
    conf.setBoolean(HdfsClientConfigKeys.Retry.POLICY_ENABLED_KEY, false);
    conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    StateContext state = new StateContext();
    List<ClientProtocol> connections = new ArrayList<>();
    try {
      for (InetSocketAddress address : addresses) {
        connections.add(createOwnedProxy(conf, address, user, state));
      }
      ClientProtocol route = AutonomousReadAuthoritySelector.route(connections, blockPoolId);
      return new AutonomousReadAuthorityClient(route, state,
          () -> connections.forEach(RPC::stopProxy));
    } catch (IOException | RuntimeException failure) {
      connections.forEach(RPC::stopProxy);
      throw failure;
    }
  }

  /** The marker is minted only by this owner, never from a protobuf field. */
  static ClientProtocol createOwnedProxy(Configuration original, InetSocketAddress address,
      UserGroupInformation user, StateContext state) throws IOException {
    Configuration conf = new Configuration(original);
    boolean protectedProfile = conf.getBoolean(
        DFSConfigKeys.DFS_NAMENODE_AUTONOMOUS_STATIC_SECURITY_ENABLED_KEY, false);
    AutonomousReadRpcProtection protection = protectedProfile
        ? AutonomousReadRpcProtection.forPeer(original, address.getAddress()) : null;
    if (protectedProfile) {
      if (!UserGroupInformation.isSecurityEnabled() || user.getRealUser() != null
          || user.getAuthenticationMethod() != AuthenticationMethod.KERBEROS) {
        throw new IOException("Static security evidence requires direct Kerberos control identity");
      }
      protection.configure(conf);
      conf.setInt("ipc.client.connect.max.retries.on.sasl", 0);
      conf.setBoolean("ipc.client.fallback-to-simple-auth-allowed", false);
    }
    // ConnectionId equality omits QOP. A distinct factory isolates ClientCache so
    // an older auth-only connection can never satisfy this owner's protected RPC.
    SocketFactory sockets = new OwnedSocketFactory(NetUtils.getDefaultSocketFactory(conf));
    ClientProtocol nativeProxy = NameNodeProxiesClient.createProxyWithAlignmentContext(address,
        conf, user, false, null, state, sockets);
    return (ClientProtocol) Proxy.newProxyInstance(ClientProtocol.class.getClassLoader(),
        new Class<?>[]{ClientProtocol.class, Closeable.class}, (owner, method, arguments) -> {
          switch (method.getName()) {
          case "close":
            RPC.stopProxy(nativeProxy);
            return null;
          case "toString":
            return "OwnedAutonomousControlProxy";
          case "hashCode":
            return System.identityHashCode(owner);
          case "equals":
            return owner == arguments[0];
          case "msync":
          case "getAutonomousReadBoundary":
            // This owner has a distinct ClientCache factory. Keep invocation
            // and negotiated-connection inspection serialized, including direct
            // internal users of this restricted proxy. Close remains nonblocking.
            synchronized (nativeProxy) {
              try {
                Object result = method.invoke(nativeProxy, arguments);
                if (protectedProfile) {
                  protection.verify(nativeProxy);
                  if (result instanceof AutonomousReadBoundary) {
                    return ((AutonomousReadBoundary) result).withNativeIntegrityVerified();
                  }
                }
                return result;
              } catch (InvocationTargetException failure) {
                throw failure.getCause();
              }
            }
          default:
            throw new IOException("Authority proxy permits control RPCs only");
          }
        });
  }

  /** Identity-based cache ownership while preserving the configured socket implementation. */
  private static final class OwnedSocketFactory extends SocketFactory {
    private final SocketFactory delegate;

    private OwnedSocketFactory(SocketFactory delegate) {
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

  AutonomousReadAuthorityClient(ClientProtocol proxy, StateContext context, Closeable closer) {
    this.proxy = proxy;
    this.context = context;
    this.closer = closer;
  }

  synchronized void probe(AutonomousReadView view, long minimumTxId, int journalTimeoutMs)
      throws IOException {
    requireOpen();
    view.probeHealth(proxy, knownMinimum(minimumTxId), journalTimeoutMs);
    requireOpen();
  }

  synchronized void probe(AutonomousReadView view, long minimumTxId, int journalTimeoutMs,
      ReadOnlyJournalProbes journal) throws IOException {
    requireOpen();
    view.probeHealth(proxy, knownMinimum(minimumTxId), journalTimeoutMs, journal);
    requireOpen();
  }

  /** Capture this msync response,not an unrelated older aggregate context value. */
  synchronized long synchronizeMinimum(long minimumTxId) throws IOException {
    requireOpen();
    knownMinimum(minimumTxId);
    context.latestResponse = -1;
    proxy.msync();
    requireOpen();
    if (context.latestResponse < 0) {
      throw new IOException("Authority msync response lacks namespace state ID");
    }
    return knownMinimum(minimumTxId);
  }

  synchronized long recover(AutonomousReadView view, long minimumTxId, long budgetMs)
      throws IOException {
    if (budgetMs <= 0) {
      throw new IllegalArgumentException("Positive recovery budget required");
    }
    requireOpen();
    long started = Time.monotonicNow();
    AutonomousReadIsolationController.Recovery attempt =
        view.getIsolationController().beginRecoveryBarrier();
    long strictMinimum = synchronizeMinimum(minimumTxId);
    if (view.refresh(proxy, strictMinimum) != AutonomousReadProofReceiver.Outcome.ACCEPTED) {
      throw new IOException("Fresh synced prefix does not satisfy strict msync minimum");
    }
    requireOpen();
    return view.finishStrictRecovery(attempt, strictMinimum, started, budgetMs);
  }

  private long knownMinimum(long minimumTxId) {
    if (minimumTxId < 0) {
      throw new IllegalArgumentException("Negative minimum TXID");
    }
    return Math.max(minimumTxId, Math.max(0, context.getLastSeenStateId()));
  }

  private void requireOpen() throws IOException {
    if (closed.get()) {
      throw new IOException("Authority connection is closed");
    }
  }

  @Override
  public void close() throws IOException {
    // Do not wait for the operation monitor: closing the proxy interrupts pending RPCs.
    if (closed.compareAndSet(false, true)) {
      closer.close();
    }
  }
}
