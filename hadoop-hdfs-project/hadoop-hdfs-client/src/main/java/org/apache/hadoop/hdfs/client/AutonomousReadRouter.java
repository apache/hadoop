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
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.ClientGSIContext;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.ipc.RetriableException;
import org.apache.hadoop.ipc.RpcCallDeadline;
import org.apache.hadoop.ipc.StandbyException;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcResponseHeaderProto;
import org.apache.hadoop.security.UserGroupInformation;

/** Bounded strict-first opening; only a server-issued session authorizes degraded reads. */
@InterfaceAudience.Private
public final class AutonomousReadRouter implements Closeable {
  private static final String PREFIX = AutonomousReadSessionClient.PREFIX;
  public static final String STRICT_TIMEOUT_KEY = PREFIX + "strict.timeout.ms";
  public static final String RPC_TIMEOUT_KEY = PREFIX + "rpc.timeout.ms";
  public static final String DATACENTER_KEY = PREFIX + "datacenter";
  private final List<InetSocketAddress> candidates;
  private final ClientGSIContext causal;
  private final int strictTimeoutMs;
  private final int rpcTimeoutMs;
  private final String datacenter;
  private final SessionFactory factory;
  private final AtomicLong epoch = new AtomicLong();
  private final Set<AutonomousReadInputStream> streams = new HashSet<>();
  private final Set<AutonomousReadSessionClient> opening = new HashSet<>();
  private String pool;
  private boolean closed;

  @FunctionalInterface
  interface SessionFactory {
    AutonomousReadSessionClient connect(InetSocketAddress address, int timeoutMs)
        throws IOException;
  }

  @FunctionalInterface
  public interface StrictOpen {
    LocatedBlocks open() throws IOException;
  }

  public static final class OpenResult {
    private final LocatedBlocks strict;
    private final AutonomousReadInputStream autonomous;

    private OpenResult(LocatedBlocks strict, AutonomousReadInputStream autonomous) {
      this.strict = strict;
      this.autonomous = autonomous;
    }

    public LocatedBlocks getStrict() {
      return strict;
    }

    public AutonomousReadInputStream getAutonomous() {
      return autonomous;
    }
  }

  public static AutonomousReadRouter create(Configuration original, URI uri,
      UserGroupInformation user, ClientGSIContext causal) throws IOException {
    AutonomousReadSessionClient.requireSupportedClient(original, user);
    Configuration conf = new Configuration(original);
    if (conf.getLong(PREFIX + "max.proof.age.ms", 30000) <= 0
        || conf.getLong(PREFIX + "lifetime.ms", 30000) <= 0) {
      throw new IOException("Positive autonomous proof age and session lifetime required");
    }
    if (uri == null || uri.getHost() == null || uri.getPort() != -1 || causal == null) {
      throw new IOException(
          "Integrated autonomous open requires a logical HA URI and causal context");
    }
    String ns = uri.getHost();
    if (conf.getBoolean(HdfsClientConfigKeys.Failover.RESOLVE_ADDRESS_NEEDED_KEY + "." + ns,
        conf.getBoolean(HdfsClientConfigKeys.Failover.RESOLVE_ADDRESS_NEEDED_KEY, false))) {
      throw new IOException("Integrated autonomous open does not support DNS endpoint expansion");
    }
    Map<String, InetSocketAddress> addresses = DFSUtilClient.getAddressesForNameserviceId(conf,
        ns, null, HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY);
    List<InetSocketAddress> peers = new ArrayList<>();
    String dc = conf.getTrimmed(DATACENTER_KEY + "." + ns,
        conf.getTrimmed(DATACENTER_KEY, conf.getTrimmed(
            HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_DATACENTER_KEY + "." + ns, "")));
    // Stable local-first ordering using the same nameservice-scoped NN DC labels as HA reads.
    for (boolean local : new boolean[]{true, false}) {
      for (String id : DFSUtilClient.getNameNodeIds(conf, ns)) {
        String peerDc = conf.getTrimmed(HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY
            + "." + ns + "." + id, "");
        if (local == (!dc.isEmpty() && dc.equals(peerDc))) {
          peers.add(addresses.get(id));
        }
      }
    }
    return new AutonomousReadRouter(conf, peers, causal, dc,
        (address, timeout) -> AutonomousReadSessionClient.connect(conf, address, user, timeout));
  }

  AutonomousReadRouter(Configuration conf, List<InetSocketAddress> peers, ClientGSIContext causal,
      String dc, SessionFactory factory) throws IOException {
    strictTimeoutMs = conf.getInt(STRICT_TIMEOUT_KEY, 1000);
    rpcTimeoutMs = conf.getInt(RPC_TIMEOUT_KEY, 1000);
    if (strictTimeoutMs <= 0 || rpcTimeoutMs <= 0 || strictTimeoutMs > 60000
        || rpcTimeoutMs > 60000 || dc == null || dc.isEmpty() || peers.isEmpty()
        || peers.size() > 16 || causal == null) {
      throw new IOException("Invalid integrated autonomous bounds, datacenter or HA candidates");
    }
    LinkedHashSet<InetSocketAddress> unique = new LinkedHashSet<>();
    for (InetSocketAddress peer : peers) {
      if (peer == null || peer.isUnresolved() || peer.getPort() <= 0) {
        throw new IOException("Resolved configured physical HA endpoints are required");
      }
      unique.add(peer);
    }
    candidates = new ArrayList<>(unique);
    this.causal = causal;
    datacenter = dc;
    this.factory = factory;
  }

  public OpenResult open(String path, StrictOpen strict) throws IOException {
    requireOpen();
    try {
      LocatedBlocks blocks = boundedStrict(strict);
      synchronized (this) {
        requireOpen();
        if (blocks != null && blocks.locatedBlockCount() > 0) {
          String strictPool = blocks.get(0).getBlock().getBlockPoolId();
          if (pool != null && !pool.equals(strictPool)) {
            throw new IOException("Strict candidate changed namespace");
          }
          pool = strictPool;
        }
      }
      return new OpenResult(blocks, null);
    } catch (IOException failure) {
      if (!isAvailabilityFailure(failure) || Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      // A transport error permits candidate selection only. It is never read authorization.
      AutonomousReadInputStream stream = openAutonomous(path, failure);
      return new OpenResult(null, stream);
    }
  }

  private LocatedBlocks boundedStrict(StrictOpen strict) throws IOException {
    try {
      return RpcCallDeadline.invoke(strictTimeoutMs, strict::open);
    } catch (IOException | RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IOException("Strict file open failed", failure);
    }
  }

  static boolean isAvailabilityFailure(IOException failure) {
    IOException actual = failure instanceof RemoteException
        ? ((RemoteException) failure).unwrapRemoteException() : failure;
    return actual instanceof SocketTimeoutException || actual instanceof ConnectException
        || actual instanceof NoRouteToHostException || actual instanceof StandbyException
        || actual instanceof RetriableException;
  }

  private AutonomousReadInputStream openAutonomous(String path, IOException strictFailure)
      throws IOException {
    IOException failures = new IOException(
        "No NameNode admitted autonomous file open", strictFailure);
    for (InetSocketAddress peer : candidates) {
      requireOpen();
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedIOException("Autonomous candidate selection interrupted");
      }
      AutonomousReadSessionClient client = null;
      boolean retained = false;
      try {
        client = factory.connect(peer, rpcTimeoutMs);
        synchronized (this) {
          requireOpen();
          opening.add(client);
        }
        client.setMinimumSource(() -> Math.max(0, causal.getLastSeenStateId()), epoch::get);
        AutonomousReadSession admitted = client.open(Math.max(0, causal.getLastSeenStateId()),
            epoch.get());
        synchronized (this) {
          requireOpen();
          if (pool != null && !pool.equals(admitted.getBlockPoolId())) {
            throw new IOException("Autonomous candidate changed namespace");
          }
          pool = admitted.getBlockPoolId();
          epoch.accumulateAndGet(admitted.getWriterEpoch(), Math::max);
          causal.receiveResponseState(RpcResponseHeaderProto.newBuilder().setCallId(0)
              .setStatus(RpcResponseHeaderProto.RpcStatusProto.SUCCESS)
              .setStateId(admitted.getConfirmedTxId()).build());
        }
        AutonomousReadSessionClient owner = client;
        AutonomousReadInputStream stream = new AutonomousReadInputStream(client, path, datacenter,
            rpcTimeoutMs, () -> release(owner));
        synchronized (this) {
          if (closed) {
            stream.close();
            throw new IOException("Autonomous router closed during open");
          }
          streams.add(stream);
          opening.remove(client);
        }
        retained = true;
        return stream;
      } catch (IOException failure) {
        failures.addSuppressed(failure);
        if (failure instanceof InterruptedIOException
            && !(failure instanceof SocketTimeoutException)) {
          throw failure;
        }
      } finally {
        if (!retained && client != null) {
          release(client);
        }
      }
    }
    throw failures;
  }

  private void release(AutonomousReadSessionClient owner) {
    owner.close();
    synchronized (this) {
      // Closed streams are removed without acquiring their monitor (close order is stream->router).
      streams.removeIf(stream -> stream.owns(owner));
      opening.remove(owner);
    }
  }

  private synchronized void requireOpen() throws IOException {
    if (closed) {
      throw new IOException("Autonomous read router is closed");
    }
  }

  @Override
  public void close() throws IOException {
    List<AutonomousReadInputStream> closing;
    List<AutonomousReadSessionClient> pending;
    synchronized (this) {
      closed = true;
      closing = new ArrayList<>(streams);
      streams.clear();
      pending = new ArrayList<>(opening);
      opening.clear();
    }
    for (AutonomousReadSessionClient client : pending) {
      client.close();
    }
    IOException failure = null;
    for (AutonomousReadInputStream stream : closing) {
      try {
        stream.close();
      } catch (IOException cleanup) {
        if (failure == null) {
          failure = cleanup;
        } else {
          failure.addSuppressed(cleanup);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }
}
