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
package org.apache.hadoop.hdfs.tools;

import org.apache.hadoop.ipc.protobuf.ProtobufRpcEngine2Protos;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Test-only directed RPC path cut. No host networking/firewall configuration is changed. */
final class LoopbackPartitionProxy implements Closeable {
  private final ServerSocket listener;
  private final InetSocketAddress backend;
  private final Object gate = new Object();
  private final Set<Socket> sockets = new HashSet<>();
  private final ThreadPoolExecutor pumps = new ThreadPoolExecutor(0, 64, 30, TimeUnit.SECONDS,
      new SynchronousQueue<>(), task -> {
        Thread thread = new Thread(task, "partition-proxy-pump");
        thread.setDaemon(true);
        return thread;
      });
  private final Thread acceptor;
  private volatile boolean closed;
  private boolean available = true;
  private boolean responsesHeld;
  private boolean requestsHeld;
  private long heldResponseBytes;
  private long forwardedHeldResponseBytes;
  private long heldRequestBytes;
  private long forwardedHeldRequestBytes;
  private long acceptedConnections;
  private boolean captureNextRpc;
  private int capturedRpcCopies = 1;
  private byte[] capturedRpcFrame;
  private int forwardedRpcCopies;
  private int capturedCallId = -1;
  private int capturedRetryCount;
  private byte[] capturedClientId;
  private String capturedMethod;
  private volatile int assemblingRpcBytes;

  void captureNextHeldRpc(boolean replay) {
    synchronized (gate) {
      captureNextRpc = true;
      capturedRpcCopies = replay ? 2 : 1;
    }
  }

  int capturedCallId() {
    synchronized (gate) {
      return capturedCallId;
    }
  }
  int capturedRetryCount() {
    synchronized (gate) {
      return capturedRetryCount;
    }
  }
  byte[] capturedClientId() {
    synchronized (gate) {
      return capturedClientId.clone();
    }
  }
  String capturedMethod() {
    synchronized (gate) {
      return capturedMethod;
    }
  }
  int forwardedRpcCopies() {
    synchronized (gate) {
      return forwardedRpcCopies;
    }
  }
  int assemblingRpcBytes() {
    return assemblingRpcBytes;
  }
  byte[] capturedRpcFrame() {
    synchronized (gate) {
      return capturedRpcFrame.clone();
    }
  }
  int capturedRpcBytes() {
    synchronized (gate) {
      return capturedRpcFrame.length;
    }
  }

  private byte[] readRpcFrame(Socket source, byte[] initial, int length) throws IOException {
    java.io.ByteArrayOutputStream frame = new java.io.ByteArrayOutputStream();
    frame.write(initial, 0, length);
    assemblingRpcBytes = frame.size();
    while (frame.size() < 4) {
      int value = source.getInputStream().read();
      if (value < 0) {
        throw new java.io.EOFException("Partial RPC frame length");
      }
      frame.write(value);
      assemblingRpcBytes = frame.size();
    }
    int payload = java.nio.ByteBuffer.wrap(frame.toByteArray()).getInt();
    if (payload <= 0 || payload > 1024 * 1024 || frame.size() > payload + 4) {
      throw new IOException("Expected exactly one bounded held Hadoop RPC frame");
    }
    byte[] buffer = new byte[8192];
    while (frame.size() < payload + 4) {
      int count = source.getInputStream().read(buffer, 0,
          Math.min(buffer.length, payload + 4 - frame.size()));
      if (count < 0) {
        throw new java.io.EOFException("Partial RPC frame");
      }
      frame.write(buffer, 0, count);
      assemblingRpcBytes = frame.size();
    }
    byte[] bytes = frame.toByteArray();
    java.io.ByteArrayInputStream input = new java.io.ByteArrayInputStream(bytes, 4, payload);
    org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcRequestHeaderProto header =
        RpcHeaderProtos.RpcRequestHeaderProto.parseDelimitedFrom(input);
    org.apache.hadoop.ipc.protobuf.ProtobufRpcEngine2Protos.RequestHeaderProto method =
        ProtobufRpcEngine2Protos.RequestHeaderProto.parseDelimitedFrom(input);
    if (header == null || method == null || header.getCallId() < 0
        || header.getClientId().size() != 16
        || !method.getMethodName().equals("updateReplicaUnderRecovery")) {
      throw new IOException("Held frame is not the expected UPDATE RPC");
    }
    synchronized (gate) {
      capturedRpcFrame = bytes;
      capturedCallId = header.getCallId();
      capturedRetryCount = header.getRetryCount();
      capturedClientId = header.getClientId().toByteArray();
      capturedMethod = method.getMethodName();
    }
    return bytes;
  }

  void holdRequests(boolean hold) {
    synchronized (gate) {
      requestsHeld = hold;
      gate.notifyAll();
    }
  }

  long heldRequestBytes() {
    synchronized (gate) {
      return heldRequestBytes;
    }
  }

  long forwardedHeldRequestBytes() {
    synchronized (gate) {
      return forwardedHeldRequestBytes;
    }
  }

  long acceptedConnections() {
    synchronized (gate) {
      return acceptedConnections;
    }
  }

  void holdResponses(boolean hold) {
    synchronized (gate) {
      responsesHeld = hold;
      gate.notifyAll();
    }
  }

  long heldResponseBytes() {
    synchronized (gate) {
      return heldResponseBytes;
    }
  }

  long forwardedHeldResponseBytes() {
    synchronized (gate) {
      return forwardedHeldResponseBytes;
    }
  }

  LoopbackPartitionProxy(InetSocketAddress backend) throws IOException {
    if (!backend.getAddress().isLoopbackAddress()) {
      throw new IllegalArgumentException("Only loopback backends are permitted");
    }
    this.backend = backend;
    listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
    acceptor = new Thread(this::accept, "partition-proxy-accept");
    acceptor.setDaemon(true);
    acceptor.start();
  }

  InetSocketAddress address() {
    return new InetSocketAddress("127.0.0.1", listener.getLocalPort());
  }

  void setAvailable(boolean next) {
    synchronized (gate) {
      available = next;
      if (!next) {
        for (Socket socket : sockets) {
          closeSocket(socket);
        }
        sockets.clear();
        gate.notifyAll();
      }
    }
  }

  int openSockets() {
    synchronized (gate) {
      return sockets.size();
    }
  }

  private void accept() {
    while (!closed) {
      Socket front = null;
      Socket back = null;
      try {
        front = listener.accept();
        synchronized (gate) {
          if (!available || closed) {
            closeSocket(front);
            continue;
          }
          back = new Socket();
          back.connect(backend, 1000);
          sockets.add(front);
          sockets.add(back);
          acceptedConnections++;
        }
        final Socket source = front;
        final Socket destination = back;
        pumps.execute(() -> copy(source, destination, false));
        pumps.execute(() -> copy(destination, source, true));
      } catch (IOException | java.util.concurrent.RejectedExecutionException failure) {
        release(front, back);
      }
    }
  }

  private void copy(Socket source, Socket destination, boolean response) {
    try {
      byte[] buffer = new byte[8192];
      int count;
      while ((count = source.getInputStream().read(buffer)) != -1) {
        boolean wasHeld;
        boolean requestWasHeld;
        boolean capture;
        synchronized (gate) {
          capture = !response && requestsHeld && captureNextRpc;
          if (capture) {
            captureNextRpc = false;
          }
        }
        byte[] message = capture ? readRpcFrame(source, buffer, count) : buffer;
        if (capture) {
          count = message.length;
        }
        synchronized (gate) {
          wasHeld = response && responsesHeld;
          requestWasHeld = !response && requestsHeld;
          if (wasHeld) {
            heldResponseBytes += count;
          }
          if (!response && requestsHeld) {
            heldRequestBytes += count;
          }
          while ((response ? responsesHeld : requestsHeld)
              && available && !closed && !source.isClosed()) {
            gate.wait();
          }
          if (!available || closed || source.isClosed()) {
            return;
          }
        }
        int copies = capture ? capturedRpcCopies : 1;
        for (int copy = 0; copy < copies; copy++) {
          destination.getOutputStream().write(message, 0, count);
          if (capture) {
            synchronized (gate) {
              forwardedRpcCopies++;
            }
          }
        }
        if (wasHeld) {
          synchronized (gate) {
            forwardedHeldResponseBytes += count;
          }
        }
        if (requestWasHeld) {
          synchronized (gate) {
            forwardedHeldRequestBytes += (long) count * copies;
          }
        }
      }
    } catch (IOException disconnected) {
      // Deliberate path cuts and native peer disconnects close both directions.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      release(source, destination);
    }
  }

  private void release(Socket first, Socket second) {
    synchronized (gate) {
      closeSocket(first);
      closeSocket(second);
      sockets.remove(first);
      sockets.remove(second);
      gate.notifyAll();
    }
  }

  private static void closeSocket(Socket socket) {
    if (socket != null) {
      try {
        socket.close();
      } catch (IOException ignored) { }
    }
  }

  @Override
  public void close() throws IOException {
    closed = true;
    setAvailable(false);
    listener.close();
    pumps.shutdownNow();
    try {
      acceptor.join(2000);
      if (acceptor.isAlive() || !pumps.awaitTermination(2, TimeUnit.SECONDS)) {
        throw new IOException("Partition proxy threads did not terminate");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    }
  }
}
