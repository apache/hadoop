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
import java.io.InterruptedIOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.util.RpcReachability;

/** Control-only selector;successful epoch-confirmed proof,not configured order,pins active. */
@InterfaceAudience.Private
final class AutonomousReadAuthoritySelector implements InvocationHandler {
  private final List<ClientProtocol> candidates;
  private final String blockPoolId;
  private int preferred;
  private long highestEpoch;

  private AutonomousReadAuthoritySelector(List<ClientProtocol> candidates, String blockPoolId) {
    if (candidates.isEmpty() || blockPoolId == null || blockPoolId.isEmpty()) {
      throw new IllegalArgumentException("Candidates and namespace are required");
    }
    this.candidates = new ArrayList<>(candidates);
    this.candidates.forEach(Objects::requireNonNull);
    this.blockPoolId = blockPoolId;
  }

  static ClientProtocol route(List<ClientProtocol> candidates, String blockPoolId) {
    return (ClientProtocol) Proxy.newProxyInstance(ClientProtocol.class.getClassLoader(),
        new Class<?>[]{ClientProtocol.class},
        new AutonomousReadAuthoritySelector(candidates, blockPoolId));
  }

  @Override
  public synchronized Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
    String operation = method.getName();
    if (method.getDeclaringClass() == Object.class) {
      switch (operation) {
      case "toString":
        return "AutonomousReadAuthoritySelector";
      case "hashCode":
        return System.identityHashCode(proxy);
      case "equals":
        return proxy == args[0];
      default:
        throw new UnsupportedOperationException(operation);
      }
    }
    if (!"getAutonomousReadBoundary".equals(operation) && !"msync".equals(operation)) {
      throw new UnsupportedOperationException("Authority selector permits only proof/msync");
    }
    List<IOException> failures = new ArrayList<>();
    boolean allTransport = true;
    for (int offset = 0; offset < candidates.size(); offset++) {
      int index = (preferred + offset) % candidates.size();
      try {
        Object result;
        try {
          result = method.invoke(candidates.get(index), args);
        } catch (InvocationTargetException remoteCall) {
          throw remoteCall.getCause();
        }
        if ("getAutonomousReadBoundary".equals(operation)) {
          if (!(result instanceof AutonomousReadBoundary)) {
            throw new IOException("Authority returned no boundary");
          }
          AutonomousReadBoundary boundary = (AutonomousReadBoundary) result;
          if (!blockPoolId.equals(boundary.getBlockPoolId())
              || !boundary.getReceiverId().equals(args[0])
              || boundary.getWriterEpoch() < highestEpoch) {
            throw new IOException("Authority proof has wrong scope or old epoch");
          }
          // Deliver scoped prefix evidence even below the requested minimum:the
          // receiver must learn a newer epoch and revoke its older cached proof.
          highestEpoch = Math.max(highestEpoch, boundary.getWriterEpoch());
        }
        preferred = index;
        return result;
      } catch (IOException failure) {
        if (Thread.currentThread().isInterrupted()
            || failure instanceof InterruptedIOException
                && !(failure instanceof SocketTimeoutException)) {
          throw failure;
        }
        failures.add(failure);
        allTransport &= RpcReachability.fromFailure(failure) == RpcReachability.UNAVAILABLE;
      }
    }
    IOException aggregate = allTransport
        ? new ConnectException("No configured authority endpoint responded")
        : new IOException("No configured authority candidate supplied valid control evidence");
    if (allTransport) {
      aggregate.initCause(failures.get(0));
    }
    failures.forEach(aggregate::addSuppressed);
    throw aggregate;
  }
}
