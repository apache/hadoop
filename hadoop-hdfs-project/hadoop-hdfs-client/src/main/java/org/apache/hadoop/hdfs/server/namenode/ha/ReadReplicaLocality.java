/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.server.namenode.ha.AbstractNNFailoverProxyProvider.NNProxyInfo;

/** Orders read candidates without changing their role or consistency checks. */
@InterfaceAudience.Private
final class ReadReplicaLocality {
  static final String ENABLED_KEY =
      HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_ENABLED_KEY;
  static final String CLIENT_DATACENTER_KEY =
      HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_DATACENTER_KEY;
  static final String NAMENODE_DATACENTER_KEY =
      HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY;

  private ReadReplicaLocality() {
  }

  /**
   * Stable partition: local endpoints first, all other endpoints afterwards.
   * Configuration is scoped to the logical nameservice. No endpoint is removed,
   * and an unknown datacenter is never assumed to be local.
   *
   * @return size of the sorted local prefix, or zero when disabled/no match
   */
  static <T> int order(Configuration conf, URI uri,
      List<NNProxyInfo<T>> candidates) {
    String ns = uri.getHost();
    if (!conf.getBoolean(ENABLED_KEY + "." + ns,
        conf.getBoolean(ENABLED_KEY,
            HdfsClientConfigKeys.Failover.OBSERVER_LOCALITY_ENABLED_DEFAULT))) {
      return 0;
    }
    String local = conf.getTrimmed(CLIENT_DATACENTER_KEY + "." + ns, "");
    if (local.isEmpty()) {
      throw new IllegalArgumentException("Missing "
          + CLIENT_DATACENTER_KEY + "." + ns + " with locality enabled");
    }
    // DNS expansion can change an endpoint's identity. Do not silently apply
    // an incomplete locality map to the expanded endpoints.
    String resolveKey = HdfsClientConfigKeys.Failover.RESOLVE_ADDRESS_NEEDED_KEY;
    if (conf.getBoolean(resolveKey + "." + ns,
        conf.getBoolean(resolveKey, false))) {
      throw new IllegalArgumentException("Observer locality does not yet support "
          + resolveKey + " for " + ns);
    }
    Map<String, InetSocketAddress> addresses =
        DFSUtilClient.getAddressesForNameserviceId(conf, ns, null,
            HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY);
    if (addresses.isEmpty()) {
      throw new IllegalArgumentException("No NameNode addresses for " + ns);
    }
    Set<InetSocketAddress> localAddresses = new HashSet<>();
    Set<InetSocketAddress> remoteAddresses = new HashSet<>();
    for (Map.Entry<String, InetSocketAddress> entry : addresses.entrySet()) {
      String dc = conf.getTrimmed(NAMENODE_DATACENTER_KEY + "." + ns
          + "." + entry.getKey(), "");
      if (local.equals(dc)) {
        localAddresses.add(entry.getValue());
      } else if (!dc.isEmpty()) {
        remoteAddresses.add(entry.getValue());
      }
    }
    for (InetSocketAddress address : localAddresses) {
      if (remoteAddresses.contains(address)) {
        throw new IllegalArgumentException("Conflicting datacenters for "
            + address + " in " + ns);
      }
    }
    // List.sort is stable, preserving configured/random order within each
    // locality group and retaining the normal remote/active fallback path.
    candidates.sort((left, right) -> Boolean.compare(
        localAddresses.contains(right.getAddress()),
        localAddresses.contains(left.getAddress())));
    return (int) candidates.stream()
        .filter(candidate -> localAddresses.contains(candidate.getAddress())).count();
  }
}
