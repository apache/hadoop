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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.server.namenode.ha.AbstractNNFailoverProxyProvider.NNProxyInfo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests locality selection independently from RPC or DNS availability. */
public class TestReadReplicaLocality {
  private static final URI URI_NS = URI.create("hdfs://ns");

  private Configuration configuration(String local) {
    Configuration conf = new Configuration(false);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + ".ns", true);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + ".ns", local);
    conf.set(HdfsClientConfigKeys.DFS_NAMESERVICES, "ns");
    conf.set(HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns",
        "nn0,nn1,nn2,nn3");
    for (int i = 0; i < 4; i++) {
      conf.set(HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns.nn" + i,
          "127.0.0.1:" + (8020 + i));
    }
    conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn0", "dc1");
    conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn1", "dc2");
    conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn2", "dc2");
    conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn3", "dc3");
    return conf;
  }

  private List<NNProxyInfo<Object>> candidates() {
    List<NNProxyInfo<Object>> result = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      result.add(new NNProxyInfo<>(new InetSocketAddress("127.0.0.1", 8020 + i)));
    }
    return result;
  }

  private List<Integer> ports(List<NNProxyInfo<Object>> candidates) {
    List<Integer> result = new ArrayList<>();
    candidates.forEach(candidate -> result.add(candidate.getAddress().getPort()));
    return result;
  }

  @Test
  public void testLocalFirstWithStableRemoteFallback() {
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(configuration("dc2"), URI_NS, candidates);
    assertEquals(Arrays.asList(8021, 8022, 8020, 8023), ports(candidates));
  }

  @Test
  public void testDisabledDoesNotRequireOrInspectLocality() {
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(new Configuration(false), URI_NS, candidates);
    assertEquals(Arrays.asList(8020, 8021, 8022, 8023), ports(candidates));
  }

  @Test
  public void testNameserviceOverrideDisablesGlobalPreference() {
    Configuration conf = configuration("dc2");
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY, true);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + ".ns", false);
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(conf, URI_NS, candidates);
    assertEquals(Arrays.asList(8020, 8021, 8022, 8023), ports(candidates));
  }

  @Test
  public void testGlobalPreferenceWithNameserviceLabels() {
    Configuration conf = configuration("dc2");
    conf.unset(ReadReplicaLocality.ENABLED_KEY + ".ns");
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY, true);
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(conf, URI_NS, candidates);
    assertEquals(Arrays.asList(8021, 8022, 8020, 8023), ports(candidates));
  }

  @Test
  public void testMissingClientDatacenterRejected() {
    Configuration conf = configuration(" ");
    assertThrows(IllegalArgumentException.class,
        () -> ReadReplicaLocality.order(conf, URI_NS, candidates()));
  }

  @Test
  public void testUnknownDatacenterKeepsAllCandidates() {
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(configuration("unknown"), URI_NS, candidates);
    assertEquals(Arrays.asList(8020, 8021, 8022, 8023), ports(candidates));
  }

  @Test
  public void testMissingMappingDoesNotGuessLocality() {
    Configuration conf = configuration("dc2");
    conf.unset(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + ".ns.nn1");
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(conf, URI_NS, candidates);
    assertEquals(Arrays.asList(8022, 8020, 8021, 8023), ports(candidates));
  }

  @Test
  public void testNameserviceIsolation() {
    List<NNProxyInfo<Object>> candidates = candidates();
    ReadReplicaLocality.order(configuration("dc2"),
        URI.create("hdfs://other"), candidates);
    assertEquals(Arrays.asList(8020, 8021, 8022, 8023), ports(candidates));
  }

  @Test
  public void testDnsExpansionRejectedOnlyWhenEnabled() {
    Configuration conf = configuration("dc2");
    conf.setBoolean(HdfsClientConfigKeys.Failover.RESOLVE_ADDRESS_NEEDED_KEY,
        true);
    assertThrows(IllegalArgumentException.class,
        () -> ReadReplicaLocality.order(conf, URI_NS, candidates()));
  }

  @Test
  public void testConflictingEndpointMappingRejected() {
    Configuration conf = configuration("dc2");
    conf.set(HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns.nn0",
        "127.0.0.1:8021");
    assertThrows(IllegalArgumentException.class,
        () -> ReadReplicaLocality.order(conf, URI_NS, candidates()));
  }
}
