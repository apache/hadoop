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
import java.net.InetSocketAddress;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.security.UserGroupInformation;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBoundary;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos
    .AutonomousReadBoundaryRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos
    .AutonomousReadBoundaryResponseProto;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolTranslatorPB;
import org.apache.hadoop.security.Groups;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Static-config evidence only, not an offline permission checker or data-read test. */
public class TestAutonomousReadStaticSecurity {
  private static AutonomousReadStaticSecurity.Snapshot capture(Map<String, Set<String>> mapping) {
    return AutonomousReadStaticSecurity.capture(mapping, "hdfs", "supergroup", "DEFAULT",
        "hadoop", "REALM");
  }

  /** Test bridge for the native secure fixture; no production visibility is widened. */
  public static String protectedDigest(Configuration conf, InetSocketAddress address,
      UserGroupInformation user, String blockPool) throws Exception {
    ClientProtocol owner = AutonomousReadAuthorityClient.createOwnedProxy(conf, address, user,
        new AutonomousReadAuthorityClient.StateContext());
    try {
      AtomicLong clock = new AtomicLong(1000);
      AutonomousReadProofReceiver receiver = new AutonomousReadProofReceiver(blockPool, 200,
          clock::get);
      AutonomousReadProofReceiver.Ticket ticket = receiver.begin(0);
      AutonomousReadBoundary receipt = owner.getAutonomousReadBoundary(ticket.getReceiverId(), 0);
      receiver.accept(ticket, receipt);
      return receiver.witnessFor(receipt.getSyncedTxId(), 0, 0).getStaticSecurityDigest();
    } finally {
      RPC.stopProxy(owner);
    }
  }

  @Test
  public void testActualStaticSnapshotCanonicalScopeAndUnknownGroups() throws Exception {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.user.group.static.mapping.overrides", "alice=readers,analysts;bob=;");
    Groups groups = new Groups(conf);
    Map<String, Set<String>> snapshot = groups.getStaticMappingsSnapshot();
    assertEquals(groups.getGroupsSet("alice"), snapshot.get("alice"));
    assertEquals(Collections.emptySet(), snapshot.get("bob"));
    assertNull(snapshot.get("unknown")); // Never call a dynamic lookup to invent attestation.
    assertThrows(UnsupportedOperationException.class,
        () -> snapshot.put("unknown", new HashSet<>()));
    assertThrows(UnsupportedOperationException.class, () -> snapshot.get("alice").add("extra"));
    AutonomousReadStaticSecurity.Snapshot first = capture(snapshot);
    assertEquals(snapshot.get("alice"), first.getExplicitGroups("alice"));
    assertNull(first.getExplicitGroups("unknown"));
    Map<String, Set<String>> reordered = new LinkedHashMap<>();
    reordered.put("bob", Collections.emptySet());
    reordered.put("alice", new LinkedHashSet<>(Arrays.asList("analysts", "readers")));
    assertEquals(first.getDigest(), capture(reordered).getDigest());
    reordered.get("alice").add("writers");
    assertNotEquals(first.getDigest(), capture(reordered).getDigest());
    assertEquals(2, first.getExplicitGroups("alice").size());
    assertThrows(UnsupportedOperationException.class,
        () -> first.getExplicitGroups("alice").clear());
    assertNotEquals(first.getDigest(), AutonomousReadStaticSecurity.capture(snapshot,
        "otherOwner", "supergroup", "DEFAULT", "hadoop", "REALM").getDigest());
    assertNotEquals(first.getDigest(), AutonomousReadStaticSecurity.capture(snapshot,
        "hdfs", "otherSupergroup", "DEFAULT", "hadoop", "REALM").getDigest());
    assertNotEquals(first.getDigest(), AutonomousReadStaticSecurity.capture(snapshot,
        "hdfs", "supergroup", "RULE:[1:$1]", "hadoop", "REALM").getDigest());
    assertNotEquals(first.getDigest(), AutonomousReadStaticSecurity.capture(snapshot,
        "hdfs", "supergroup", "DEFAULT", "mit", "REALM").getDigest());
    assertNotEquals(first.getDigest(), AutonomousReadStaticSecurity.capture(snapshot,
        "hdfs", "supergroup", "DEFAULT", "hadoop", "OTHER").getDigest());
    assertThrows(IllegalArgumentException.class, () -> capture(Collections.emptyMap()));
    assertThrows(IllegalArgumentException.class,
        () -> AutonomousReadStaticSecurity.capture(snapshot,
        "hdfs", "supergroup", "DEFAULT", "hadoop", ""));
    Map<String, Set<String>> bad = new HashMap<>();
    bad.put("alice", null);
    assertThrows(IllegalArgumentException.class, () -> capture(bad));
  }

  @Test
  public void testOptionalWireCompatibilityAndOriginalAgeWitnessBinding() throws Exception {
    String digest = capture(Collections.singletonMap("alice", Collections.singleton("readers")))
        .getDigest();
    ClientProtocol server = mock(ClientProtocol.class);
    ClientNamenodeProtocolServerSideTranslatorPB encoding =
        new ClientNamenodeProtocolServerSideTranslatorPB(server);
    ClientNamenodeProtocolPB rpc = mock(ClientNamenodeProtocolPB.class);
    ClientNamenodeProtocolTranslatorPB decoding = new ClientNamenodeProtocolTranslatorPB(rpc);
    AutonomousReadBoundaryRequestProto request = AutonomousReadBoundaryRequestProto.newBuilder()
        .setReceiverId("request").setMinimumTxId(0).build();
    when(server.getAutonomousReadBoundary("request", 0))
        .thenReturn(new AutonomousReadBoundary("pool", "request", 1, 3, digest));
    AutonomousReadBoundaryResponseProto response =
        encoding.getAutonomousReadBoundary(null, request);
    when(rpc.getAutonomousReadBoundary(isNull(), any())).thenReturn(response);
    AutonomousReadBoundary decoded = decoding.getAutonomousReadBoundary("request", 0);
    assertEquals(digest, decoded.getStaticSecurityDigest());
    assertNull(decoded.getTransportVerifiedStaticSecurityDigest());
    when(server.getAutonomousReadBoundary("request", 0))
        .thenReturn(new AutonomousReadBoundary("pool", "request", 1, 3));
    AutonomousReadBoundaryResponseProto old = encoding.getAutonomousReadBoundary(null, request);
    assertTrue(!old.hasStaticSecurityDigest());
    when(rpc.getAutonomousReadBoundary(isNull(), any())).thenReturn(old);
    assertNull(decoding.getAutonomousReadBoundary("request", 0).getStaticSecurityDigest());
    when(rpc.getAutonomousReadBoundary(isNull(), any()))
        .thenReturn(response.toBuilder().setStaticSecurityDigest("malformed").build());
    assertThrows(IOException.class, () -> decoding.getAutonomousReadBoundary("request", 0));
    AtomicLong clock = new AtomicLong(1000);
    AutonomousReadProofReceiver receiver = new AutonomousReadProofReceiver("pool", 200, clock::get);
    AutonomousReadProofReceiver.Ticket ticket = receiver.begin(0);
    clock.addAndGet(10);
    receiver.accept(ticket,
        new AutonomousReadBoundary("pool", ticket.getReceiverId(), 1, 3, digest));
    assertNull(receiver.witnessFor(3, 0, 0).getStaticSecurityDigest());
    AutonomousReadProofReceiver.Ticket protectedRequest = receiver.begin(0);
    clock.addAndGet(10);
    receiver.accept(protectedRequest, new AutonomousReadBoundary("pool",
        protectedRequest.getReceiverId(), 1, 3, digest).withNativeIntegrityVerified());
    AutonomousReadProofReceiver.Witness witness = receiver.witnessFor(3, 0, 0);
    assertEquals(digest, witness.getStaticSecurityDigest());
    assertEquals(1010, witness.getVerifiedAtMs());
    assertEquals(190, receiver.witnessRemainingMs(witness));
  }
}
