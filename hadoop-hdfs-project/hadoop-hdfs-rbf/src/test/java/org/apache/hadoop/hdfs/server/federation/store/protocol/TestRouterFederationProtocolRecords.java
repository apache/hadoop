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
package org.apache.hadoop.hdfs.server.federation.store.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.hdfs.federation.protocol.proto.HdfsServerFederationProtos.AddMountTableEntriesResponseProto;
import org.apache.hadoop.hdfs.server.federation.resolver.FederationNamespaceInfo;
import org.apache.hadoop.hdfs.server.federation.store.protocol.impl.pb.AddMountTableEntriesRequestPBImpl;
import org.apache.hadoop.hdfs.server.federation.store.protocol.impl.pb.AddMountTableEntriesResponsePBImpl;
import org.apache.hadoop.hdfs.server.federation.store.protocol.impl.pb.GetNamenodeRegistrationsResponsePBImpl;
import org.apache.hadoop.hdfs.server.federation.store.protocol.impl.pb.GetNamespaceInfoResponsePBImpl;
import org.apache.hadoop.hdfs.server.federation.store.records.impl.pb.MembershipStatePBImpl;
import org.apache.hadoop.hdfs.server.federation.store.records.impl.pb.MountTablePBImpl;
import org.junit.jupiter.api.Test;

/** Tests for replacing fields and messages in Router federation protocol records. */
public class TestRouterFederationProtocolRecords {

  @Test
  public void testReplaceMountEntries() {
    MountTablePBImpl mount = new MountTablePBImpl();
    mount.setSourcePath("/old");
    AddMountTableEntriesRequestPBImpl request = new AddMountTableEntriesRequestPBImpl();
    request.setEntries(List.of(mount));
    mount.setSourcePath("/new");
    request.setEntries(List.of(mount));
    assertEquals(List.of(mount.getProto()), request.getProto().getEntryList());
    request.setEntries(List.of());
    assertEquals(0, request.getProto().getEntryCount());
  }

  @Test
  public void testReplaceFailedKeys() {
    AddMountTableEntriesResponsePBImpl response = new AddMountTableEntriesResponsePBImpl();
    response.setFailedRecordsKeys(List.of("/old"));
    response.setFailedRecordsKeys(List.of("/new"));
    response.setFailedRecordsKeys(response.getFailedRecordsKeys());
    assertEquals(List.of("/new"), response.getProto().getFailedEntriesKeysList());
    response.setFailedRecordsKeys(List.of());
    assertEquals(0, response.getProto().getFailedEntriesKeysCount());
  }

  @Test
  public void testReplaceNamenodeMemberships() throws IOException {
    MembershipStatePBImpl member = new MembershipStatePBImpl();
    member.setNamenodeId("nn1");
    GetNamenodeRegistrationsResponsePBImpl response = new GetNamenodeRegistrationsResponsePBImpl();
    response.setNamenodeMemberships(List.of(member));
    member.setNamenodeId("nn2");
    response.setNamenodeMemberships(List.of(member));
    assertEquals(List.of(member.getProto()), response.getProto().getNamenodeMembershipsList());
    response.setNamenodeMemberships(List.of());
    assertEquals(0, response.getProto().getNamenodeMembershipsCount());
  }

  @Test
  public void testReplaceNamespaceInfo() {
    GetNamespaceInfoResponsePBImpl response = new GetNamespaceInfoResponsePBImpl();
    response.setNamespaceInfo(Set.of(new FederationNamespaceInfo("bp1", "c", "ns1")));
    FederationNamespaceInfo replacement = new FederationNamespaceInfo("bp2", "c", "ns2");
    response.setNamespaceInfo(Set.of(replacement));
    assertEquals(1, response.getProto().getNamespaceInfosCount());
    assertEquals(Set.of(replacement), response.getNamespaceInfo());
    response.setNamespaceInfo(Set.of());
    assertEquals(0, response.getProto().getNamespaceInfosCount());
  }

  @Test
  public void testReplacePopulatedMessage() throws IOException {
    AddMountTableEntriesResponsePBImpl response = new AddMountTableEntriesResponsePBImpl();
    AddMountTableEntriesResponseProto replacement = AddMountTableEntriesResponseProto.newBuilder()
        .addFailedEntriesKeys("/new").build();
    response.setStatus(true);
    response.setFailedRecordsKeys(List.of("/old"));
    response.setProto(replacement);
    assertEquals(replacement, response.getProto());
    response.setStatus(true);
    response.setFailedRecordsKeys(List.of("/old"));
    response.readInstance(Base64.getEncoder().encodeToString(replacement.toByteArray()));
    assertEquals(replacement, response.getProto());
    response.setStatus(false);
    assertFalse(response.getStatus());
    assertEquals(List.of("/new"), response.getFailedRecordsKeys());
  }
}
