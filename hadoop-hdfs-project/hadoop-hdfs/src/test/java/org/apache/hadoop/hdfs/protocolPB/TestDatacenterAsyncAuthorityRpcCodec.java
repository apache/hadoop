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

package org.apache.hadoop.hdfs.protocolPB;

import java.io.IOException;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.proto.DatanodeProtocolProtos.DatacenterAsyncAuthorityRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.DatanodeProtocolProtos.DatacenterAsyncAuthorityResponseProto;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncAuthorityProof;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.NodeType;
import org.apache.hadoop.hdfs.server.common.StorageInfo;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Request secrecy/bounds only: fake response bytes are not treated as authenticated evidence. */
public class TestDatacenterAsyncAuthorityRpcCodec {
  @Test
  public void testRequestDoesNotCarryBlockKeysAndOversizedResponseRefuses() throws Exception {
    BlockTokenSecretManager master = new BlockTokenSecretManager(100000, 60000,
        0, 2, "BP-codec", null, true);
    DatanodeRegistration registration = new DatanodeRegistration(new DatanodeID("127.0.0.1",
        "localhost", "dn-one", 1, 2, 3, 4), new StorageInfo(NodeType.DATA_NODE),
        master.exportKeys(), "qualification");
    assertTrue(registration.getExportedKeys().getCurrentKey().getEncodedKey().length > 0);
    DatanodeProtocolPB wire = mock(DatanodeProtocolPB.class);
    when(wire.requestDatacenterAsyncAuthority(any(), any())).thenReturn(
        DatacenterAsyncAuthorityResponseProto.newBuilder()
            .setAuthorityProof(ByteString.copyFrom(new byte[32])).build());
    DatanodeProtocolClientSideTranslatorPB client =
        new DatanodeProtocolClientSideTranslatorPB(wire);
    byte[] opaque = client.requestDatacenterAsyncAuthority(registration,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", System.currentTimeMillis() + 1000, 1);
    assertEquals(32, opaque.length); // Codec only; actual consumer verifies the MAC separately.
    ArgumentCaptor<DatacenterAsyncAuthorityRequestProto> request =
        ArgumentCaptor.forClass(DatacenterAsyncAuthorityRequestProto.class);
    verify(wire).requestDatacenterAsyncAuthority(isNull(), request.capture());
    assertEquals(0, request.getValue().getRegistration().getKeys().getAllKeysCount());
    assertEquals(0, request.getValue().getRegistration().getKeys().getCurrentKey()
        .getKeyBytes().size());
    assertTrue(registration.getExportedKeys().getCurrentKey().getEncodedKey().length > 0);
    when(wire.requestDatacenterAsyncAuthority(any(), any())).thenReturn(
        DatacenterAsyncAuthorityResponseProto.newBuilder().setAuthorityProof(
            ByteString.copyFrom(new byte[DatacenterAsyncAuthorityProof.MAX_BYTES + 1])).build());
    assertThrows(IOException.class, () -> client.requestDatacenterAsyncAuthority(registration,
        "a066eb52-bc16-4fe8-86c3-6f33c0e93db4", System.currentTimeMillis() + 1000, 1));
  }
}
