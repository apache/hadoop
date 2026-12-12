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
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos
    .CloseAutonomousReadSessionRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos
    .OpenAutonomousReadSessionRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos
    .OpenAutonomousReadSessionResponseProto;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolTranslatorPB;
import org.apache.hadoop.thirdparty.protobuf.ServiceException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Codec compatibility/negative validation only; native authentication is tested separately. */
public class TestAutonomousReadSessionWire {
  @Test
  public void testBootstrapScopeCloseAndMalformedResponses() throws Exception {
    String boot = "00000000-0000-0000-0000-000000000001";
    String handle = "00000000-0000-0000-0000-000000000002";
    AutonomousReadSession session = new AutonomousReadSession("pool", boot, handle, 7, 2, 100);
    ClientProtocol server = mock(ClientProtocol.class);
    when(server.openAutonomousReadSession(true, true, 5, 1, 1000, 30000)).thenReturn(session);
    ClientNamenodeProtocolServerSideTranslatorPB encoding =
        new ClientNamenodeProtocolServerSideTranslatorPB(server);
    OpenAutonomousReadSessionRequestProto request =
        OpenAutonomousReadSessionRequestProto.newBuilder()
        .setOptedIn(true).setAllowStaleAuthorization(true).setMinimumTxId(5).setEpochFloor(1)
        .setLifetimeMs(1000).setMaxProofAgeMs(30000).build();
    OpenAutonomousReadSessionResponseProto response =
        encoding.openAutonomousReadSession(null, request);
    ClientNamenodeProtocolPB rpc = mock(ClientNamenodeProtocolPB.class);
    when(rpc.openAutonomousReadSession(isNull(), any())).thenReturn(response);
    ClientNamenodeProtocolTranslatorPB decoding = new ClientNamenodeProtocolTranslatorPB(rpc);
    AutonomousReadSession decoded =
        decoding.openAutonomousReadSession(true, true, 5, 1, 1000, 30000);
    assertEquals(handle, decoded.getHandle());
    assertEquals(boot, decoded.getServerBootId());
    assertEquals(100, decoded.getRemainingMs());
    assertTrue(decoded.isDegraded());
    CloseAutonomousReadSessionRequestProto close =
        CloseAutonomousReadSessionRequestProto.newBuilder()
        .setBlockPoolId("pool").setServerBootId(boot).setHandle(handle).build();
    encoding.closeAutonomousReadSession(null, close);
    verify(server).closeAutonomousReadSession("pool", boot, handle);
    when(rpc.openAutonomousReadSession(isNull(), any()))
        .thenReturn(response.toBuilder().setDegraded(false).build());
    assertThrows(IOException.class,
        () -> decoding.openAutonomousReadSession(true, true, 5, 1, 1000, 30000));
    when(rpc.openAutonomousReadSession(isNull(), any()))
        .thenReturn(response.toBuilder().setConfirmedTxId(4).build());
    assertThrows(IOException.class,
        () -> decoding.openAutonomousReadSession(true, true, 5, 1, 1000, 30000));
    when(rpc.openAutonomousReadSession(isNull(), any()))
        .thenReturn(response.toBuilder().setHandle("wrong").build());
    assertThrows(IOException.class,
        () -> decoding.openAutonomousReadSession(true, true, 5, 1, 1000, 30000));
    when(rpc.openAutonomousReadSession(isNull(), any()))
        .thenReturn(response.toBuilder().setRemainingMs(0).build());
    assertThrows(IOException.class,
        () -> decoding.openAutonomousReadSession(true, true, 5, 1, 1000, 30000));
    when(server.openAutonomousReadSession(true, true, 5, 1, 1000, 30000))
        .thenThrow(new IOException("unsupported"));
    assertThrows(ServiceException.class, () -> encoding.openAutonomousReadSession(null, request));
  }
}
