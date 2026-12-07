/*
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

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcRequestHeaderProto;
import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcKindProto;
import org.apache.hadoop.ipc.protobuf.ProtobufRpcEngine2Protos.RequestHeaderProto;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Real socket coverage of fragmented framing and byte-identical forwarding. */
public class TestLoopbackPartitionProxy {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testFragmentedHeldRpc(boolean replay) throws Exception {
    byte[] client = new byte[16];
    java.util.Arrays.fill(client, (byte) 37);
    ByteArrayOutputStream payload = new ByteArrayOutputStream();
    RpcRequestHeaderProto.newBuilder().setRpcKind(RpcKindProto.RPC_PROTOCOL_BUFFER)
        .setRpcOp(RpcRequestHeaderProto.OperationProto.RPC_FINAL_PACKET)
        .setCallId(723).setRetryCount(4).setClientId(ByteString.copyFrom(client))
        .build().writeDelimitedTo(payload);
    RequestHeaderProto.newBuilder().setMethodName("updateReplicaUnderRecovery")
        .setDeclaringClassProtocolName("test.InterDatanodeProtocol").setClientProtocolVersion(1)
        .build().writeDelimitedTo(payload);
    payload.write(new byte[]{3, 9, 8, 7});
    byte[] frame = ByteBuffer.allocate(payload.size() + 4).putInt(payload.size())
        .put(payload.toByteArray()).array();
    InetAddress loopback = InetAddress.getByName("127.0.0.1");
    try (ServerSocket backend = new ServerSocket(0, 5, loopback);
         LoopbackPartitionProxy proxy = new LoopbackPartitionProxy(
             new InetSocketAddress(loopback, backend.getLocalPort()))) {
      backend.setSoTimeout(5000);
      proxy.captureNextHeldRpc(replay);
      proxy.holdRequests(true);
      try (Socket front = new Socket(loopback, proxy.address().getPort());
           Socket peer = backend.accept()) {
        peer.setSoTimeout(5000);
        front.getOutputStream().write(frame, 0, 2);
        GenericTestUtils.waitFor(() -> proxy.assemblingRpcBytes() == 2, 10, 3000);
        front.getOutputStream().write(frame, 2, 5);
        GenericTestUtils.waitFor(() -> proxy.assemblingRpcBytes() == 7, 10, 3000);
        front.getOutputStream().write(frame, 7, frame.length - 7);
        GenericTestUtils.waitFor(() -> proxy.heldRequestBytes() == frame.length, 10, 3000);
        assertEquals(0, proxy.forwardedRpcCopies());
        assertEquals(723, proxy.capturedCallId());
        assertEquals(4, proxy.capturedRetryCount());
        assertArrayEquals(client, proxy.capturedClientId());
        assertArrayEquals(frame, proxy.capturedRpcFrame());
        proxy.holdRequests(false);
        int copies = replay ? 2 : 1;
        byte[] received = new byte[frame.length * copies];
        new DataInputStream(peer.getInputStream()).readFully(received);
        byte[] expected = new byte[received.length];
        for (int i = 0; i < copies; i++) {
          System.arraycopy(frame, 0, expected, i * frame.length, frame.length);
        }
        assertArrayEquals(expected, received);
        GenericTestUtils.waitFor(() -> proxy.forwardedRpcCopies() == copies
            && proxy.forwardedHeldRequestBytes() == (long) frame.length * copies, 10, 3000);
        assertEquals((long) frame.length * copies, proxy.forwardedHeldRequestBytes());
      }
    }
  }
}
