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

package org.apache.hadoop.hdfs.protocol.datatransfer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpDatacenterAsyncWriteBlockProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.OpWriteBlockProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatanodeIDProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatanodeInfoProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.StorageTypeProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier.AccessMode;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.thirdparty.protobuf.CodedOutputStream;
import org.apache.hadoop.thirdparty.protobuf.UnknownFieldSet;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/** Actual Sender/Receiver framing in memory;no native packet writes or live SASL socket. */
public class TestDatacenterAsyncWriteRequest {
  @Test
  public void testDistinctBoundedOpcodeDispatchCannotFallBackToLegacyWriter() throws Exception {
    String pool = "BP-write-header";
    var master = new BlockTokenSecretManager(100000, 60000, 0, 2, pool, null, true);
    var first = new DatacenterAsyncPipelineIntent.Member("dn1", "s1", UUID.randomUUID().toString(),
        "/r1", "dc1");
    var second = new DatacenterAsyncPipelineIntent.Member("dn2", "s2", UUID.randomUUID().toString(),
        "/r2", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, new ExtendedBlock(pool, 101, 4096, 7), 3,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Arrays.asList(first, second), DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    long deadline = Time.now() + 30000;
    var transport = master.generateDatacenterAsyncTransportToken("writer", intent, deadline);
    byte[] grant = master.generateDatacenterAsyncProof(DatacenterAsyncProof
        .writeAttemptGrant(intent,
        false), deadline);
    ExtendedBlock empty = intent.getCapacity();
    empty.setNumBytes(0);
    var next = DatanodeInfoProto.newBuilder().setId(DatanodeIDProto.newBuilder()
        .setIpAddr("127.0.0.1").setHostName("localhost").setDatanodeUuid("dn2")
        .setXferPort(50010).setInfoPort(50075).setIpcPort(50020)).setLocation("/r2").build();
    var write = OpWriteBlockProto.newBuilder().setHeader(DataTransferProtoUtil.buildClientHeader(
        empty, "client", transport))
        .setStage(OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_CREATE)
        .setPipelineSize(2).setMinBytesRcvd(0).setMaxBytesRcvd(0).setLatestGenerationStamp(0)
        .setRequestedChecksum(DataTransferProtoUtil.toProto(intent.getChecksum()))
        .setStorageType(StorageTypeProto.DISK).setStorageId("s1").addTargets(next)
        .addTargetStorageIds("s2").addTargetStorageTypes(StorageTypeProto.DISK).build();
    var request = DatacenterAsyncWriteRequest.create(write, intent, grant, "dn1");
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new Sender(new DataOutputStream(bytes)).writeDatacenterAsyncBlock(request);
    AtomicReference<DatacenterAsyncWriteRequest> seen = new AtomicReference<>();
    Receiver receiver = mock(Receiver.class, call -> {
      if (call.getMethod().getName().equals("writeBlock")) {
        throw new AssertionError("Async request reached legacy WRITE_BLOCK");
      }
      if (call.getMethod().getName().equals("writeDatacenterAsyncBlock")) {
        seen.set(call.getArgument(0));
        return null;
      }
      return call.callRealMethod();
    });
    var input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    receiver.initialize(input);
    assertEquals(Op.DATACENTER_ASYNC_WRITE_BLOCK, receiver.readOp());
    receiver.processOp(Op.DATACENTER_ASYNC_WRITE_BLOCK);
    assertArrayEquals(intent.digest(), seen.get().getIntent().digest());
    assertArrayEquals(grant, seen.get().getGrant());
    assertEquals(0, input.available());
    assertEquals(92, Op.DATACENTER_ASYNC_WRITE_BLOCK.code);
    Receiver disabled = mock(Receiver.class, org.mockito.Mockito.CALLS_REAL_METHODS);
    disabled.initialize(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertEquals(Op.DATACENTER_ASYNC_WRITE_BLOCK, disabled.readOp());
    IOException unsupported = assertThrows(IOException.class,
        () -> disabled.processOp(Op.DATACENTER_ASYNC_WRITE_BLOCK));
    assertTrue(unsupported.getMessage().contains("not enabled"));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.create(write.toBuilder()
        .setStage(OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_APPEND).build(),
        intent, grant, "dn1"));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.create(write.toBuilder()
        .setHeader(write.getHeader().toBuilder().setBaseHeader(write.getHeader().getBaseHeader()
            .toBuilder().setBlock(PBHelperClient.convert(new ExtendedBlock(pool, 101, 0, 8)))))
        .build(), intent, grant, "dn1"));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.create(write.toBuilder()
        .setRequestedChecksum(DataTransferProtoUtil.toProto(DataChecksum.newDataChecksum(
            DataChecksum.Type.CRC32C, 1024))).build(), intent, grant, "dn1"));
    var ordinary = master.generateToken("writer", empty, EnumSet.of(AccessMode.WRITE), null, null);
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.create(write.toBuilder()
        .setHeader(DataTransferProtoUtil.buildClientHeader(empty, "client", ordinary)).build(),
        intent, grant, "dn1"));
    var proto = OpDatacenterAsyncWriteBlockProto.newBuilder().setProtocolVersion(2).setWrite(write)
        .setPipelineIntent(ByteString.copyFrom(intent.toBytes())).setWriteGrant(ByteString
        .copyFrom(grant))
        .setReceiverDatanodeUuid("dn1").build();
    seen.set(null);
    bytes.reset();
    proto.writeDelimitedTo(bytes);
    receiver.initialize(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertThrows(IOException.class, () -> receiver.processOp(Op.DATACENTER_ASYNC_WRITE_BLOCK));
    assertNull(seen.get(), "Malformed header must refuse before native writer dispatch");
    var unknown = proto.toBuilder().setProtocolVersion(1).setUnknownFields(UnknownFieldSet
        .newBuilder()
        .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build()).build();
    bytes.reset();
    unknown.writeDelimitedTo(bytes);
    receiver.initialize(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertThrows(IOException.class, () -> receiver.processOp(Op.DATACENTER_ASYNC_WRITE_BLOCK));
    assertNull(seen.get());
    bytes.reset();
    CodedOutputStream framing = CodedOutputStream.newInstance(bytes);
    framing.writeUInt32NoTag(DatacenterAsyncWriteRequest.MAX_HEADER_BYTES + 1);
    framing.flush();
    var oversized = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    IOException large = assertThrows(IOException.class,
        () -> DatacenterAsyncWriteRequest.readDelimitedFrom(oversized));
    assertTrue(large.getMessage().contains("bounded"),
        "Refuse size before payload allocation/read");
  }

  @Test
  public void testResumePreservesCutAndUsesTheGrantOfEachPipelineMember() throws Exception {
    String pool = "BP-resume-header";
    var master = new BlockTokenSecretManager(100000, 60000, 0, 2, pool, null, true);
    var first = new DatacenterAsyncPipelineIntent.Member("dn1", "s1", UUID.randomUUID().toString(),
        "/r1", "dc1");
    var second = new DatacenterAsyncPipelineIntent.Member("dn2", "s2", UUID.randomUUID().toString(),
        "/r2", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, new ExtendedBlock(pool, 101, 4096, 8), 4,
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
        Arrays.asList(first, second), DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
    long deadline = Time.now() + 30000;
    long cut = 513;
    var block = intent.getCapacity();
    block.setNumBytes(cut);
    var token = master.generateDatacenterAsyncTransportToken("writer", intent, deadline);
    var next = DatanodeInfoProto.newBuilder().setId(DatanodeIDProto.newBuilder()
        .setIpAddr("127.0.0.1").setHostName("localhost").setDatanodeUuid("dn2")
        .setXferPort(50010).setInfoPort(50075).setIpcPort(50020)).setLocation("/r2").build();
    var write = OpWriteBlockProto.newBuilder()
        .setHeader(DataTransferProtoUtil.buildClientHeader(block, "client", token))
        .setStage(OpWriteBlockProto.BlockConstructionStage.PIPELINE_SETUP_STREAMING_RECOVERY)
        .setPipelineSize(2).setMinBytesRcvd(cut).setMaxBytesRcvd(cut).setLatestGenerationStamp(0)
        .setRequestedChecksum(DataTransferProtoUtil.toProto(intent.getChecksum()))
        .setStorageType(StorageTypeProto.DISK).setStorageId("s1").addTargets(next)
        .addTargetStorageIds("s2").addTargetStorageTypes(StorageTypeProto.DISK).build();
    byte[] head = master.generateDatacenterAsyncProof(DatacenterAsyncProof.writerResume(
        intent, cut, new DatacenterAsyncProof.Target("dn1", "s1"), new byte[32], false),
        deadline);
    byte[] tail = master.generateDatacenterAsyncProof(DatacenterAsyncProof.writerResume(
        intent, cut, new DatacenterAsyncProof.Target("dn2", "s2"), new byte[32], false),
        deadline);
    var request = DatacenterAsyncWriteRequest.resume(write, intent, head, "dn1",
        java.util.List.of(tail));
    var bytes = new ByteArrayOutputStream();
    request.writeDelimitedTo(bytes);
    var parsed = DatacenterAsyncWriteRequest.readDelimitedFrom(
        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertTrue(parsed.isResume());
    assertEquals(cut, parsed.getResumeOffset());
    assertArrayEquals(head, parsed.getGrant());

    var downstream = write.toBuilder().setStorageId("s2").clearTargets()
        .clearTargetStorageIds().clearTargetStorageTypes().build();
    var forwarded = parsed.forwardTo(downstream, "dn2");
    assertTrue(forwarded.isResume());
    assertEquals(cut, forwarded.getResumeOffset());
    assertArrayEquals(tail, forwarded.getGrant());
    assertThrows(IOException.class, () -> parsed.forwardTo(downstream, "dn1"));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.resume(write, intent,
        head, "dn1", java.util.List.of()));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.resume(write, intent,
        tail, "dn1", java.util.List.of(head)));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.resume(
        write.toBuilder().setMaxBytesRcvd(cut + 1).build(), intent, head, "dn1",
        java.util.List.of(tail)));
    assertThrows(IOException.class, () -> DatacenterAsyncWriteRequest.resume(
        write.toBuilder().setLatestGenerationStamp(9).build(), intent, head, "dn1",
        java.util.List.of(tail)));
    assertThrows(IOException.class,
        () -> DatacenterAsyncWriteRequest.create(write, intent, head, "dn1"));
  }
}
