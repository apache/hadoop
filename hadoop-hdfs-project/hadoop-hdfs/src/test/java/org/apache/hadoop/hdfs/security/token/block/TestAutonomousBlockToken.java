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

package org.apache.hadoop.hdfs.security.token.block;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol;
import org.apache.hadoop.hdfs.protocolPB.ClientDatanodeProtocolPB;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.ClientDatanodeProtocolService;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetReplicaVisibleLengthResponseProto;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.Server;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.Groups;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.thirdparty.protobuf.BlockingService;
import org.apache.hadoop.io.WritableUtils;
import org.junit.jupiter.api.AfterEach;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.ArgumentMatchers.any;
import java.util.EnumSet;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.AccessModeProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.BlockTokenSecretProto;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.security.token.SecretManager.InvalidToken;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.thirdparty.protobuf.DescriptorProtos;
import org.apache.hadoop.thirdparty.protobuf.Descriptors;
import org.apache.hadoop.thirdparty.protobuf.DynamicMessage;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Finite exclusive capability primitives; no autonomous data RPC is exercised. */
public class TestAutonomousBlockToken {
  private static BlockTokenSecretManager master(boolean proto) {
    return new BlockTokenSecretManager(600000, 300000, 0, 1, "pool", null, proto);
  }

  private static ExtendedBlock block() {
    return new ExtendedBlock("pool", 123, 4095, 1001);
  }

  private static void decode(BlockTokenIdentifier id, byte[] bytes) throws IOException {
    id.readFields(new DataInputStream(new ByteArrayInputStream(bytes)));
  }

  private static final byte[] MAGIC =
      "HDFS-READ-AT-CUT/1\0".getBytes(StandardCharsets.US_ASCII);

  @AfterEach
  public void resetSecurity() {
    UserGroupInformation.reset();
    Groups.reset();
  }

  /** Independent legacy wire construction for malformed/tamper inputs. */
  private static byte[] frame(BlockTokenSecretProto proto) throws IOException {
    DataOutputBuffer out = new DataOutputBuffer();
    WritableUtils.writeVLong(out, 0);
    WritableUtils.writeVInt(out, -88);
    WritableUtils.writeString(out, null);
    WritableUtils.writeString(out, proto.getBlockPoolId());
    WritableUtils.writeVLong(out, proto.getBlockId());
    for (int i = 0; i < 3; i++) {
      WritableUtils.writeVInt(out, 0);
    }
    byte[] inner = proto.toByteArray();
    WritableUtils.writeVInt(out, MAGIC.length + inner.length);
    out.write(MAGIC);
    out.write(inner);
    return Arrays.copyOf(out.getData(), out.getLength());
  }

  private static BlockTokenSecretProto inner(byte[] framed) throws IOException {
    // The unchanged legacy entry point models what an older reader can see.
    BlockTokenIdentifier old = new BlockTokenIdentifier();
    old.readFieldsLegacy(new DataInputStream(new ByteArrayInputStream(framed)));
    assertEquals(0, old.getExpiryDate());
    assertEquals(null, old.getUserId());
    assertTrue(old.getAccessModes().isEmpty());
    byte[] payload = old.getHandshakeMsg();
    assertArrayEquals(MAGIC, Arrays.copyOf(payload, MAGIC.length));
    return BlockTokenSecretProto.parseFrom(Arrays.copyOfRange(payload, MAGIC.length,
        payload.length));
  }

  @Test
  public void testCappedSignatureVersionAndOrdinaryOperationRefusal() throws Exception {
    // Fenced capability is independent of ordinary encoding.
    BlockTokenSecretManager signer = master(false);
    BlockTokenSecretManager verifier = new BlockTokenSecretManager(
        600000, 300000, "pool", null, false);
    verifier.addKeys(signer.exportKeys());
    long deadline = Time.now() + 30000;
    Token<BlockTokenIdentifier> token = signer.generateAutonomousReadToken(
        "reader@REALM", block(), deadline);
    BlockTokenIdentifier id = token.decodeIdentifier();
    assertEquals("pool:123", id.getUser().getUserName());
    assertTrue(id.isAutonomousRead());
    assertEquals(deadline, id.getExpiryDate());
    assertEquals(1001, id.getReadAtCutGenerationStamp());
    assertEquals(4095, id.getReadAtCutLength());
    assertArrayEquals(token.getPassword(), verifier.retrievePassword(id));
    verifier.checkAccess(token, "reader@REALM", block(),
        BlockTokenIdentifier.AccessMode.READ_AT_CUT);
    for (BlockTokenIdentifier.AccessMode mode : EnumSet.range(
        BlockTokenIdentifier.AccessMode.READ, BlockTokenIdentifier.AccessMode.REPLACE)) {
      assertThrows(InvalidToken.class, () -> verifier.checkAccess(token, null, block(), mode));
    }
    ExtendedBlock changed = new ExtendedBlock(block());
    changed.setGenerationStamp(1002);
    assertThrows(InvalidToken.class, () -> verifier.checkAccess(token, null, changed,
        BlockTokenIdentifier.AccessMode.READ_AT_CUT));
    changed.setGenerationStamp(1001);
    changed.setNumBytes(4096);
    assertThrows(InvalidToken.class, () -> verifier.checkAccess(token, null, changed,
        BlockTokenIdentifier.AccessMode.READ_AT_CUT));
    BlockTokenSecretProto modified = inner(token.getIdentifier())
        .toBuilder().setReadAtCutLength(4096).build();
    Token<BlockTokenIdentifier> tampered = new Token<>(frame(modified), token.getPassword(),
        token.getKind(), token.getService());
    assertThrows(InvalidToken.class, () -> verifier.checkAccess(tampered, null, changed,
        BlockTokenIdentifier.AccessMode.READ_AT_CUT));
    assertThrows(IOException.class,
        () -> signer.generateAutonomousReadToken("reader", block(), Time.now()));
    assertThrows(IllegalArgumentException.class, () -> signer.generateToken("reader", block(),
        EnumSet.of(BlockTokenIdentifier.AccessMode.READ_AT_CUT), null, null));
    assertThrows(IllegalArgumentException.class,
        () -> new Token<>(BlockTokenIdentifier.forAutonomousRead("reader", block()), signer));
    long ordinaryStart = Time.now();
    BlockTokenIdentifier ordinary = signer.generateToken("reader", block(),
        EnumSet.of(BlockTokenIdentifier.AccessMode.READ), null, null).decodeIdentifier();
    assertTrue(ordinary.getExpiryDate() >= ordinaryStart + 300000,
        "Per-call deadline must not change the manager lifetime");
    signer.setTokenLifetime(5000);
    long before = Time.now();
    BlockTokenIdentifier shortNative = signer.generateAutonomousReadToken(
        "reader", block(), deadline).decodeIdentifier();
    assertTrue(shortNative.getExpiryDate() >= before + 5000
        && shortNative.getExpiryDate() <= Time.now() + 5000);
    id.setExpiryDate(Time.now());
    assertThrows(InvalidToken.class, () -> verifier.checkAccess(id, null, block(),
        BlockTokenIdentifier.AccessMode.READ_AT_CUT));
  }

  @Test
  public void testMalformedMixedModesLegacyAndReaderReuse() throws Exception {
    BlockTokenSecretProto.Builder valid = BlockTokenSecretProto.newBuilder()
        .setExpiryDate(Time.now() + 30000).setKeyId(1).setUserId("reader")
        .setBlockPoolId("pool").setBlockId(123).addModes(AccessModeProto.READ_AT_CUT)
        .setReadAtCutGenerationStamp(1001).setReadAtCutLength(4095);
    BlockTokenIdentifier id = new BlockTokenIdentifier();
    BlockTokenSecretProto[] invalid = {
        valid.clone().clearReadAtCutGenerationStamp().build(),
        valid.clone().clearReadAtCutLength().build(),
        valid.clone().setReadAtCutLength(-1).build(),
        valid.clone().setReadAtCutGenerationStamp(-1).build(),
        valid.clone().addModes(AccessModeProto.READ).build(),
        valid.clone().clearModes().addModes(AccessModeProto.READ).build()
    };
    for (BlockTokenSecretProto message : invalid) {
      assertThrows(IOException.class, () -> decode(id, frame(message)));
    }
    BlockTokenSecretProto ordinary = valid.clone().clearModes().addModes(AccessModeProto.READ)
        .clearReadAtCutGenerationStamp().clearReadAtCutLength().build();
    decode(id, ordinary.toByteArray());
    assertFalse(id.isAutonomousRead());
    decode(id, frame(valid.build()));
    assertEquals(EnumSet.of(BlockTokenIdentifier.AccessMode.READ_AT_CUT), id.getAccessModes());
    assertThrows(IOException.class, () -> id.writeLegacy(new DataOutputBuffer()));
    for (boolean proto : new boolean[]{false, true}) {
      BlockTokenIdentifier standard = master(proto).generateToken("reader", block(),
          EnumSet.of(BlockTokenIdentifier.AccessMode.READ), null, null).decodeIdentifier();
      decode(id, standard.getBytes());
      assertFalse(id.isAutonomousRead());
      assertEquals(-1, id.getReadAtCutGenerationStamp());
      assertEquals(-1, id.getReadAtCutLength());
      decode(id, frame(valid.build()));
      assertEquals(EnumSet.of(BlockTokenIdentifier.AccessMode.READ_AT_CUT), id.getAccessModes());
    }
  }

  @Test
  public void testLegacyFenceRejectsOldAuthenticationAndUnwrapping() throws Exception {
    Token<BlockTokenIdentifier> token = master(true).generateAutonomousReadToken(
        "reader", block(), Time.now() + 30000);
    DescriptorProtos.FileDescriptorProto.Builder file = HdfsProtos.getDescriptor().toProto()
        .toBuilder();
    for (DescriptorProtos.EnumDescriptorProto.Builder item : file.getEnumTypeBuilderList()) {
      if (item.getName().equals("AccessModeProto")) {
        for (int i = item.getValueCount() - 1; i >= 0; i--) {
          String mode = item.getValue(i).getName();
          if ("READ_AT_CUT".equals(mode) || "ASYNC_TRANSPORT".equals(mode)) {
            item.removeValue(i);
          }
        }
      }
    }
    for (DescriptorProtos.DescriptorProto.Builder item : file.getMessageTypeBuilderList()) {
      if (item.getName().equals("BlockTokenSecretProto")) {
        while (item.getFieldCount() > 9) {
          item.removeField(item.getFieldCount() - 1);
        }
      }
    }
    Descriptors.FileDescriptor old = Descriptors.FileDescriptor.buildFrom(file.build(),
        HdfsProtos.getDescriptor().getDependencies().toArray(new Descriptors.FileDescriptor[0]));
    Descriptors.Descriptor descriptor = old.findMessageTypeByName("BlockTokenSecretProto");
    byte[] unwrappedBytes = inner(token.getIdentifier()).toByteArray();
    DynamicMessage decoded = DynamicMessage.parseFrom(descriptor, unwrappedBytes);
    assertEquals(0, decoded.getRepeatedFieldCount(descriptor.findFieldByName("modes")),
        "Old DN cannot see READ_AT_CUT as READ");
    assertTrue(decoded.getUnknownFields().hasField(6));
    assertTrue(decoded.getUnknownFields().hasField(10));
    assertTrue(decoded.getUnknownFields().hasField(11));
    BlockTokenSecretManager signer = master(true);
    Token<BlockTokenIdentifier> signed = signer.generateAutonomousReadToken(
        "dn/service@REALM", block(), Time.now() + 30000);
    BlockTokenIdentifier oldLegacy = new BlockTokenIdentifier();
    oldLegacy.readFieldsLegacy(new DataInputStream(
        new ByteArrayInputStream(signed.getIdentifier())));
    assertEquals("pool:123", oldLegacy.getUser().getUserName());
    assertThrows(InvalidToken.class, () -> signer.retrievePassword(oldLegacy),
        "Old parser sees expiry zero before it can authenticate any principal");
    byte[] raw = inner(signed.getIdentifier()).toByteArray();
    assertThrows(IOException.class, () -> decode(new BlockTokenIdentifier(), raw),
        "New decoder cannot accept an unwrapped capability");
    BlockTokenIdentifier oldRawProto = new BlockTokenIdentifier() {
      @Override
      public byte[] getBytes() {
        return raw; // Preserve old decoder's raw-byte HMAC behavior.
      }
    };
    oldRawProto.readFieldsProtobuf(new DataInputStream(new ByteArrayInputStream(raw)));
    assertFalse(MessageDigest.isEqual(signed.getPassword(), signer.retrievePassword(oldRawProto)),
        "Removing the fence changes the native HMAC input");
    byte[] oversized = Arrays.copyOf(signed.getIdentifier(), 65537);
    assertThrows(IOException.class, () -> decode(new BlockTokenIdentifier(), oversized));
    byte[] trailing = Arrays.copyOf(signed.getIdentifier(), signed.getIdentifier().length + 1);
    assertThrows(IOException.class, () -> decode(new BlockTokenIdentifier(), trailing));
  }

  @Test
  public void testRpcVerifierRefusesCapabilityBeforeApplication() throws Exception {
    Configuration conf = new Configuration();
    conf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION, "kerberos");
    conf.setInt("ipc.client.connect.max.retries.on.sasl", 0);
    conf.setInt("ipc.client.connect.max.retries", 0);
    conf.setInt("ipc.client.rpc-timeout.ms", 2000);
    UserGroupInformation.setConfiguration(conf);
    BlockTokenSecretManager signer = master(true);
    BlockPoolTokenSecretManager pools = new BlockPoolTokenSecretManager();
    pools.addBlockPool("pool", signer);
    SecretManager<BlockTokenIdentifier> ipc = pools.clientRpcVerifier();
    Token<BlockTokenIdentifier> ordinary = signer.generateToken("reader", block(),
        EnumSet.of(BlockTokenIdentifier.AccessMode.READ), null, null);
    Token<BlockTokenIdentifier> cap = signer.generateAutonomousReadToken(
        "dn/service@REALM", block(), Time.now() + 30000);
    assertArrayEquals(cap.getPassword(), pools.retrievePassword(cap.decodeIdentifier()),
        "Data-transfer verifier still accepts the full signed envelope");
    assertThrows(InvalidToken.class, () -> ipc.retrievePassword(cap.decodeIdentifier()));
    AtomicInteger reached = new AtomicInteger();
    ClientDatanodeProtocolPB service = mock(ClientDatanodeProtocolPB.class);
    doAnswer(call -> {
      reached.incrementAndGet();
      return GetReplicaVisibleLengthResponseProto.newBuilder().setLength(7).build();
    }).when(service).getReplicaVisibleLength(any(), any());
    RPC.setProtocolEngine(conf, ClientDatanodeProtocolPB.class, ProtobufRpcEngine2.class);
    BlockingService protocol = ClientDatanodeProtocolService.newReflectiveBlockingService(service);
    Server server = new RPC.Builder(conf).setProtocol(ClientDatanodeProtocolPB.class)
        .setInstance(protocol).setBindAddress("127.0.0.1").setPort(0).setNumHandlers(2)
        .setSecretManager(ipc).build();
    server.start();
    InetSocketAddress address = NetUtils.getConnectAddress(server);
    ClientDatanodeProtocol ordinaryProxy = null;
    ClientDatanodeProtocol capProxy = null;
    try {
      UserGroupInformation first = UserGroupInformation.createRemoteUser("ordinary-client");
      first.addToken(ordinary);
      ordinaryProxy = DFSUtilClient.createClientDatanodeProtocolProxy(address, first, conf,
          NetUtils.getDefaultSocketFactory(conf));
      assertEquals(7, ordinaryProxy.getReplicaVisibleLength(block()));
      UserGroupInformation second = UserGroupInformation.createRemoteUser("capability-client");
      second.addToken(cap);
      capProxy = DFSUtilClient.createClientDatanodeProtocolProxy(address, second, conf,
          NetUtils.getDefaultSocketFactory(conf));
      ClientDatanodeProtocol rejected = capProxy;
      assertThrows(IOException.class, () -> rejected.getReplicaVisibleLength(block()));
      assertEquals(1, reached.get(), "AtCut must fail authentication before any RPC method");
    } finally {
      if (ordinaryProxy != null) {
        RPC.stopProxy(ordinaryProxy);
      }
      if (capProxy != null) {
        RPC.stopProxy(capProxy);
      }
      server.stop();
    }
  }
}
