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
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier.AccessMode;
import org.apache.hadoop.util.DataChecksum;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real native key/password and codecs;not a live SASL socket or public packet writer. */
public class TestDatacenterAsyncTransportToken {
  @Test
  public void testTransportOnlyCredentialCannotAuthorizeDataIpcOrMintWriterGrants()
      throws Exception {
    for (boolean protobuf : new boolean[]{false, true}) {
      String pool = "BP-transport";
      var master = new BlockTokenSecretManager(100000, 60000, 0, 2, pool, null, protobuf);
      var worker = new BlockTokenSecretManager(100000, 60000, pool, null, protobuf);
      worker.addKeys(master.exportKeys());
      var members = Collections.singletonList(new DatacenterAsyncPipelineIntent.Member("dn1", "s1",
          UUID.randomUUID().toString(), "/r1", "dc1"));
      var intent = DatacenterAsyncPipelineIntent.create(41, new ExtendedBlock(pool, 101, 4096, 7),
          3, UUID.randomUUID().toString(), UUID.randomUUID().toString(), new byte[32], 3,
          members, DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512));
      long deadline = Time.now() + 20000;
      var token = master.generateDatacenterAsyncTransportToken("writer", intent, deadline);
      BlockTokenIdentifier id = new BlockTokenIdentifier();
      id.readFields(new DataInputStream(new ByteArrayInputStream(token.getIdentifier())));
      BlockTokenIdentifier.decodeAsyncTransport(token.getIdentifier());
      worker.verifyDatacenterAsyncTransportToken(token, intent.getCapacity(), "s1");
      assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncTransportToken(token,
          intent.getCapacity(), "wrong-storage"));
      assertThrows(IOException.class, () -> BlockTokenIdentifier.decodeAsyncTransport(
          new byte[BlockTokenIdentifier.MAX_ASYNC_TRANSPORT_BYTES + 1]));
      assertThrows(IOException.class, () -> BlockTokenIdentifier.decodeAsyncTransport(
          Arrays.copyOf(token.getIdentifier(), token.getIdentifier().length - 1)));
      assertTrue(id.isAsyncTransport());
      assertFalse(id.isAutonomousRead());
      assertEquals(EnumSet.of(AccessMode.ASYNC_TRANSPORT), id.getAccessModes());
      assertTrue(id.getExpiryDate() <= deadline);
      assertArrayEquals(new String[]{"s1"}, id.getStorageIds());
      // Same native password lookup used by SaslDataTransferServer.buildServerPassword.
      assertArrayEquals(token.getPassword(), worker.retrievePassword(id));
      worker.checkAccess(token, "writer", intent.getCapacity(), AccessMode.ASYNC_TRANSPORT);
      for (AccessMode mode : AccessMode.values()) {
        if (mode != AccessMode.ASYNC_TRANSPORT) {
          assertThrows(IOException.class, () -> worker.checkAccess(token, "writer",
              intent.getCapacity(), mode));
        }
      }
      assertThrows(IOException.class, () -> worker.checkAccess(token, "other-user",
          intent.getCapacity(), AccessMode.ASYNC_TRANSPORT));
      assertThrows(IOException.class, () -> worker.checkAccess(token, "writer",
          new ExtendedBlock(pool, 102, 4096, 7), AccessMode.ASYNC_TRANSPORT));
      BlockPoolTokenSecretManager pools = new BlockPoolTokenSecretManager();
      pools.addBlockPool(pool, worker);
      assertArrayEquals(token.getPassword(), pools.retrievePassword(id));
      assertThrows(IOException.class, () -> pools.clientRpcVerifier().retrievePassword(id));
      assertThrows(IllegalArgumentException.class, () -> master.generateToken("writer",
          intent.getCapacity(), EnumSet.of(AccessMode.ASYNC_TRANSPORT, AccessMode.WRITE), null,
          null));
      assertThrows(IllegalArgumentException.class, () -> master.generateToken("writer",
          intent.getCapacity(), EnumSet.of(AccessMode.ASYNC_TRANSPORT), null, null));
      assertThrows(IOException.class, () -> worker.generateDatacenterAsyncTransportToken("writer",
          intent, deadline));
      assertThrows(IOException.class, () -> master.generateDatacenterAsyncTransportToken("writer",
          intent, Time.now() - 1));
      // A transport password is client-visible;it must not become a server grant-MAC key.
      byte[] grant = master.generateDatacenterAsyncProof(DatacenterAsyncProof.writeAttemptGrant(
          intent, false), deadline);
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(token.getPassword(), "HmacSHA256"));
      byte[] forged = Arrays.copyOf(grant, grant.length);
      byte[] signature = mac.doFinal(Arrays.copyOf(grant, grant.length - 32));
      System.arraycopy(signature, 0, forged, forged.length - 32, 32);
      assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(forged,
          DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT));
      var malformed = org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.BlockTokenSecretProto
          .parseFrom(token.getIdentifier()).toBuilder()
          .addModes(org.apache.hadoop.hdfs.protocol.proto
              .HdfsProtos.AccessModeProto.WRITE).build().toByteArray();
      assertThrows(IOException.class, () -> BlockTokenIdentifier.decodeAsyncTransport(malformed));
      var tokenCopy = new org.apache.hadoop.security.token.Token<BlockTokenIdentifier>(token);
      tokenCopy.setPassword(new byte[token.getPassword().length]);
      assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncTransportToken(tokenCopy,
          intent.getCapacity(), "s1"));
      id.getAccessModes().add(AccessMode.WRITE); // No mixed-role fallback,even for an in-memory ID.
      assertThrows(IOException.class, () -> worker.retrievePassword(id));
      assertThrows(IOException.class, () -> worker.checkAccess(id, "writer", intent.getCapacity(),
          AccessMode.WRITE));
    }
  }
}
