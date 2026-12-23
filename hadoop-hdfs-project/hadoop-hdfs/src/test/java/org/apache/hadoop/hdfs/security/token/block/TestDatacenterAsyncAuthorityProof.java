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
import java.lang.reflect.Field;
import java.util.Arrays;
import org.apache.hadoop.util.FakeTimer;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Codec/MAC test only; actual QJM majority is tested by the native bootstrap fixture. */
public class TestDatacenterAsyncAuthorityProof {
  @Test
  public void testBoundedFrameRoleScopeMacAndDeadline() throws Exception {
    String nonce = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
    BlockTokenSecretManager master = new BlockTokenSecretManager(100000, 60000,
        0, 2, "BP-authority", null, true);
    BlockTokenSecretManager worker = new BlockTokenSecretManager(100000, 60000,
        "BP-authority", null, true);
    FakeTimer clock = new FakeTimer(System.currentTimeMillis());
    Field field = BlockTokenSecretManager.class.getDeclaredField("timer");
    field.setAccessible(true);
    field.set(master, clock);
    field.set(worker, clock);
    worker.addKeys(master.exportKeys());
    byte[] valid = master.generateDatacenterAsyncAuthorityProof("dn-one", nonce, 7, 13,
        clock.now() + 60000);
    DatacenterAsyncAuthorityProof decoded = DatacenterAsyncAuthorityProof.fromBytes(valid);
    assertEquals(clock.now() + 30000, decoded.getExpiresAt());
    BlockTokenSecretManager.VerifiedAsyncAuthority proof =
        worker.verifyDatacenterAsyncAuthorityProof(valid);
    proof.requireScope("BP-authority", "dn-one", nonce);
    assertEquals(7, proof.getEpoch());
    assertEquals(13, proof.getSyncedTxId());
    assertThrows(IOException.class, () -> proof.requireScope("BP-other", "dn-one", nonce));
    assertThrows(IOException.class, () -> proof.requireScope("BP-authority", "dn-other", nonce));
    assertThrows(IOException.class, () -> proof.requireScope("BP-authority", "dn-one", "old"));
    for (int i = 0; i < valid.length; i++) {
      byte[] changed = valid.clone();
      changed[i] ^= 1;
      assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncAuthorityProof(changed),
          "Tampered authority byte " + i);
    }
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(valid,
        DatacenterAsyncProof.Purpose.LOCAL_WRITE_GRANT));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncAuthorityProof(
        "dn-one", nonce, 7, 13, clock.now() + 100));
    assertThrows(IOException.class, () -> DatacenterAsyncAuthorityProof.fromBytes(
        new byte[DatacenterAsyncAuthorityProof.MAX_BYTES + 1]));
    assertThrows(IOException.class, () -> DatacenterAsyncAuthorityProof.fromBytes(
        Arrays.copyOf(valid, valid.length + 1)));
    BlockTokenIdentifier legacy = new BlockTokenIdentifier();
    legacy.readFieldsLegacy(new DataInputStream(new ByteArrayInputStream(valid)));
    assertEquals(0, legacy.getExpiryDate());
    assertTrue(legacy.getAccessModes().isEmpty());
    clock.advance(-1);
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncAuthorityProof(valid));
    clock.advance(30001);
    assertThrows(IOException.class, () -> proof.requireScope("BP-authority", "dn-one", nonce));
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncAuthorityProof(valid));
  }
}
