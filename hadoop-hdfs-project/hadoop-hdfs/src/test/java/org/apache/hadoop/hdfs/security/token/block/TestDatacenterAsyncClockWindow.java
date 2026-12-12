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

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.util.FakeTimer;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pairwise clock assumption and conservative deadlines, not NTP qualification. */
public class TestDatacenterAsyncClockWindow {
  private static final String POOL = "BP-clock";
  private static final String NONCE = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
  private static DatacenterAsyncProof.Target target() throws IOException {
    return new DatacenterAsyncProof.Target("dn-one", "storage-one");
  }
  private final ExtendedBlock block = new ExtendedBlock(POOL, 101, 512, 17);
  private final byte[] contract = new byte[32];

  private BlockTokenSecretManager manager(boolean master, FakeTimer timer) throws Exception {
    BlockTokenSecretManager result = master
        ? new BlockTokenSecretManager(100000, 60000, 0, 2, POOL, null, true)
        : new BlockTokenSecretManager(100000, 60000, POOL, null, true);
    Field field = BlockTokenSecretManager.class.getDeclaredField("timer");
    field.setAccessible(true);
    field.set(result, timer);
    result.configureDatacenterAsyncClock(new Configuration(false));
    return result;
  }

  @Test
  public void testPairwiseBoundsAndCachedDeadlineForBothPurposes() throws Exception {
    long issued = System.currentTimeMillis();
    FakeTimer issuerClock = new FakeTimer(issued);
    FakeTimer receiverClock = new FakeTimer(issued);
    BlockTokenSecretManager issuer = manager(true, issuerClock);
    BlockTokenSecretManager receiver = manager(false, receiverClock);
    receiver.addKeys(issuer.exportKeys());
    byte[] authority = issuer.generateDatacenterAsyncAuthorityProof("dn-one", NONCE, 7, 13,
        issued + 30000);
    byte[] grant = issuer.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(
        41, new ExtendedBlock(POOL, 101, 0, 17), 4096, 7, NONCE, contract,
        Collections.singletonList(target()), false),
        issued + 30000);
    for (long offset : new long[]{-1000, 0, 1000, 28999}) {
      receiverClock.advance(issued + offset - receiverClock.now());
      BlockTokenSecretManager.VerifiedAsyncAuthority a =
          receiver.verifyDatacenterAsyncAuthorityProof(authority);
      BlockTokenSecretManager.VerifiedAsyncProof g = receiver.verifyDatacenterAsyncProof(
          grant, DatacenterAsyncProof.Purpose.LOCAL_WRITE_GRANT);
      assertEquals(issued + 29000, a.getExpiresAt());
      assertEquals(issued + 29000, g.getExpiresAt());
      a.requireScope(POOL, "dn-one", NONCE);
      g.requireScope(41, block, 7, NONCE, contract, target(), false);
      receiverClock.advance(issued + 29000 - receiverClock.now());
      assertThrows(IOException.class, () -> a.requireScope(POOL, "dn-one", NONCE));
      assertThrows(IOException.class,
          () -> g.requireScope(41, block, 7, NONCE, contract, target(), false));
    }
    for (long offset : new long[]{-1001, 29000, 30000}) {
      receiverClock.advance(issued + offset - receiverClock.now());
      assertThrows(IOException.class,
          () -> receiver.verifyDatacenterAsyncAuthorityProof(authority));
      assertThrows(IOException.class, () -> receiver.verifyDatacenterAsyncProof(
          grant, DatacenterAsyncProof.Purpose.LOCAL_WRITE_GRANT));
    }
    Configuration invalid = new Configuration(false);
    for (long skew : new long[]{-1, 5001, Long.MAX_VALUE}) {
      invalid.setLong(DFSConfigKeys.DFS_DATACENTER_ASYNC_CLOCK_SKEW_MS_KEY, skew);
      assertThrows(IllegalArgumentException.class,
          () -> receiver.configureDatacenterAsyncClock(invalid));
    }
  }

  @Test
  public void testReceiptCannotExtendConservativeGrantDeadline() throws Exception {
    long issued = System.currentTimeMillis();
    FakeTimer nnClock = new FakeTimer(issued);
    FakeTimer dnClock = new FakeTimer(issued + 1000);
    BlockTokenSecretManager nn = manager(true, nnClock);
    BlockTokenSecretManager dn = manager(false, dnClock);
    dn.addKeys(nn.exportKeys());
    byte[] grant = nn.generateDatacenterAsyncProof(DatacenterAsyncProof.writeGrant(
        41, new ExtendedBlock(POOL, 101, 0, 17), 4096, 7, NONCE, contract,
        Collections.singletonList(target()), true),
        issued + 30000);
    BlockTokenSecretManager.VerifiedAsyncProof verified = dn.verifyDatacenterAsyncProof(
        grant, DatacenterAsyncProof.Purpose.LOCAL_WRITE_GRANT);
    byte[] receipt = dn.generateDatacenterAsyncReceipt(DatacenterAsyncProof.finalizedReceipt(
        41, block, 7, NONCE, contract, new byte[32], target(), true), verified, Long.MAX_VALUE);
    assertTrue(DatacenterAsyncProof.fromBytes(receipt).getExpiresAt() <= verified.getExpiresAt());
    BlockTokenSecretManager.VerifiedAsyncProof ack = nn.verifyDatacenterAsyncProof(
        receipt, DatacenterAsyncProof.Purpose.LOCAL_FINALIZED_RECEIPT);
    assertEquals(issued + 28000, ack.getExpiresAt());
    ack.requireScope(41, block, 7, NONCE, contract, target(), true);
    nnClock.advance(28000);
    assertThrows(IOException.class,
        () -> ack.requireScope(41, block, 7, NONCE, contract, target(), true));
    dnClock.advance(28000);
    assertThrows(IOException.class, () -> dn.generateDatacenterAsyncReceipt(
        DatacenterAsyncProof.finalizedReceipt(41, block, 7, NONCE, contract, new byte[32],
            target(), true), verified, Long.MAX_VALUE));
  }
}
