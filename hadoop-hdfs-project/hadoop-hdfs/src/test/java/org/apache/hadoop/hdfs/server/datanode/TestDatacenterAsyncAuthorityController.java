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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocolPB.DatanodeProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.security.token.block.BlockPoolTokenSecretManager;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Valid signed late replies over a controlled transport, not native socket failure. */
@Timeout(30)
public class TestDatacenterAsyncAuthorityController {
  @TempDir
  private Path temp;

  @Test
  public void testFailedAndLateInstallationAckCannotMarkControllerReady() throws Exception {
    var floorOnly = org.mockito.Mockito.mock(
        org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol.class,
        org.mockito.Mockito.CALLS_REAL_METHODS);
    org.mockito.Mockito.doNothing().when(floorOnly).confirmDatacenterAsyncInstallation(
        any(), any(), any(), anyInt());
    org.junit.jupiter.api.Assertions.assertThrows(IOException.class, () ->
        floorOnly.confirmDatacenterAsyncInstallation(null, null, null, 1, 1));
    floorOnly.confirmDatacenterAsyncInstallation(null, null, null, 1, 0);
    DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(
        Collections.singletonList(temp.resolve("ack-guard")), "BP-controller", "dn-one", 1);
    BPOfferService service = mock(BPOfferService.class);
    DataNode dn = mock(DataNode.class);
    when(dn.getConf()).thenReturn(new HdfsConfiguration());
    var wire = mock(DatanodeProtocolClientSideTranslatorPB.class);
    when(service.getActiveNN()).thenReturn(wire);
    when(service.getDataNode()).thenReturn(dn);
    when(service.getBlockPoolId()).thenReturn("BP-controller");
    when(dn.getDatanodeUuid()).thenReturn("dn-one");
    service.bpRegistration = mock(DatanodeRegistration.class);
    BlockTokenSecretManager master = new BlockTokenSecretManager(100000, 60000,
        0, 2, "BP-controller", null, true);
    BlockTokenSecretManager worker = new BlockTokenSecretManager(100000, 60000,
        "BP-controller", null, true);
    worker.addKeys(master.exportKeys());
    BlockPoolTokenSecretManager pools = new BlockPoolTokenSecretManager();
    pools.addBlockPool("BP-controller", worker);
    when(dn.getBlockPoolTokenSecretManager()).thenReturn(pools);
    when(wire.requestDatacenterAsyncAuthority(any(), any(), anyLong(), anyInt()))
        .thenAnswer(call -> master.generateDatacenterAsyncAuthorityProof("dn-one",
            call.getArgument(1), 7, 13, System.currentTimeMillis() + 30000));
    AtomicLong confirmations = new AtomicLong();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    org.mockito.Mockito.doAnswer(call -> {
      assertEquals(7, guard.getEpoch(), "ACK may only follow durable local floor installation");
      assertEquals(1, (int) call.getArgument(4));
      if (confirmations.incrementAndGet() == 1) {
        throw new IOException("Injected NN installation ACK transport failure");
      }
      entered.countDown();
      boolean finished = false;
      while (!finished) {
        try {
          finished = release.await(5, TimeUnit.SECONDS);
          if (!finished) {
            throw new IOException("Late installation ACK test gate timed out");
          }
        } catch (InterruptedException ignored) {
          // Deliberately emulate a transport returning despite cancellation.
        }
      }
      return null;
    }).when(wire).confirmDatacenterAsyncInstallation(any(), any(), any(), anyInt(), anyInt());
    DatacenterAsyncAuthorityController controller = new DatacenterAsyncAuthorityController(service,
        guard);
    try {
      controller.start();
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertTrue(controller.getFailures() >= 1);
      assertEquals(0, controller.getInstalledEpoch(), "Failed/pending ACK is not readiness");
      controller.requestStop();
      release.countDown();
      GenericTestUtils.waitFor(() -> !controller.isAlive(), 10, 5000);
      assertEquals(0, controller.getInstalledEpoch(), "Late success after stop is not readiness");
    } finally {
      release.countDown();
      controller.close();
    }
  }

  @Test
  public void testDiscoveryHintCannotReplaceFreshQuorumProof() throws Exception {
    DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(
        Collections.singletonList(temp.resolve("hint-guard")), "BP-controller", "dn-one", 3);
    BPOfferService service = mock(BPOfferService.class);
    DataNode dn = mock(DataNode.class);
    when(dn.getConf()).thenReturn(new HdfsConfiguration());
    DatanodeProtocolClientSideTranslatorPB wire =
        mock(DatanodeProtocolClientSideTranslatorPB.class);
    when(service.getActiveNN()).thenReturn(wire);
    when(service.getDataNode()).thenReturn(dn);
    when(service.getBlockPoolId()).thenReturn("BP-controller");
    when(dn.getDatanodeUuid()).thenReturn("dn-one");
    service.bpRegistration = mock(DatanodeRegistration.class);
    AtomicLong hint = new AtomicLong(99);
    AtomicLong writer = new AtomicLong(7);
    when(service.getAsyncAuthorityEpochHint()).thenAnswer(call -> hint.get());
    BlockTokenSecretManager master = new BlockTokenSecretManager(100000, 60000,
        0, 2, "BP-controller", null, true);
    BlockTokenSecretManager worker = new BlockTokenSecretManager(100000, 60000,
        "BP-controller", null, true);
    worker.addKeys(master.exportKeys());
    BlockPoolTokenSecretManager pools = new BlockPoolTokenSecretManager();
    pools.addBlockPool("BP-controller", worker);
    when(dn.getBlockPoolTokenSecretManager()).thenReturn(pools);
    when(wire.requestDatacenterAsyncAuthority(any(), any(), anyLong(), anyInt()))
        .thenAnswer(call -> master.generateDatacenterAsyncAuthorityProof("dn-one",
            call.getArgument(1), writer.get(), 13, System.currentTimeMillis() + 30000));
    try (DatacenterAsyncAuthorityController controller =
        new DatacenterAsyncAuthorityController(service, guard)) {
      controller.start();
      GenericTestUtils.waitFor(() -> controller.getFailures() > 0, 10, 5000);
      assertEquals(3, guard.getEpoch());
      assertEquals(0, controller.getInstalledEpoch());
      assertThrows(IOException.class, () -> guard.acquireMutation(3));
      hint.set(7);
      GenericTestUtils.waitFor(() -> controller.getInstalledEpoch() == 7, 10, 5000);
      try (DatacenterAsyncEpochGuard.Lease current = guard.acquireMutation(7)) {
        current.check();
      }
      long failures = controller.getFailures();
      writer.set(9);
      hint.set(10); // Same proxy,valid signature,but the claimed writer is not confirmed.
      GenericTestUtils.waitFor(() -> controller.getFailures() > failures, 10, 5000);
      assertEquals(7, guard.getEpoch());
      assertThrows(IOException.class, () -> guard.acquireMutation(10));
      writer.set(10);
      GenericTestUtils.waitFor(() -> controller.getInstalledEpoch() == 10, 10, 5000);
      assertEquals(10, guard.getEpoch());
    }
  }

  @Test
  public void testLateValidReplyCannotInstallAfterStopOrChannelChange() throws Exception {
    for (boolean stop : new boolean[]{false, true}) {
      Path root = temp.resolve("guard-" + stop);
      DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(
          Collections.singletonList(root), "BP-controller", "dn-one", 1);
      String nonce = guard.getBootstrapChallenge();
      BPOfferService service = mock(BPOfferService.class);
      DataNode dn = mock(DataNode.class);
      when(dn.getConf()).thenReturn(new HdfsConfiguration());
      DatanodeProtocolClientSideTranslatorPB wire =
          mock(DatanodeProtocolClientSideTranslatorPB.class);
      AtomicReference<DatanodeProtocolClientSideTranslatorPB> active = new AtomicReference<>(wire);
      when(service.getActiveNN()).thenAnswer(call -> active.get());
      when(service.getDataNode()).thenReturn(dn);
      when(service.getBlockPoolId()).thenReturn("BP-controller");
      when(dn.getDatanodeUuid()).thenReturn("dn-one");
      service.bpRegistration = mock(DatanodeRegistration.class);
      BlockTokenSecretManager master = new BlockTokenSecretManager(100000, 60000,
          0, 2, "BP-controller", null, true);
      BlockTokenSecretManager worker = new BlockTokenSecretManager(100000, 60000,
          "BP-controller", null, true);
      worker.addKeys(master.exportKeys());
      BlockPoolTokenSecretManager pools = new BlockPoolTokenSecretManager();
      pools.addBlockPool("BP-controller", worker);
      when(dn.getBlockPoolTokenSecretManager()).thenReturn(pools);
      byte[] valid = master.generateDatacenterAsyncAuthorityProof("dn-one", nonce, 7, 13,
          System.currentTimeMillis() + 30000);
      CountDownLatch entered = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      when(wire.requestDatacenterAsyncAuthority(any(), any(), anyLong(), anyInt()))
          .thenAnswer(call -> {
            entered.countDown();
            // Deliberately model a transport that returns despite interruption.
            boolean released = false;
            while (!released) {
              try {
                released = release.await(5, TimeUnit.SECONDS);
                if (!released) {
                  throw new IOException("Late response test gate timed out");
                }
              } catch (InterruptedException ignored) {
                // requestStop is exercised; native controller must discard the response.
              }
            }
            return valid;
          });
      DatacenterAsyncAuthorityController controller =
          new DatacenterAsyncAuthorityController(service, guard);
      try {
        controller.start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        if (stop) {
          controller.requestStop();
        } else {
          active.set(null);
        }
        release.countDown();
        if (!stop) {
          GenericTestUtils.waitFor(() -> controller.getFailures() > 0, 10, 5000);
          assertEquals(1, guard.getEpoch());
          assertThrows(IOException.class, () -> guard.acquireMutation(1));
        }
        controller.close();
        assertFalse(controller.isAlive());
        assertEquals(1, guard.getEpoch());
        assertEquals(0, controller.getInstalledEpoch());
        assertEquals(nonce, guard.getBootstrapChallenge());
        assertThrows(IOException.class, () -> guard.acquireMutation(1));
        try (DatacenterAsyncEpochGuard reloaded = DatacenterAsyncEpochGuard.open(
            Collections.singletonList(root), "BP-controller", "dn-one")) {
          assertEquals(1, reloaded.getEpoch());
          assertThrows(IOException.class, () -> reloaded.acquireMutation(1));
        }
      } finally {
        release.countDown();
        controller.close();
      }
    }
  }
}
