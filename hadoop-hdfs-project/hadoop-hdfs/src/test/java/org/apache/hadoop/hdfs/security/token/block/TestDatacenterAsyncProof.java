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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Claims;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Purpose;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof.Target;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.VerifiedAsyncProof;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.FakeTimer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real exported block keys, synthetic claims; not a physical DN/fsync proof. */
public class TestDatacenterAsyncProof {
  private static final String POOL = "BP-async-proof";
  private static final String OP = "a066eb52-bc16-4fe8-86c3-6f33c0e93db4";
  private BlockTokenSecretManager master;
  private BlockTokenSecretManager worker;
  private FakeTimer clock;
  private final byte[] contract = new byte[32];
  private final byte[] content = new byte[32];
  private Target target;

  @BeforeEach
  public void setup() throws Exception {
    clock = new FakeTimer(System.currentTimeMillis());
    master = new BlockTokenSecretManager(10000, 1000, 0, 2, POOL, null, true);
    worker = new BlockTokenSecretManager(10000, 1000, POOL, null, true);
    Field field = BlockTokenSecretManager.class.getDeclaredField("timer");
    field.setAccessible(true);
    field.set(master, clock);
    field.set(worker, clock);
    worker.addKeys(master.exportKeys());
    target = new Target("dn-primary-1", "storage-1");
    contract[0] = 11;
    content[0] = 29;
  }

  private ExtendedBlock block(long length) {
    return new ExtendedBlock(POOL, 101, length, 17);
  }

  private Claims grant() throws IOException {
    return DatacenterAsyncProof.writeGrant(41, block(0), 4096, 3, OP, contract,
        Arrays.asList(target, new Target("dn-primary-2", "storage-2")), false);
  }

  private Claims receipt(boolean synced) throws IOException {
    return DatacenterAsyncProof.finalizedReceipt(41, block(512), 3, OP, contract,
        content, target, synced);
  }

  private byte[] grantBytes() throws IOException {
    return master.generateDatacenterAsyncProof(grant(), clock.now() + 5000);
  }

  @Test
  public void testReclamationHasSeparateAuthorityAndIssuerBoundReceipt() throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), java.util.UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(512), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var command = new DatacenterAsyncRetirementCommand(new DatacenterAsyncRetirementInspection(
        intent, content, java.util.UUID.randomUUID().toString()), contract, 2, content);
    byte[] parent = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementReclaimGrant(command), clock.now() + 5000);
    var grant = worker.verifyDatacenterAsyncProof(parent, Purpose.RETIREMENT_RECLAIM_GRANT);
    grant.requireRetirementReclamation(command);
    assertFalse(grant.getClaims().getPurpose().isWriteGrant());
    assertFalse(grant.getClaims().getPurpose().isRepairGrant());
    assertFalse(grant.getClaims().getPurpose().isDeliveryGrant());
    assertThrows(IOException.class, () -> grant.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> grant.requireRetirementStatus(command));
    byte[] signed = worker.generateDatacenterAsyncReclaimedReceipt(
        DatacenterAsyncProof.retirementReclaimedReceipt(command), grant, clock.now() + 5000);
    var receipt = master.verifyDatacenterAsyncProof(signed, Purpose.RETIREMENT_RECLAIMED_RECEIPT);
    receipt.requireRetirementReclamation(command);
    assertTrue(receipt.getExpiresAt() <= grant.getExpiresAt());
    assertEquals(DatacenterAsyncProof.fromBytes(parent).getKeyId(),
        DatacenterAsyncProof.fromBytes(signed).getKeyId());
    assertThrows(IOException.class, () -> receipt.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(signed,
        Purpose.RETIREMENT_QUARANTINED_RECEIPT));
    var wrong = new DatacenterAsyncRetirementCommand(command.getTarget(), contract, 3, content);
    assertThrows(IOException.class, () -> grant.requireRetirementReclamation(wrong));
    assertThrows(IOException.class, () -> receipt.requireRetirementReclamation(wrong));
    for (var claims : java.util.List.of(DatacenterAsyncProof.retirementCancelGrant(command),
        DatacenterAsyncProof.retirementQuarantineGrant(command),
        DatacenterAsyncProof.retirementStatusGrant(command),
        DatacenterAsyncProof.retirementInspectionGrant(command.getTarget()))) {
      var other = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(claims,
          clock.now() + 5000), claims.getPurpose());
      assertThrows(IOException.class, () -> other.requireRetirementReclamation(command));
      assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReclaimedReceipt(
          DatacenterAsyncProof.retirementReclaimedReceipt(command), other, clock.now() + 5000));
    }
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
        DatacenterAsyncProof.retirementQuarantinedReceipt(command), grant, clock.now() + 5000));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReclaimedReceipt(
        DatacenterAsyncProof.retirementReclaimedReceipt(wrong), grant, clock.now() + 5000));
    byte[] forged = parent.clone();
    forged[forged.length - 1] ^= 1;
    assertThrows(IOException.class,
        () -> worker.verifyDatacenterAsyncProof(forged, Purpose.RETIREMENT_RECLAIM_GRANT));
    clock.advance(2000);
    assertThrows(IOException.class, () -> grant.requireRetirementReclamation(command));
    assertThrows(IOException.class, () -> receipt.requireRetirementReclamation(command));
  }

  @Test
  public void testCancellationHasSeparateAuthorityAndBoundDurableDenialReceipt() throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), java.util.UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(512), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var command = new DatacenterAsyncRetirementCommand(new DatacenterAsyncRetirementInspection(
        intent, content, java.util.UUID.randomUUID().toString()), contract, 2, content);
    byte[] parent = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementCancelGrant(command), clock.now() + 5000);
    var grant = worker.verifyDatacenterAsyncProof(parent, Purpose.RETIREMENT_CANCEL_GRANT);
    grant.requireRetirementCancellation(command);
    assertFalse(grant.getClaims().getPurpose().isWriteGrant());
    assertFalse(grant.getClaims().getPurpose().isRepairGrant());
    assertFalse(grant.getClaims().getPurpose().isDeliveryGrant());
    assertThrows(IOException.class, () -> grant.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> grant.requireRetirementStatus(command));
    byte[] signed = worker.generateDatacenterAsyncCancelledReceipt(
        DatacenterAsyncProof.retirementCancelledReceipt(command), grant, clock.now() + 5000);
    var receipt = master.verifyDatacenterAsyncProof(signed, Purpose.RETIREMENT_CANCELLED_RECEIPT);
    receipt.requireRetirementCancellation(command);
    assertTrue(receipt.getExpiresAt() <= grant.getExpiresAt());
    assertEquals(DatacenterAsyncProof.fromBytes(parent).getKeyId(),
        DatacenterAsyncProof.fromBytes(signed).getKeyId());
    assertThrows(IOException.class, () -> receipt.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(signed,
        Purpose.RETIREMENT_QUARANTINED_RECEIPT));
    var wrong = new DatacenterAsyncRetirementCommand(command.getTarget(), contract, 3, content);
    assertThrows(IOException.class, () -> grant.requireRetirementCancellation(wrong));
    assertThrows(IOException.class, () -> receipt.requireRetirementCancellation(wrong));
    for (var claims : java.util.List.of(DatacenterAsyncProof.retirementQuarantineGrant(command),
        DatacenterAsyncProof.retirementStatusGrant(command),
        DatacenterAsyncProof.retirementInspectionGrant(command.getTarget()))) {
      var other = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(claims,
          clock.now() + 5000), claims.getPurpose());
      assertThrows(IOException.class, () -> other.requireRetirementCancellation(command));
      assertThrows(IOException.class, () -> worker.generateDatacenterAsyncCancelledReceipt(
          DatacenterAsyncProof.retirementCancelledReceipt(command), other, clock.now() + 5000));
    }
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
        DatacenterAsyncProof.retirementQuarantinedReceipt(command), grant, clock.now() + 5000));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncCancelledReceipt(
        DatacenterAsyncProof.retirementCancelledReceipt(wrong), grant, clock.now() + 5000));
    byte[] forged = parent.clone();
    forged[forged.length - 1] ^= 1;
    assertThrows(IOException.class,
        () -> worker.verifyDatacenterAsyncProof(forged, Purpose.RETIREMENT_CANCEL_GRANT));
    clock.advance(2000);
    assertThrows(IOException.class, () -> grant.requireRetirementCancellation(command));
    assertThrows(IOException.class, () -> receipt.requireRetirementCancellation(command));
  }

  @Test
  public void testReadOnlyRetirementStatusCannotBecomeMutationOrDurability() throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), java.util.UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(512), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var command = new DatacenterAsyncRetirementCommand(new DatacenterAsyncRetirementInspection(
        intent, content, java.util.UUID.randomUUID().toString()), contract, 2, content);
    var query = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementStatusGrant(command), clock.now() + 5000),
        Purpose.RETIREMENT_STATUS_GRANT);
    query.requireRetirementStatus(command);
    assertFalse(query.getClaims().getSync());
    assertFalse(query.getClaims().getPurpose().isWriteGrant());
    assertFalse(query.getClaims().getPurpose().isDeliveryGrant());
    assertThrows(IOException.class, () -> query.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
        DatacenterAsyncProof.retirementQuarantinedReceipt(command), query, clock.now() + 5000));
    var execution = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementQuarantineGrant(command), clock.now() + 5000),
        Purpose.RETIREMENT_QUARANTINE_GRANT);
    assertThrows(IOException.class, () -> execution.requireRetirementStatus(command));
    for (var phase : DatacenterAsyncRetirementStatus.Phase.values()) {
      boolean published = phase == DatacenterAsyncRetirementStatus.Phase.PUBLISHED;
      var status = new DatacenterAsyncRetirementStatus(command, phase, published,
          published ? new byte[32] : contract);
      byte[] receipt = worker.generateDatacenterAsyncRetirementStatusReceipt(
          DatacenterAsyncProof.retirementStatusReceipt(status), query, clock.now() + 5000);
      var verified = master.verifyDatacenterAsyncProof(receipt, Purpose.RETIREMENT_STATUS_RECEIPT);
      verified.requireRetirementStatusResult(status);
      assertFalse(verified.getClaims().getSync());
      assertTrue(verified.getExpiresAt() <= query.getExpiresAt());
      assertThrows(IOException.class, () -> verified.requireRetirementCommand(command));
      var changed = new DatacenterAsyncRetirementStatus(command,
          published ? DatacenterAsyncRetirementStatus.Phase.PREPARED
              : DatacenterAsyncRetirementStatus.Phase.PUBLISHED,
          true, new byte[32]);
      assertThrows(IOException.class, () -> verified.requireRetirementStatusResult(changed));
      assertThrows(IOException.class, () -> worker.generateDatacenterAsyncRetirementStatusReceipt(
          DatacenterAsyncProof.retirementStatusReceipt(status), execution, clock.now() + 5000));
      var response = new DatacenterAsyncRetirementStatus.Response(status, receipt);
      assertArrayEquals(response.toBytes(), DatacenterAsyncRetirementStatus.Response
          .fromBytes(response.toBytes()).toBytes());
      response.getReceipt()[0] ^= 1;
      status.getFirstAuthorizationDigest()[0] ^= 1;
      assertArrayEquals(receipt, response.getReceipt());
      assertArrayEquals(published ? new byte[32] : contract, status.getFirstAuthorizationDigest());
      assertThrows(IOException.class, () -> DatacenterAsyncRetirementStatus.fromBytes(
          Arrays.copyOf(status.toBytes(), status.toBytes().length + 1)));
      assertThrows(IOException.class, () -> DatacenterAsyncRetirementStatus.Response.fromBytes(
          Arrays.copyOf(response.toBytes(), response.toBytes().length - 1)));
    }
    assertThrows(IOException.class, () -> new DatacenterAsyncRetirementStatus(command,
        DatacenterAsyncRetirementStatus.Phase.QUARANTINED, true, contract));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementStatus.Response.fromBytes(
        new byte[DatacenterAsyncRetirementStatus.MAX_RESPONSE_BYTES + 1]));
    clock.advance(2000);
    assertThrows(IOException.class, () -> query.requireRetirementStatus(command));
  }

  @Test
  public void testRetirementQuarantineBindsAuthorizationRevisionAndExactIncarnation()
      throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), java.util.UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(512), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var inspection = new DatacenterAsyncRetirementInspection(intent, content,
        java.util.UUID.randomUUID().toString());
    byte[] fingerprint = new byte[32];
    fingerprint[0] = 73;
    var command = new DatacenterAsyncRetirementCommand(inspection, contract, 2, fingerprint);
    byte[] encoded = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementQuarantineGrant(command), clock.now() + 5000);
    var grant = worker.verifyDatacenterAsyncProof(encoded, Purpose.RETIREMENT_QUARANTINE_GRANT);
    grant.requireRetirementCommand(command);
    assertFalse(grant.getClaims().getPurpose().isWriteGrant());
    assertFalse(grant.getClaims().getPurpose().isRepairGrant());
    assertFalse(grant.getClaims().getPurpose().isDeliveryGrant());
    assertFalse(grant.getClaims().getPurpose().isSourceInspectionGrant());
    assertThrows(IOException.class, () -> grant.requireRetirementInspection(inspection));
    assertThrows(IOException.class, () -> grant.requirePacketWriter(intent,
        member.getDatanodeUuid(), member.getStorageId(), member.getBootId()));
    var read = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.retirementInspectionGrant(inspection), clock.now() + 5000),
        Purpose.RETIREMENT_INSPECTION_GRANT);
    assertThrows(IOException.class, () -> read.requireRetirementCommand(command));
    var receipt = DatacenterAsyncProof.retirementQuarantinedReceipt(command);
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
        receipt, read, clock.now() + 5000));
    // Synthetic completion claim only; this crypto test does NOT move physical files.
    byte[] signed = worker.generateDatacenterAsyncQuarantinedReceipt(receipt, grant,
        clock.now() + 5000);
    var verified = master.verifyDatacenterAsyncProof(signed,
        Purpose.RETIREMENT_QUARANTINED_RECEIPT);
    verified.requireRetirementCommand(command);
    assertTrue(verified.getExpiresAt() <= grant.getExpiresAt());
    assertEquals(DatacenterAsyncProof.fromBytes(encoded).getKeyId(),
        DatacenterAsyncProof.fromBytes(signed).getKeyId());
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(signed,
        Purpose.RETIREMENT_STATE_RECEIPT));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncRetirementReceipt(
        DatacenterAsyncProof.retirementStateReceipt(inspection, fingerprint), grant,
        clock.now() + 5000));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReceipt(
        receipt(true), grant, clock.now() + 5000));
    byte[] changed = fingerprint.clone();
    changed[0] ^= 1;
    var variants = Arrays.asList(
        new DatacenterAsyncRetirementCommand(inspection, content, 2, fingerprint),
        new DatacenterAsyncRetirementCommand(inspection, contract, 3, fingerprint),
        new DatacenterAsyncRetirementCommand(inspection, contract, 2, changed),
        new DatacenterAsyncRetirementCommand(new DatacenterAsyncRetirementInspection(intent,
            content, java.util.UUID.randomUUID().toString()), contract, 2, fingerprint));
    for (var another : variants) {
      assertThrows(IOException.class, () -> grant.requireRetirementCommand(another));
      assertThrows(IOException.class, () -> verified.requireRetirementCommand(another));
      assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
          DatacenterAsyncProof.retirementQuarantinedReceipt(another), grant, clock.now() + 5000));
    }
    var request = new DatacenterAsyncRetirementCommand.Request(command, encoded);
    assertArrayEquals(request.toBytes(), DatacenterAsyncRetirementCommand.Request
        .fromBytes(request.toBytes()).toBytes());
    request.getGrant()[0] ^= 1;
    command.getTargetFingerprint()[0] ^= 1;
    command.getAuthorizationDigest()[0] ^= 1;
    assertArrayEquals(encoded, request.getGrant());
    assertArrayEquals(fingerprint, command.getTargetFingerprint());
    assertArrayEquals(contract, command.getAuthorizationDigest());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCommand.fromBytes(
        Arrays.copyOf(command.toBytes(), command.toBytes().length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCommand.Request.fromBytes(
        Arrays.copyOf(request.toBytes(), request.toBytes().length - 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementCommand.Request.fromBytes(
        new byte[DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES + 1]));
    clock.advance(2000);
    assertThrows(IOException.class, () -> verified.requireRetirementCommand(command));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncQuarantinedReceipt(
        receipt, grant, clock.now() + 5000));
  }

  @Test
  public void testRetirementInspectionHasSeparateBoundReadOnlyAuthority() throws Exception {
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), java.util.UUID.randomUUID().toString(), "/r1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(512), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        org.apache.hadoop.util.DataChecksum.newDataChecksum(
            org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    var inspection = new DatacenterAsyncRetirementInspection(intent, content,
        java.util.UUID.randomUUID().toString());
    var claims = DatacenterAsyncProof.retirementInspectionGrant(inspection);
    byte[] encoded = master.generateDatacenterAsyncProof(claims, clock.now() + 5000);
    var grant = worker.verifyDatacenterAsyncProof(encoded, Purpose.RETIREMENT_INSPECTION_GRANT);
    grant.requireRetirementInspection(inspection);
    assertFalse(claims.getPurpose().isWriteGrant());
    assertFalse(claims.getPurpose().isRepairGrant());
    assertFalse(claims.getPurpose().isDeliveryGrant());
    assertFalse(claims.getPurpose().isSourceInspectionGrant());
    assertThrows(IOException.class, () -> grant.requirePacketWriter(intent,
        member.getDatanodeUuid(), member.getStorageId(), member.getBootId()));
    byte[] fingerprint = new byte[32];
    fingerprint[0] = 73;
    var receiptClaims = DatacenterAsyncProof.retirementStateReceipt(inspection, fingerprint);
    byte[] receipt = worker.generateDatacenterAsyncRetirementReceipt(receiptClaims, grant,
        clock.now() + 5000);
    var verified = master.verifyDatacenterAsyncProof(receipt, Purpose.RETIREMENT_STATE_RECEIPT);
    verified.requireRetirementInspection(inspection);
    assertArrayEquals(fingerprint, verified.getClaims().getContentDigest());
    assertThrows(IOException.class,
        () -> master.verifyDatacenterAsyncProof(receipt, Purpose.BOUND_FINALIZED_RECEIPT));
    var another = new DatacenterAsyncRetirementInspection(intent, content,
        java.util.UUID.randomUUID().toString());
    assertThrows(IOException.class, () -> verified.requireRetirementInspection(another));
    var wrongContent = content.clone();
    wrongContent[0] ^= 1;
    assertThrows(IOException.class, () -> grant.requireRetirementInspection(
        new DatacenterAsyncRetirementInspection(intent, wrongContent,
            inspection.getObservation())));
    var request = new DatacenterAsyncRetirementInspection.Request(inspection, encoded);
    assertArrayEquals(request.toBytes(), DatacenterAsyncRetirementInspection.Request
        .fromBytes(request.toBytes()).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncRetirementInspection.Request.fromBytes(
        Arrays.copyOf(request.toBytes(), request.toBytes().length + 1)));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncPrefixReceipt(
        receiptClaims, grant, clock.now() + 5000));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncDeliveryReceipt(
        receiptClaims, grant, clock.now() + 5000));
    var damaged = receipt.clone();
    damaged[damaged.length - 1] ^= 1;
    assertThrows(IOException.class,
        () -> master.verifyDatacenterAsyncProof(damaged, Purpose.RETIREMENT_STATE_RECEIPT));
    clock.advance(1001);
    assertThrows(IOException.class, () -> verified.requireRetirementInspection(inspection));
  }

  @Test
  public void testBootBoundWriterCannotReplayAcrossBootAttemptOrReceiptPurpose() throws Exception {
    String boot = java.util.UUID.randomUUID().toString();
    String attempt = java.util.UUID.randomUUID().toString();
    var member = new DatacenterAsyncPipelineIntent.Member(target.getDatanodeUuid(),
        target.getStorageId(), boot, "/rack1", "dc1");
    var intent = DatacenterAsyncPipelineIntent.create(41, block(4096), 3, OP, attempt,
        contract, 3, Collections.singletonList(member), org.apache.hadoop.util.DataChecksum
            .newDataChecksum(org.apache.hadoop.util.DataChecksum.Type.CRC32C, 512));
    byte[] encoded = master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.writeAttemptGrant(intent, true), clock.now() + 1000);
    var verified = worker.verifyDatacenterAsyncProof(encoded, Purpose.BOUND_WRITE_GRANT);
    verified.requirePacketWriter(intent, target.getDatanodeUuid(), target.getStorageId(), boot);
    assertThrows(IOException.class, () -> verified.requirePacketWriter(intent,
        target.getDatanodeUuid(), target.getStorageId(), java.util.UUID.randomUUID().toString()));
    var retry = DatacenterAsyncPipelineIntent.create(41, block(4096), 3, OP,
        java.util.UUID.randomUUID().toString(), contract, 3, Collections.singletonList(member),
        intent.getChecksum());
    assertThrows(IOException.class, () -> verified.requirePipelineIntent(retry));
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(encoded,
        Purpose.LOCAL_WRITE_GRANT));
    var legacy = worker.verifyDatacenterAsyncProof(grantBytes(), Purpose.LOCAL_WRITE_GRANT);
    assertThrows(IOException.class, () -> legacy.requirePacketWriter(intent,
        target.getDatanodeUuid(), target.getStorageId(), boot));
    for (int offset = 0; offset < encoded.length; offset++) {
      byte[] tampered = encoded.clone();
      tampered[offset] ^= 1;
      assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(tampered,
          Purpose.BOUND_WRITE_GRANT));
    }
    String observed = java.util.UUID.randomUUID().toString();
    Target observation = new Target(target.getDatanodeUuid(), target.getStorageId(), observed);
    Claims prefix = DatacenterAsyncProof.boundPrefixReceipt(intent, block(513), 3,
        content, observation, true);
    byte[] receipt = worker.generateDatacenterAsyncPrefixReceipt(prefix, verified,
        clock.now() + 1000);
    var checked = master.verifyDatacenterAsyncProof(receipt, Purpose.BOUND_PREFIX_RECEIPT);
    checked.requirePipelineIntent(intent);
    checked.requireObservationNonce(observed);
    assertThrows(IOException.class, () -> checked.requireObservationNonce(
        java.util.UUID.randomUUID().toString()));
    checked.requireScope(41, block(513), 3, OP, contract, target, true);
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(receipt,
        Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT));
    assertThrows(IOException.class, () -> checked.requirePacketWriter(intent,
        target.getDatanodeUuid(), target.getStorageId(), boot));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncPrefixReceipt(
        DatacenterAsyncProof.confirmedPrefixReceipt(41, block(513), 3, OP, contract,
            content, target, true), verified, clock.now() + 1000));
    var repair = worker.verifyDatacenterAsyncProof(master.generateDatacenterAsyncProof(
        DatacenterAsyncProof.boundRepairGrant(intent, 4, true), clock.now() + 1000),
        Purpose.BOUND_REPAIR_GRANT);
    repair.requirePipelineIntent(intent); // Historical intent/source under a new authority.
    assertThrows(IOException.class, () -> repair.requirePacketWriter(intent,
        target.getDatanodeUuid(), target.getStorageId(), boot));
    var repaired = DatacenterAsyncProof.prefixReceiptForGrant(repair.getClaims(), block(513),
        content, observation, true);
    var repairReceipt = master.verifyDatacenterAsyncProof(worker
        .generateDatacenterAsyncPrefixReceipt(
        repaired, repair, clock.now() + 1000), Purpose.BOUND_PREFIX_RECEIPT);
    repairReceipt.requirePipelineIntent(intent);
    repairReceipt.requireScope(41, block(513), 4, OP, contract, target, true);
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReceipt(
        DatacenterAsyncProof.boundFinalizedReceipt(intent, block(513), content, observation, true),
        repair, clock.now() + 1000));
    clock.advance(1001);
    assertThrows(IOException.class, () -> verified.requirePacketWriter(intent,
        target.getDatanodeUuid(), target.getStorageId(), boot));
  }

  @Test
  public void testRepairCapabilityAndPrefixReceiptAreNotWriterOrFinalized() throws Exception {
    Claims repair = DatacenterAsyncProof.prefixRepairGrant(41, block(513), 4096, 3,
        OP, contract, Collections.singletonList(target), true);
    byte[] encoded = master.generateDatacenterAsyncProof(repair, clock.now() + 1000);
    VerifiedAsyncProof verified = worker.verifyDatacenterAsyncProof(encoded,
        Purpose.LOCAL_PREFIX_REPAIR_GRANT);
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(encoded,
        Purpose.LOCAL_WRITE_GRANT));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncProof(repair,
        clock.now() + 1000));
    Claims prefix = DatacenterAsyncProof.confirmedPrefixReceipt(41, block(513), 3,
        OP, contract, content, target, true);
    byte[] receipt = worker.generateDatacenterAsyncPrefixReceipt(prefix, verified,
        clock.now() + 1000);
    VerifiedAsyncProof checked = master.verifyDatacenterAsyncProof(receipt,
        Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT);
    checked.requireScope(41, block(513), 3, OP, contract, target, true);
    assertThrows(IOException.class, () -> checked.requireScope(41, block(512), 3, OP,
        contract, target, true));
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(receipt,
        Purpose.LOCAL_FINALIZED_RECEIPT));
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReceipt(receipt(true),
        verified, clock.now() + 1000));
    Claims weak = DatacenterAsyncProof.confirmedPrefixReceipt(41, block(513), 3,
        OP, contract, content, target, false);
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncPrefixReceipt(weak,
        verified, clock.now() + 1000));
    assertThrows(IOException.class, () -> DatacenterAsyncProof.prefixRepairGrant(41,
        block(-1), 4096, 3, OP, contract, Collections.singletonList(target), false));
  }

  @Test
  public void testGrantReceiptScopeAndLegacyFence() throws Exception {
    byte[] grant = grantBytes();
    VerifiedAsyncProof verified =
        worker.verifyDatacenterAsyncProof(grant, Purpose.LOCAL_WRITE_GRANT);
    verified.requireScope(41, block(4096), 3, OP, contract, target, false);
    verified.requireScope(41, block(0), 3, OP, contract, target, false);
    assertEquals(clock.now() + 1000, verified.getExpiresAt());
    assertNull(verified.getClaims().getContentDigest());
    byte[] receipt = worker.generateDatacenterAsyncProof(receipt(true), clock.now() + 200);
    VerifiedAsyncProof sealed = master.verifyDatacenterAsyncProof(receipt,
        Purpose.LOCAL_FINALIZED_RECEIPT);
    sealed.requireScope(41, block(512), 3, OP, contract, target, true);
    assertArrayEquals(content, sealed.getClaims().getContentDigest());
    assertEquals(1, sealed.getClaims().getTargets().size());
    for (byte[] encoded : Arrays.asList(grant, receipt)) {
      BlockTokenIdentifier legacy = new BlockTokenIdentifier();
      legacy.readFieldsLegacy(new DataInputStream(new ByteArrayInputStream(encoded)));
      assertEquals(0, legacy.getExpiryDate());
      assertTrue(legacy.getAccessModes().isEmpty());
      for (BlockTokenIdentifier.AccessMode mode : BlockTokenIdentifier.AccessMode.values()) {
        assertThrows(IOException.class, () -> worker.checkAccess(legacy, null, block(512), mode));
      }
    }
    assertThrows(IOException.class, () -> verified.requireScope(42, block(512), 3,
        OP, contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41, block(4097), 3,
        OP, contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41,
        new ExtendedBlock(POOL, 101, 512, 18), 3, OP, contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41,
        new ExtendedBlock(POOL, 102, 512, 17), 3, OP, contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41, block(512), 4,
        OP, contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41, block(512), 3,
        "different-operation", contract, target, false));
    assertThrows(IOException.class, () -> verified.requireScope(41, block(512), 3,
        OP, new byte[32], target, false));
    assertThrows(IOException.class, () -> sealed.requireScope(41, block(511), 3,
        OP, contract, target, true));
    assertThrows(IOException.class, () -> sealed.requireScope(41, block(512), 3,
        OP, contract, new Target("dn-primary-2", "storage-2"), true));
    assertThrows(IOException.class, () -> sealed.requireScope(41, block(512), 3,
        OP, contract, new Target("dn-primary-1", "different-volume"), true));
    VerifiedAsyncProof visible = master.verifyDatacenterAsyncProof(
        worker.generateDatacenterAsyncProof(receipt(false), clock.now() + 200),
        Purpose.LOCAL_FINALIZED_RECEIPT);
    visible.requireScope(41, block(512), 3, OP, contract, target, false);
    assertThrows(IOException.class, () -> visible.requireScope(41, block(512), 3,
        OP, contract, target, true));
  }

  @Test
  public void testEveryByteTamperAndPurposeRefusal() throws Exception {
    byte[] valid = worker.generateDatacenterAsyncProof(receipt(true), clock.now() + 500);
    for (int i = 0; i < valid.length; i++) {
      byte[] changed = valid.clone();
      changed[i] ^= 1;
      assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(changed,
          Purpose.LOCAL_FINALIZED_RECEIPT), "Tampered byte " + i);
    }
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(valid,
        Purpose.LOCAL_WRITE_GRANT));
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(grantBytes(),
        Purpose.LOCAL_FINALIZED_RECEIPT));
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(valid, null));
    BlockTokenSecretManager foreign = new BlockTokenSecretManager(10000, 1000,
        "BP-other", null, true);
    foreign.addKeys(master.exportKeys());
    assertThrows(IOException.class, () -> foreign.verifyDatacenterAsyncProof(valid,
        Purpose.LOCAL_FINALIZED_RECEIPT));
  }

  @Test
  public void testBoundedAndDefensiveCodec() throws Exception {
    List<Target> peers = new ArrayList<>(Collections.singletonList(target));
    ExtendedBlock allocated = block(0);
    Claims grant = DatacenterAsyncProof.writeGrant(41, allocated, 4096, 3, OP,
        contract, peers, false);
    allocated.setGenerationStamp(999);
    peers.clear();
    contract[0] = 99;
    assertEquals(17, grant.getBlock().getGenerationStamp());
    assertEquals(1, grant.getTargets().size());
    assertEquals(11, grant.getContractDigest()[0]);
    byte[] copy = grant.getContractDigest();
    copy[0] = 77;
    grant.getBlock().setNumBytes(3);
    assertEquals(11, grant.getContractDigest()[0]);
    assertEquals(4096, grant.getBlock().getNumBytes());
    assertThrows(UnsupportedOperationException.class, () -> grant.getTargets().clear());
    byte[] encoded = master.generateDatacenterAsyncProof(grant, clock.now() + 500);
    assertArrayEquals(encoded, DatacenterAsyncProof.fromBytes(encoded).toBytes());
    assertThrows(IOException.class, () -> DatacenterAsyncProof.fromBytes(new byte[0]));
    assertThrows(IOException.class,
        () -> DatacenterAsyncProof.fromBytes(new byte[DatacenterAsyncProof.MAX_BYTES + 1]));
    assertThrows(IOException.class,
        () -> DatacenterAsyncProof.fromBytes(Arrays.copyOf(encoded, encoded.length - 1)));
    assertThrows(IOException.class,
        () -> DatacenterAsyncProof.fromBytes(Arrays.copyOf(encoded, encoded.length + 1)));
    assertThrows(IOException.class, () -> DatacenterAsyncProof.writeGrant(41, block(0),
        4096, 3, OP, contract,
        Arrays.asList(target, new Target("dn-primary-1", "volume-2")), false));
    assertThrows(IOException.class, () -> new Target("bad-" + (char) 0xd800, "storage"));
    List<Target> oversized = new ArrayList<>();
    for (int i = 0; i < DatacenterAsyncProof.MAX_TARGETS; i++) {
      oversized.add(new Target("x".repeat(240) + i, "y".repeat(240)));
    }
    Claims huge = DatacenterAsyncProof.writeGrant(41, block(0), 4096, 3, OP, contract,
        oversized, false);
    assertThrows(IOException.class,
        () -> master.generateDatacenterAsyncProof(huge, clock.now() + 500));
    oversized.add(target);
    assertThrows(IOException.class, () -> DatacenterAsyncProof.writeGrant(41, block(0),
        4096, 3, OP, contract, oversized, false));
  }

  @Test
  public void testLifetimeRotationUnknownKeysAndSignerRoles() throws Exception {
    assertThrows(IOException.class,
        () -> worker.generateDatacenterAsyncProof(grant(), clock.now() + 500));
    assertThrows(IOException.class,
        () -> master.generateDatacenterAsyncProof(receipt(true), clock.now() + 500));
    assertThrows(IOException.class,
        () -> master.generateDatacenterAsyncProof(grant(), clock.now()));
    byte[] first = grantBytes();
    VerifiedAsyncProof cached = worker.verifyDatacenterAsyncProof(first, Purpose.LOCAL_WRITE_GRANT);
    master.updateKeys();
    worker.addKeys(master.exportKeys());
    worker.verifyDatacenterAsyncProof(first, Purpose.LOCAL_WRITE_GRANT);
    byte[] rotated = grantBytes();
    assertFalse(DatacenterAsyncProof.fromBytes(first).getKeyId()
        == DatacenterAsyncProof.fromBytes(rotated).getKeyId());
    worker.verifyDatacenterAsyncProof(rotated, Purpose.LOCAL_WRITE_GRANT);
    BlockTokenSecretManager unregistered =
        new BlockTokenSecretManager(10000, 1000, POOL, null, true);
    assertThrows(IOException.class, () -> unregistered.verifyDatacenterAsyncProof(first,
        Purpose.LOCAL_WRITE_GRANT));
    assertThrows(IOException.class,
        () -> unregistered.generateDatacenterAsyncProof(receipt(true), clock.now() + 500));
    clock.advance(-1);
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(first,
        Purpose.LOCAL_WRITE_GRANT));
    clock.advance(1001);
    assertThrows(IOException.class, () -> worker.verifyDatacenterAsyncProof(first,
        Purpose.LOCAL_WRITE_GRANT));
    assertThrows(IOException.class, () -> cached.requireScope(41, block(512), 3,
        OP, contract, target, false));
  }

  @Test
  public void testReceiptUsesVerifiedGrantIssuerAcrossHaKeySets() throws Exception {
    BlockTokenSecretManager otherNn = new BlockTokenSecretManager(10000, 1000,
        1, 2, POOL, null, true);
    worker.addKeys(otherNn.exportKeys()); // Worker current key now belongs to the other NN.
    byte[] incidental = worker.generateDatacenterAsyncProof(receipt(true), clock.now() + 500);
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(incidental,
        Purpose.LOCAL_FINALIZED_RECEIPT));
    byte[] issuedGrant = grantBytes();
    VerifiedAsyncProof write = worker.verifyDatacenterAsyncProof(issuedGrant,
        Purpose.LOCAL_WRITE_GRANT);
    byte[] bound = worker.generateDatacenterAsyncReceipt(receipt(true), write, clock.now() + 500);
    master.verifyDatacenterAsyncProof(bound, Purpose.LOCAL_FINALIZED_RECEIPT)
        .requireScope(41, block(512), 3, OP, contract, target, true);
    assertEquals(DatacenterAsyncProof.fromBytes(issuedGrant).getKeyId(),
        DatacenterAsyncProof.fromBytes(bound).getKeyId());
    Claims wrongOwner = DatacenterAsyncProof.finalizedReceipt(42, block(512), 3, OP,
        contract, content, target, true);
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReceipt(wrongOwner,
        write, clock.now() + 500));
    Claims mustSync = DatacenterAsyncProof.writeGrant(41, block(0), 4096, 3, OP,
        contract, Collections.singletonList(target), true);
    VerifiedAsyncProof syncGrant = worker.verifyDatacenterAsyncProof(
        master.generateDatacenterAsyncProof(mustSync, clock.now() + 500),
        Purpose.LOCAL_WRITE_GRANT);
    assertThrows(IOException.class, () -> worker.generateDatacenterAsyncReceipt(receipt(false),
        syncGrant, clock.now() + 500));
  }

  @Test
  public void testClientBlockTokenPasswordCannotForgeReceipt() throws Exception {
    Claims receipt = receipt(true);
    byte[] valid = worker.generateDatacenterAsyncProof(receipt, clock.now() + 500);
    DatacenterAsyncProof parsed = DatacenterAsyncProof.fromBytes(valid);
    Token<BlockTokenIdentifier> client = master.generateToken("writer", block(512),
        EnumSet.of(BlockTokenIdentifier.AccessMode.WRITE), null, null);
    DatacenterAsyncProof unsigned = new DatacenterAsyncProof(receipt, parsed.getKeyId(),
        parsed.getIssuedAt(), parsed.getExpiresAt(), null);
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(client.getPassword(), "HmacSHA256"));
    DatacenterAsyncProof forged = new DatacenterAsyncProof(receipt, parsed.getKeyId(),
        parsed.getIssuedAt(), parsed.getExpiresAt(), mac.doFinal(unsigned.signingBytes()));
    assertThrows(IOException.class, () -> master.verifyDatacenterAsyncProof(forged.toBytes(),
        Purpose.LOCAL_FINALIZED_RECEIPT));
    worker.checkAccess(client, "writer", block(512), BlockTokenIdentifier.AccessMode.WRITE,
        null, null); // Native client credential still works for its original purpose.
  }
}
