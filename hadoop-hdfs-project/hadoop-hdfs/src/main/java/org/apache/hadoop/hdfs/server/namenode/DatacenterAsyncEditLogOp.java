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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterRecovery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterSuccessor;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterTarget;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterBarrier;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAuthorization;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementRecovery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementFinish;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementReclaimed;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbortIntent;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncRetirementAbort;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBlockRecord;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixDelivery;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncPrefixRecord;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncDeliveryAttempt;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.util.XMLUtils;
import org.apache.hadoop.hdfs.util.XMLUtils.InvalidXmlException;
import org.apache.hadoop.hdfs.util.XMLUtils.Stanza;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

/** Bounded native edits/image event. A proposal is not a signed DN receipt. */
public final class DatacenterAsyncEditLogOp extends FSEditLogOp {
  private static volatile Runnable beforeWriteForTests = () -> { };

  static void beforeNativeWrite() {
    beforeWriteForTests.run();
  }

  @org.apache.hadoop.classification.VisibleForTesting
  static Runnable setBeforeNativeWriteForTests(Runnable hook) {
    Runnable previous = beforeWriteForTests;
    beforeWriteForTests = java.util.Objects.requireNonNull(hook);
    return previous;
  }

  enum Kind {
    RESERVE, RECORD, DISCARD, PREFIX, PREPARE_DELIVERY, REBASE_DELIVERY, PREFIX_DELIVERY,
    PREPARE_RETIREMENT, AUTHORIZE_RETIREMENT, REAUTHORIZE_RETIREMENT,
    AUTHORIZE_RETIREMENT_RECOVERY, REAUTHORIZE_RETIREMENT_RECOVERY, FINISH_RETIREMENT,
    PREPARE_RETIREMENT_ABORT, REBASE_RETIREMENT_ABORT, ABORT_RETIREMENT, RECLAIMED_RETIREMENT,
    PREPARE_WRITER_RECOVERY, RECORD_WRITER_BARRIER, PREPARE_WRITER_SUCCESSOR,
    AUTHORIZE_WRITER_TARGET, REAUTHORIZE_WRITER_TARGET, RECORD_WRITER_ADOPTION_OUTCOME,
    ACTIVATE_WRITER_SUCCESSOR, RECORD_WRITER_READY, SEAL_WRITER_SUCCESSOR,
    DISCARD_UNAUTHORIZED_RETIREMENT, COMPLETE_BLOCK_RELEASE
  }
  private Kind kind;
  private byte[] payload;
  private Reservation reservation;
  private DatacenterAsyncBlockRecord record;
  private DatacenterAsyncPrefixRecord prefix;
  private DatacenterAsyncDeliveryAttempt delivery;
  private DatacenterAsyncPrefixDelivery prefixDelivery;
  private DatacenterAsyncProof blockReleaseReceipt;

  static DatacenterAsyncEditLogOp blockReleaseComplete(byte[] receipt) throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.COMPLETE_BLOCK_RELEASE, receipt);
  }

  DatacenterAsyncProof blockReleaseReceipt() {
    return blockReleaseReceipt;
  }

  private DatacenterAsyncRetirementReservation
      retirement;

  static DatacenterAsyncEditLogOp retirement(DatacenterAsyncRetirementReservation value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREPARE_RETIREMENT, value.toBytes());
  }

  static DatacenterAsyncEditLogOp discardUnauthorizedRetirement(
      DatacenterAsyncRetirementReservation value) throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.DISCARD_UNAUTHORIZED_RETIREMENT,
        value.toBytes());
  }

  DatacenterAsyncRetirementReservation retirement() {
    return retirement;
  }

  private DatacenterAsyncRetirementAuthorization retirementAuthorization;

  static DatacenterAsyncEditLogOp retirementAuthorization(
      DatacenterAsyncRetirementAuthorization value, boolean reauthorize) throws IOException {
    return new DatacenterAsyncEditLogOp().set(reauthorize ? Kind.REAUTHORIZE_RETIREMENT
        : Kind.AUTHORIZE_RETIREMENT, value.toBytes());
  }

  DatacenterAsyncRetirementAuthorization retirementAuthorization() {
    return retirementAuthorization;
  }

  private DatacenterAsyncRetirementRecovery retirementRecovery;

  static DatacenterAsyncEditLogOp retirementRecovery(DatacenterAsyncRetirementRecovery value,
      boolean reauthorize) throws IOException {
    return new DatacenterAsyncEditLogOp().set(reauthorize ? Kind.REAUTHORIZE_RETIREMENT_RECOVERY
        : Kind.AUTHORIZE_RETIREMENT_RECOVERY, value.toBytes());
  }

  DatacenterAsyncRetirementRecovery retirementRecovery() {
    return retirementRecovery;
  }

  private DatacenterAsyncRetirementFinish retirementFinish;

  static DatacenterAsyncEditLogOp retirementFinish(DatacenterAsyncRetirementFinish value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.FINISH_RETIREMENT, value.toBytes());
  }

  DatacenterAsyncRetirementFinish retirementFinish() {
    return retirementFinish;
  }

  private DatacenterAsyncRetirementReclaimed retirementReclaimed;

  static DatacenterAsyncEditLogOp retirementReclaimed(DatacenterAsyncRetirementReclaimed value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.RECLAIMED_RETIREMENT, value.toBytes());
  }
  DatacenterAsyncRetirementReclaimed retirementReclaimed() {
    return retirementReclaimed;
  }

  private DatacenterAsyncRetirementAbortIntent retirementAbortIntent;
  private DatacenterAsyncRetirementAbort retirementAbort;

  static DatacenterAsyncEditLogOp retirementAbortIntent(DatacenterAsyncRetirementAbortIntent value,
      boolean rebase) throws IOException {
    return new DatacenterAsyncEditLogOp().set(rebase ? Kind.REBASE_RETIREMENT_ABORT
        : Kind.PREPARE_RETIREMENT_ABORT, value.toBytes());
  }
  DatacenterAsyncRetirementAbortIntent retirementAbortIntent() {
    return retirementAbortIntent;
  }
  static DatacenterAsyncEditLogOp retirementAbort(DatacenterAsyncRetirementAbort value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.ABORT_RETIREMENT, value.toBytes());
  }
  DatacenterAsyncRetirementAbort retirementAbort() {
    return retirementAbort;
  }

  private DatacenterAsyncWriterReady writerReady;
  static DatacenterAsyncEditLogOp writerReady(DatacenterAsyncWriterReady value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.RECORD_WRITER_READY, value.toBytes());
  }
  DatacenterAsyncWriterReady writerReady() {
    return writerReady;
  }

  private DatacenterAsyncWriterAdoptionOutcome writerActivation;
  static DatacenterAsyncEditLogOp writerActivation(DatacenterAsyncWriterAdoptionOutcome value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.ACTIVATE_WRITER_SUCCESSOR, value.toBytes());
  }
  DatacenterAsyncWriterAdoptionOutcome writerActivation() {
    return writerActivation;
  }

  private DatacenterAsyncWriterAdoptionOutcome writerOutcome;
  static DatacenterAsyncEditLogOp writerOutcome(DatacenterAsyncWriterAdoptionOutcome value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.RECORD_WRITER_ADOPTION_OUTCOME, value.toBytes());
  }
  DatacenterAsyncWriterAdoptionOutcome writerOutcome() {
    return writerOutcome;
  }

  private DatacenterAsyncWriterTarget writerTarget;
  static DatacenterAsyncEditLogOp writerTarget(DatacenterAsyncWriterTarget value, boolean refresh)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(refresh ? Kind.REAUTHORIZE_WRITER_TARGET
        : Kind.AUTHORIZE_WRITER_TARGET, value.toBytes());
  }
  DatacenterAsyncWriterTarget writerTarget() {
    return writerTarget;
  }

  private DatacenterAsyncWriterSuccessor writerSuccessor;
  static DatacenterAsyncEditLogOp writerSuccessor(DatacenterAsyncWriterSuccessor value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREPARE_WRITER_SUCCESSOR, value.toBytes());
  }
  DatacenterAsyncWriterSuccessor writerSuccessor() {
    return writerSuccessor;
  }

  private DatacenterAsyncWriterBarrier writerBarrier;
  static DatacenterAsyncEditLogOp writerBarrier(DatacenterAsyncWriterBarrier value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.RECORD_WRITER_BARRIER, value.toBytes());
  }
  DatacenterAsyncWriterBarrier writerBarrier() {
    return writerBarrier;
  }

  private DatacenterAsyncWriterRecovery writerRecovery;
  static DatacenterAsyncEditLogOp writerRecovery(DatacenterAsyncWriterRecovery value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREPARE_WRITER_RECOVERY, value.toBytes());
  }
  DatacenterAsyncWriterRecovery writerRecovery() {
    return writerRecovery;
  }

  public DatacenterAsyncEditLogOp() {
    super(FSEditLogOpCodes.OP_DATACENTER_ASYNC_STATE);
  }

  static DatacenterAsyncEditLogOp reservation(Reservation value, boolean discard)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(
        discard ? Kind.DISCARD : Kind.RESERVE, value.toBytes());
  }

  static DatacenterAsyncEditLogOp successorSeal(DatacenterAsyncBlockRecord value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.SEAL_WRITER_SUCCESSOR, value.toBytes());
  }

  static DatacenterAsyncEditLogOp record(DatacenterAsyncBlockRecord value) throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.RECORD, value.toBytes());
  }

  static DatacenterAsyncEditLogOp prefix(DatacenterAsyncPrefixRecord value) throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREFIX, value.toBytes());
  }

  DatacenterAsyncPrefixRecord prefix() {
    return prefix;
  }

  static DatacenterAsyncEditLogOp delivery(DatacenterAsyncDeliveryAttempt value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREPARE_DELIVERY, value.toBytes());
  }

  static DatacenterAsyncEditLogOp rebaseDelivery(DatacenterAsyncDeliveryAttempt value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.REBASE_DELIVERY, value.toBytes());
  }

  DatacenterAsyncDeliveryAttempt delivery() {
    return delivery;
  }

  static DatacenterAsyncEditLogOp prefixDelivery(
      DatacenterAsyncPrefixDelivery value)
      throws IOException {
    return new DatacenterAsyncEditLogOp().set(Kind.PREFIX_DELIVERY, value.toBytes());
  }

  DatacenterAsyncPrefixDelivery prefixDelivery() {
    return prefixDelivery;
  }

  private DatacenterAsyncEditLogOp set(Kind type, byte[] bytes) throws IOException {
    if (type == null || bytes == null || bytes.length == 0
        || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized native async event");
    }
    kind = type;
    prefix = null;
    delivery = null;
    prefixDelivery = null;
    retirement = null;
    retirementAuthorization = null;
    retirementRecovery = null;
    retirementFinish = null;
    retirementReclaimed = null;
    retirementAbortIntent = null;
    retirementAbort = null;
    writerRecovery = null;
    writerSuccessor = null;
    writerTarget = null;
    writerOutcome = null;
    writerActivation = null;
    writerReady = null;
    writerBarrier = null;
    blockReleaseReceipt = null;
    if (type == Kind.COMPLETE_BLOCK_RELEASE) {
      blockReleaseReceipt = DatacenterAsyncProof.fromBytes(bytes);
      if (blockReleaseReceipt.getClaims().getPurpose()
          != DatacenterAsyncProof.Purpose.BLOCK_RELEASED_RECEIPT) {
        throw new IOException("Wrong purpose for durable block release completion");
      }
      reservation = null;
      record = null;
      payload = blockReleaseReceipt.toBytes();
    } else if (type == Kind.RECORD_WRITER_READY) {
      writerReady = DatacenterAsyncWriterReady.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerReady.toBytes();
    } else if (type == Kind.ACTIVATE_WRITER_SUCCESSOR) {
      writerActivation = DatacenterAsyncWriterAdoptionOutcome.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerActivation.toBytes();
    } else if (type == Kind.RECORD_WRITER_ADOPTION_OUTCOME) {
      writerOutcome = DatacenterAsyncWriterAdoptionOutcome.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerOutcome.toBytes();
    } else if (type == Kind.AUTHORIZE_WRITER_TARGET || type == Kind.REAUTHORIZE_WRITER_TARGET) {
      writerTarget = DatacenterAsyncWriterTarget.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerTarget.toBytes();
    } else if (type == Kind.PREPARE_WRITER_SUCCESSOR) {
      writerSuccessor = DatacenterAsyncWriterSuccessor.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerSuccessor.toBytes();
    } else if (type == Kind.RECORD_WRITER_BARRIER) {
      writerBarrier = DatacenterAsyncWriterBarrier.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerBarrier.toBytes();
    } else if (type == Kind.PREPARE_WRITER_RECOVERY) {
      writerRecovery = DatacenterAsyncWriterRecovery.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = writerRecovery.toBytes();
    } else if (type == Kind.RECLAIMED_RETIREMENT) {
      retirementReclaimed = DatacenterAsyncRetirementReclaimed.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementReclaimed.toBytes();
    } else if (type == Kind.ABORT_RETIREMENT) {
      retirementAbort = DatacenterAsyncRetirementAbort.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementAbort.toBytes();
    } else if (type == Kind.PREPARE_RETIREMENT_ABORT || type == Kind.REBASE_RETIREMENT_ABORT) {
      retirementAbortIntent = DatacenterAsyncRetirementAbortIntent.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementAbortIntent.toBytes();
    } else if (type == Kind.FINISH_RETIREMENT) {
      retirementFinish = DatacenterAsyncRetirementFinish.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementFinish.toBytes();
    } else if (type == Kind.AUTHORIZE_RETIREMENT_RECOVERY
        || type == Kind.REAUTHORIZE_RETIREMENT_RECOVERY) {
      retirementRecovery = DatacenterAsyncRetirementRecovery.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementRecovery.toBytes();
    } else if (type == Kind.AUTHORIZE_RETIREMENT || type == Kind.REAUTHORIZE_RETIREMENT) {
      retirementAuthorization = DatacenterAsyncRetirementAuthorization.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirementAuthorization.toBytes();
    } else if (type == Kind.PREPARE_RETIREMENT || type == Kind.DISCARD_UNAUTHORIZED_RETIREMENT) {
      retirement = DatacenterAsyncRetirementReservation.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = retirement.toBytes();
    } else if (type == Kind.PREFIX_DELIVERY) {
      prefixDelivery = DatacenterAsyncPrefixDelivery
          .fromBytes(bytes);
      reservation = null;
      record = null;
      payload = prefixDelivery.toBytes();
    } else if (type == Kind.PREPARE_DELIVERY || type == Kind.REBASE_DELIVERY) {
      delivery = DatacenterAsyncDeliveryAttempt.fromBytes(bytes);
      reservation = null;
      record = null;
      payload = delivery.toBytes();
    } else if (type == Kind.PREFIX) {
      prefix = DatacenterAsyncPrefixRecord.fromBytes(bytes);
      reservation = prefix.getReservation();
      record = null;
      payload = prefix.toBytes();
    } else if (type == Kind.RECORD || type == Kind.SEAL_WRITER_SUCCESSOR) {
      record = DatacenterAsyncBlockRecord.fromBytes(bytes);
      reservation = null;
      payload = record.toBytes();
    } else {
      reservation = Reservation.fromBytes(bytes);
      record = null;
      payload = reservation.toBytes();
    }
    return this;
  }

  Kind kind() {
    return kind;
  }
  Reservation reservation() {
    return reservation;
  }
  DatacenterAsyncBlockRecord record() {
    return record;
  }

  DatacenterAsyncEditLogOp copy() throws IOException {
    return new DatacenterAsyncEditLogOp().set(kind, payload);
  }

  boolean same(DatacenterAsyncEditLogOp other) {
    return other != null && kind == other.kind && java.util.Arrays.equals(payload, other.payload);
  }

  @Override
  void resetSubFields() {
    blockReleaseReceipt = null;
    retirementAuthorization = null;
    retirementRecovery = null;
    retirementFinish = null;
    retirementReclaimed = null;
    retirementAbortIntent = null;
    retirementAbort = null;
    writerRecovery = null;
    writerSuccessor = null;
    writerTarget = null;
    writerOutcome = null;
    writerActivation = null;
    writerReady = null;
    writerBarrier = null;
    retirement = null;
    prefixDelivery = null;
    delivery = null;
    prefix = null;
    kind = null;
    payload = null;
    reservation = null;
    record = null;
  }

  static void requireLayout(int layout) throws IOException {
    if (!NameNodeLayoutVersion.supports(NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE,
        layout)) {
      throw new IOException("Async block metadata requires NameNode layout -71");
    }
  }

  @Override
  void readFields(DataInputStream in, int layout) throws IOException {
    requireLayout(layout);
    int code = in.readUnsignedByte();
    int length = in.readInt();
    if (code < 1 || code > Kind.values().length || length <= 0
        || length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Invalid native async event kind/size");
    }
    byte[] bytes = new byte[length];
    in.readFully(bytes);
    set(Kind.values()[code - 1], bytes);
  }

  @Override
  public void writeFields(DataOutputStream out) throws IOException {
    writeFields(out, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
  }

  @Override
  public void writeFields(DataOutputStream out, int layout) throws IOException {
    requireLayout(layout);
    if (kind == null || payload == null) {
      throw new IOException("Uninitialized native async event");
    }
    out.writeByte(kind.ordinal() + 1);
    out.writeInt(payload.length);
    out.write(payload);
  }

  @Override
  protected void toXml(ContentHandler handler) throws SAXException {
    XMLUtils.addSaxString(handler, "KIND", kind.name());
    XMLUtils.addSaxString(handler, "PAYLOAD", Base64.getEncoder().encodeToString(payload));
  }

  @Override
  void fromXml(Stanza stanza) throws InvalidXmlException {
    try {
      String encoded = stanza.getValue("PAYLOAD");
      if (encoded.length() > 4L * DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH / 3 + 4) {
        throw new IOException("Oversized async XML event");
      }
      set(Kind.valueOf(stanza.getValue("KIND")), Base64.getDecoder().decode(encoded));
    } catch (IOException | IllegalArgumentException invalid) {
      throw new InvalidXmlException("Invalid native async event: " + invalid.getMessage());
    }
  }
}
