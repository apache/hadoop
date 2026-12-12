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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncBacklog.Reservation;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterAsyncPrefixRecordProto;

/**
 * Immutable committed growing-prefix facts. Construction does not authenticate
 * receipts. Live NN admission must validate their MACs, freshness and DN state.
 * Replay uses these historical facts without treating them as live credentials.
 */
public final class DatacenterAsyncPrefixRecord {
  private final DatacenterAsyncPrefixRecordProto value;
  private final Reservation reservation;

  private DatacenterAsyncPrefixRecord(DatacenterAsyncPrefixRecordProto proposed)
      throws IOException {
    if (proposed == null || !proposed.isInitialized()
        || (proposed.getFormatVersion() != 1 && proposed.getFormatVersion() != 2)
        || !proposed.getUnknownFields().asMap().isEmpty()
        || !proposed.getBoundaryIdBytes().isValidUtf8()) {
      throw new IOException("Unsupported async prefix state");
    }
    reservation = Reservation.fromBytes(proposed.getReservation().toByteArray());
    var intent = reservation.getPipelineIntent();
    if (intent == null || proposed.getAuthorityEpoch() < reservation.getAuthorityEpoch()
        || proposed.getVisibleLength() < 0
        || (proposed.getVisibleLength() == 0 && proposed.getFormatVersion() == 1)
        || proposed.getVisibleLength() > reservation.getMaximumLength()
        || proposed.getDurableLength() < 0
        || proposed.getDurableLength() > proposed.getVisibleLength()
        || proposed.getVisibleDigest().size() != 32 || proposed.getDurableDigest().size() != 32
        || ((proposed.getSyncRequired() || reservation.getContract().isHflushLocalSync())
            && proposed.getDurableLength() != proposed.getVisibleLength())
        || (proposed.getFormatVersion() == 1
            && proposed.getObservationsCount() != intent.getMembers().size())) {
      throw new IOException("Invalid async prefix boundaries or participants");
    }
    uuid(proposed.getBoundaryId());
    if ((proposed.getDurableLength() == proposed.getVisibleLength()
        && !proposed.getDurableDigest().equals(proposed.getVisibleDigest()))
        || (proposed.getDurableLength() == 0
            && !Arrays.equals(emptyDigest(), proposed.getDurableDigest().toByteArray()))) {
      throw new IOException("Async prefix digest disagrees with boundary");
    }
    if (proposed.getFormatVersion() == 2) {
      validateAdoption(proposed);
    } else if (proposed.hasAdoptionOutcome()) {
      throw new IOException("Ordinary prefix cannot carry adoption provenance");
    }
    for (int index = 0; index < proposed.getObservationsCount(); index++) {
      var member = intent.getMembers().get(index);
      var observation = proposed.getObservations(index);
      if (!observation.getUnknownFields().asMap().isEmpty()
          || !observation.getDatanodeUuidBytes().isValidUtf8()
          || !observation.getStorageIdBytes().isValidUtf8()
          || !observation.getNonceBytes().isValidUtf8()
          || !member.getDatanodeUuid().equals(observation.getDatanodeUuid())
          || !member.getStorageId().equals(observation.getStorageId())
          || observation.getExpiresAt() <= 0
          || (proposed.getDurableLength() == proposed.getVisibleLength()
              && !observation.getSynced())) {
        throw new IOException("Async prefix observation changes pipeline or sync guarantee");
      }
      uuid(observation.getNonce());
    }
    value = proposed;
  }

  private void validateAdoption(DatacenterAsyncPrefixRecordProto proposed) throws IOException {
    if (!proposed.hasAdoptionOutcome() || proposed.getObservationsCount() != 0
        || proposed.getSyncRequired()) {
      throw new IOException("Adoption prefix must retain its distinct physical provenance");
    }
    var outcome = DatacenterAsyncWriterAdoptionOutcome.fromBytes(
        proposed.getAdoptionOutcome().toByteArray());
    var choice = outcome.getTarget().getDecision();
    if (!Arrays.equals(reservation.toBytes(), outcome.getTarget().getTarget().toBytes())
        || proposed.getAuthorityEpoch() != outcome.getEpoch()
        || !proposed.getBoundaryId().equals(choice.getHead().getOperationId())
        || proposed.getVisibleLength() != choice.getCut()
        || proposed.getDurableLength() != choice.getCut()
        || !Arrays.equals(proposed.getVisibleDigest().toByteArray(), choice.getContentDigest())) {
      throw new IOException("Adoption prefix changes its accepted physical cut or reservation");
    }
  }

  /** Historical native34 force facts accepted by outcome23; not a fresh status36 fsync. */
  public static DatacenterAsyncPrefixRecord fromAdoptionOutcome(
      DatacenterAsyncWriterAdoptionOutcome outcome) throws IOException {
    if (outcome == null) {
      throw new IOException("Missing committed adoption outcome");
    }
    var choice = outcome.getTarget().getDecision();
    var bytes = org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(
        choice.getContentDigest());
    var prefix = fromProto(DatacenterAsyncPrefixRecordProto.newBuilder().setFormatVersion(2)
        .setReservation(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(
            outcome.getTarget().getTarget().toBytes()))
        .setAuthorityEpoch(outcome.getEpoch()).setBoundaryId(choice.getHead().getOperationId())
        .setVisibleLength(choice.getCut()).setDurableLength(choice.getCut())
        .setVisibleDigest(bytes).setDurableDigest(bytes).setSyncRequired(false)
        .setAdoptionOutcome(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(
            outcome.toBytes())).build());
    if (prefix.toBytes().length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Oversized adoption prefix");
    }
    return prefix;
  }

  public boolean isAdoptionPrefix() {
    return value.getFormatVersion() == 2;
  }

  private static void uuid(String text) throws IOException {
    try {
      if (!UUID.fromString(text).toString().equals(text)) {
        throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Noncanonical async prefix UUID", invalid);
    }
  }

  public static byte[] emptyDigest() {
    try {
      return MessageDigest.getInstance("SHA-256").digest();
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  public static DatacenterAsyncPrefixRecord fromProto(DatacenterAsyncPrefixRecordProto value)
      throws IOException {
    return new DatacenterAsyncPrefixRecord(value);
  }

  public static DatacenterAsyncPrefixRecord fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0
        || bytes.length > DatacenterAsyncBlockRecord.MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized async prefix state");
    }
    var result = fromProto(DatacenterAsyncPrefixRecordProto.parseFrom(bytes));
    if (!Arrays.equals(bytes, result.toBytes())) {
      throw new IOException("Noncanonical async prefix state");
    }
    return result;
  }

  public byte[] toBytes() {
    return value.toByteArray();
  }

  public Reservation getReservation() {
    return reservation;
  }

  public DatacenterAsyncPrefixRecordProto toProto() {
    return value;
  }

  /** The authenticated adapter must additionally check extended-prefix contents. */
  public void requireSuccessor(DatacenterAsyncPrefixRecord next) throws IOException {
    if (next == null || !Arrays.equals(reservation.toBytes(), next.reservation.toBytes())
        || next.value.getAuthorityEpoch() < value.getAuthorityEpoch()
        || next.value.getVisibleLength() < value.getVisibleLength()
        || next.value.getDurableLength() < value.getDurableLength()
        || (value.getBoundaryId().equals(next.value.getBoundaryId())
            && !value.equals(next.value))
        || (value.getVisibleLength() == next.value.getVisibleLength()
            && !value.getVisibleDigest().equals(next.value.getVisibleDigest()))
        || (value.getDurableLength() == next.value.getDurableLength()
            && !value.getDurableDigest().equals(next.value.getDurableDigest()))) {
      throw new IOException("Async prefix regresses authority, boundary or content");
    }
  }
}
