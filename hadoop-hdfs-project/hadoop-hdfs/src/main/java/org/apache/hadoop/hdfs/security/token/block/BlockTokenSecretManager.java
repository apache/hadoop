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
import java.security.SecureRandom;
import java.security.GeneralSecurityException;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.ipc.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.InvalidEncryptionKeyException;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.util.Timer;

import org.apache.hadoop.classification.VisibleForTesting;
import org.apache.hadoop.util.Preconditions;
import org.apache.hadoop.thirdparty.com.google.common.collect.HashMultiset;
import org.apache.hadoop.thirdparty.com.google.common.collect.Multiset;

/**
 * BlockTokenSecretManager can be instantiated in 2 modes, master mode
 * and worker mode. Master can generate new block keys and export block
 * keys to workers, while workers can only import and use block keys
 * received from master. Both master and worker can generate and verify
 * block tokens. Typically, master mode is used by NN and worker mode
 * is used by DN.
 */
@InterfaceAudience.Private
public class BlockTokenSecretManager extends
    SecretManager<BlockTokenIdentifier> {
  public static final Logger LOG =
      LoggerFactory.getLogger(BlockTokenSecretManager.class);

  public static final Token<BlockTokenIdentifier> DUMMY_TOKEN = new Token<BlockTokenIdentifier>();

  private final boolean isMaster;

  /**
   * keyUpdateInterval is the interval that NN updates its block keys. It should
   * be set long enough so that all live DN's and Balancer should have sync'ed
   * their block keys with NN at least once during each interval.
   */
  private long keyUpdateInterval;
  private volatile long tokenLifetime;
  private int serialNo;
  private BlockKey currentKey;
  private BlockKey nextKey;
  private final Map<Integer, BlockKey> allKeys;
  private String blockPoolId;
  private final String encryptionAlgorithm;

  private final int intRange;
  private final int nnRangeStart;
  private final boolean useProto;

  private final boolean shouldWrapQOP;

  private final SecureRandom nonceGenerator = new SecureRandom();

  /**
   * Timer object for querying the current time. Separated out for
   * unit testing.
   */
  private Timer timer;
  private volatile long asyncClockSkewMs;
  /**
   * Constructor for workers.
   *
   * @param keyUpdateInterval how often a new key will be generated
   * @param tokenLifetime how long an individual token is valid
   * @param useProto should we use new protobuf style tokens
   */
  public BlockTokenSecretManager(long keyUpdateInterval,
      long tokenLifetime, String blockPoolId, String encryptionAlgorithm,
      boolean useProto) {
    this(false, keyUpdateInterval, tokenLifetime, blockPoolId,
        encryptionAlgorithm, 0, 1, useProto, false);
  }

  public BlockTokenSecretManager(long keyUpdateInterval,
      long tokenLifetime, int nnIndex, int numNNs, String blockPoolId,
      String encryptionAlgorithm, boolean useProto) {
    this(keyUpdateInterval, tokenLifetime, nnIndex, numNNs,
        blockPoolId, encryptionAlgorithm, useProto, false);
  }

  public BlockTokenSecretManager(long keyUpdateInterval,
      long tokenLifetime, int nnIndex, int numNNs,  String blockPoolId,
      String encryptionAlgorithm, boolean useProto, boolean shouldWrapQOP) {
    this(true, keyUpdateInterval, tokenLifetime, blockPoolId,
        encryptionAlgorithm, nnIndex, numNNs, useProto, shouldWrapQOP);
    Preconditions.checkArgument(nnIndex >= 0);
    Preconditions.checkArgument(numNNs > 0);
  }

  /**
   * Constructor for masters.
   *
   * @param keyUpdateInterval how often a new key will be generated
   * @param tokenLifetime how long an individual token is valid
   * @param nnIndex namenode index of the namenode for which we are creating the manager
   * @param blockPoolId block pool ID
   * @param encryptionAlgorithm encryption algorithm to use
   * @param numNNs number of namenodes possible
   * @param useProto should we use new protobuf style tokens
   * @param shouldWrapQOP should wrap QOP in the block access token
   */
  private BlockTokenSecretManager(boolean isMaster, long keyUpdateInterval,
      long tokenLifetime, String blockPoolId, String encryptionAlgorithm,
      int nnIndex, int numNNs, boolean useProto, boolean shouldWrapQOP) {
    this.intRange = Integer.MAX_VALUE / numNNs;
    this.nnRangeStart = intRange * nnIndex;
    this.isMaster = isMaster;
    this.keyUpdateInterval = keyUpdateInterval;
    this.tokenLifetime = tokenLifetime;
    this.allKeys = new HashMap<Integer, BlockKey>();
    this.blockPoolId = blockPoolId;
    this.encryptionAlgorithm = encryptionAlgorithm;
    this.useProto = useProto;
    this.shouldWrapQOP = shouldWrapQOP;
    this.timer = new Timer();
    setSerialNo(new SecureRandom().nextInt(Integer.MAX_VALUE));
    LOG.info("Block token key range: [{}, {})",
        nnRangeStart, nnRangeStart + intRange);
    generateKeys();
  }

  @VisibleForTesting
  public synchronized void setSerialNo(int nextNo) {
    // we mod the serial number by the range and then add that times the index
    this.serialNo = (nextNo % intRange) + (nnRangeStart);
    assert serialNo >= nnRangeStart && serialNo < (nnRangeStart + intRange) :
      "serialNo " + serialNo + " is not in the designated range: [" +
      nnRangeStart + ", " + (nnRangeStart + intRange) + ")";
  }

  public void setBlockPoolId(String blockPoolId) {
    this.blockPoolId = blockPoolId;
  }

  /** Initialize block keys */
  private synchronized void generateKeys() {
    if (!isMaster) {
      return;
    }
    /*
     * Need to set estimated expiry dates for currentKey and nextKey so that if
     * NN crashes, DN can still expire those keys. NN will stop using the newly
     * generated currentKey after the first keyUpdateInterval, however it may
     * still be used by DN and Balancer to generate new tokens before they get a
     * chance to sync their keys with NN. Since we require keyUpdInterval to be
     * long enough so that all live DN's and Balancer will sync their keys with
     * NN at least once during the period, the estimated expiry date for
     * currentKey is set to now() + 2 * keyUpdateInterval + tokenLifetime.
     * Similarly, the estimated expiry date for nextKey is one keyUpdateInterval
     * more.
     */
    setSerialNo(serialNo + 1);
    currentKey = new BlockKey(serialNo, timer.now() + 2
        * keyUpdateInterval + tokenLifetime, generateSecret());
    setSerialNo(serialNo + 1);
    nextKey = new BlockKey(serialNo, timer.now() + 3
        * keyUpdateInterval + tokenLifetime, generateSecret());
    allKeys.put(currentKey.getKeyId(), currentKey);
    allKeys.put(nextKey.getKeyId(), nextKey);
  }

  /** Export block keys, only to be used in master mode */
  public synchronized ExportedBlockKeys exportKeys() {
    if (!isMaster) {
      return null;
    }
    LOG.debug("Exporting access keys");
    return new ExportedBlockKeys(true, keyUpdateInterval, tokenLifetime,
        currentKey, allKeys.values().toArray(new BlockKey[0]));
  }

  private synchronized void removeExpiredKeys() {
    long now = timer.now();
    for (Iterator<Map.Entry<Integer, BlockKey>> it = allKeys.entrySet()
        .iterator(); it.hasNext();) {
      Map.Entry<Integer, BlockKey> e = it.next();
      if (e.getValue().getExpiryDate() < now) {
        it.remove();
      }
    }
  }

  public synchronized void addKeys(ExportedBlockKeys exportedKeys) throws IOException {
    addKeys(exportedKeys, true);
  }

  /**
   * Set block keys, only to be used in worker mode
   */
  public synchronized void addKeys(ExportedBlockKeys exportedKeys,
      boolean updateCurrentKey) throws IOException {
    if (isMaster || exportedKeys == null) {
      return;
    }
    LOG.info("Setting block keys. BlockPool = {} .", blockPoolId);
    removeExpiredKeys();
    if (updateCurrentKey || currentKey == null) {
      this.currentKey = exportedKeys.getCurrentKey();
    }
    BlockKey[] receivedKeys = exportedKeys.getAllKeys();
    for (int i = 0; i < receivedKeys.length; i++) {
      if (receivedKeys[i] != null) {
        this.allKeys.put(receivedKeys[i].getKeyId(), receivedKeys[i]);
      }
    }
  }

  /**
   * Update block keys if update time {@literal >} update interval.
   * @return true if the keys are updated.
   */
  public synchronized boolean updateKeys(final long updateTime) throws IOException {
    if (updateTime > keyUpdateInterval) {
      return updateKeys();
    }
    return false;
  }

  /**
   * Update block keys, only to be used in master mode
   */
  synchronized boolean updateKeys() throws IOException {
    if (!isMaster) {
      return false;
    }

    LOG.info("Updating block keys");
    removeExpiredKeys();
    // set final expiry date of retiring currentKey
    allKeys.put(currentKey.getKeyId(), new BlockKey(currentKey.getKeyId(),
        timer.now() + keyUpdateInterval + tokenLifetime,
        currentKey.getKey()));
    // update the estimated expiry date of new currentKey
    currentKey = new BlockKey(nextKey.getKeyId(), timer.now()
        + 2 * keyUpdateInterval + tokenLifetime, nextKey.getKey());
    allKeys.put(currentKey.getKeyId(), currentKey);
    // generate a new nextKey
    setSerialNo(serialNo + 1);
    nextKey = new BlockKey(serialNo, timer.now() + 3
        * keyUpdateInterval + tokenLifetime, generateSecret());
    allKeys.put(nextKey.getKeyId(), nextKey);
    return true;
  }

  /** Startup-only async policy; ordinary block-token timing is unchanged. */
  public void configureDatacenterAsyncClock(Configuration conf) {
    long value = conf.getLong(DFSConfigKeys.DFS_DATACENTER_ASYNC_CLOCK_SKEW_MS_KEY,
        DFSConfigKeys.DFS_DATACENTER_ASYNC_CLOCK_SKEW_MS_DEFAULT);
    if (value < 0 || value > 5000) {
      throw new IllegalArgumentException("Async pairwise clock skew must be within 0..5000ms");
    }
    asyncClockSkewMs = value;
  }

  /** Conservative receiver window: tolerate future issue, NEVER extend expiry. */
  private static final class AsyncProofWindow {
    private final long earliest;
    private final long expires;
    private AsyncProofWindow(long issued, long expiry, long keyExpiry, long skew) {
      earliest = Math.max(0, issued - skew);
      expires = Math.min(expiry, keyExpiry) - skew;
    }
    private void requireLive(Timer clock) throws InvalidToken {
      long now = clock.now();
      if (now < earliest || now >= expires) {
        throw new InvalidToken("Async proof outside conservative clock window");
      }
    }
  }

  /** Cryptographic validation only, never a native epoch/storage/fencing grant. */
  public static final class VerifiedAsyncProof {
    private final DatacenterAsyncProof proof;
    private final Timer clock;
    private final AsyncProofWindow window;
    private VerifiedAsyncProof(DatacenterAsyncProof proof, Timer clock, AsyncProofWindow window) {
      this.proof = proof;
      this.clock = clock;
      this.window = window;
    }
    public DatacenterAsyncProof.Claims getClaims() {
      return proof.getClaims();
    }
    public byte[] getEncodedProof() throws IOException {
      return proof.toBytes(); // Defensive transport copy, never key material.
    }
    public long getExpiresAt() {
      return window.expires;
    }

    /** A signed binding includes pipeline order,attempt,boots,checksum and capacity. */
    public void requirePipelineIntent(DatacenterAsyncPipelineIntent intent) throws IOException {
      window.requireLive(clock);
      DatacenterAsyncProof.Claims c = proof.getClaims();
      if (intent == null || !c.getPurpose().isIntentBound()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), intent.digest())) {
        throw new InvalidToken("Proof belongs to a different pipeline intent/attempt/boot");
      }
      ExtendedBlock cap = intent.getCapacity();
      ExtendedBlock block = c.getBlock();
      if (c.getFileId() != intent.getFileId() || !c.getOperation().equals(intent.getStreamId())
          || !MessageDigest.isEqual(c.getContractDigest(), intent.getContractDigest())
          || !cap.getBlockPoolId().equals(block.getBlockPoolId())
          || cap.getBlockId() != block.getBlockId()
          || cap.getGenerationStamp() != block.getGenerationStamp()
          || (c.getPurpose().isReceipt() ? block.getNumBytes() > cap.getNumBytes()
              : block.getNumBytes() != cap.getNumBytes())
          || (c.getPurpose().isWriteGrant() ? c.getEpoch() != intent.getAuthorityEpoch()
              : c.getEpoch() < intent.getAuthorityEpoch())) {
        throw new InvalidToken("Proof scope changes its bound intent");
      }
      var members = intent.getMembers();
      var targets = c.getTargets();
      if (c.getPurpose().isGrant()) {
        if (members.size() != targets.size()) {
          throw new InvalidToken("Proof changes its intended pipeline size");
        }
        for (int i = 0; i < members.size(); i++) {
          if (!members.get(i).getDatanodeUuid().equals(targets.get(i).getDatanodeUuid())
              || !members.get(i).getStorageId().equals(targets.get(i).getStorageId())) {
            throw new InvalidToken("Proof changes its intended pipeline order/target");
          }
        }
      } else if (members.stream().noneMatch(member ->
          member.getDatanodeUuid().equals(targets.get(0).getDatanodeUuid())
              && member.getStorageId().equals(targets.get(0).getStorageId()))) {
        throw new InvalidToken("Receipt source is outside its intended pipeline");
      }
      window.requireLive(clock);
    }

    /** Check the receiver's current identity and exact block length on verified claims. */
    public void requireBlockRelease(long fileId, ExtendedBlock block, long epoch,
        DatacenterAsyncProof.Target target, String boot, String observation) throws IOException {
      var c = getClaims();
      var expected = DatacenterAsyncProof.blockReleaseGrant(fileId, block, epoch,
          target, boot, observation);
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.BLOCK_RELEASE_GRANT
          || c.getSync() || c.getTargets().size() != 1
          || c.getBlock().getNumBytes() != block.getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), expected.getAuthorityDigest())) {
        throw new InvalidToken("Proof belongs to another async block release or receiver boot");
      }
      requireScope(fileId, block, epoch, observation, expected.getContractDigest(), target, false);
    }

    public void requireBlockReleasedReceipt(VerifiedAsyncProof grant) throws IOException {
      var c = getClaims();
      var parent = grant.getClaims();
      var expected = DatacenterAsyncProof.blockReleasedReceipt(parent);
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.BLOCK_RELEASED_RECEIPT
          || c.getTargets().size() != 1
          || !MessageDigest.isEqual(c.getAuthorityDigest(), expected.getAuthorityDigest())
          || !MessageDigest.isEqual(c.getContentDigest(), expected.getContentDigest())) {
        throw new InvalidToken("Receipt does not confirm the requested block release");
      }
      requireScope(parent.getFileId(), parent.getBlock(), parent.getEpoch(), parent.getOperation(),
          parent.getContractDigest(), expected.getTargets().get(0), true);
      requireObservationNonce(parent.getOperation());
    }

    /** Dedicated read-only domain; a pipeline/copy grant cannot satisfy this scope. */
    public void requireRetirementInspection(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncRetirementInspection inspection) throws IOException {
      var c = getClaims();
      var intent = inspection.getIntent();
      var member = intent.getMembers().get(0);
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_INSPECTION_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT)
          || !MessageDigest.isEqual(c.getAuthorityDigest(), inspection.digest())
          || c.getEpoch() != intent.getAuthorityEpoch() || !c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || (c.getPurpose().isGrant() && !MessageDigest.isEqual(c.getContentDigest(),
              inspection.getContentDigest()))) {
        throw new InvalidToken("Proof belongs to another retirement inspection");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(inspection.getObservation());
      }
    }

    public void requireWriterPublication(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand command)
        throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_PUBLICATION_GRANT || c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.migrationDigest())) {
        throw new InvalidToken("Proof belongs to another writer publication or migration");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), false);
    }

    public void requireWriterActivation(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand command, byte[] installedBinding)
        throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_ACTIVATION_GRANT || c.getSync()
          || installedBinding == null
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), installedBinding)) {
        throw new InvalidToken("Activation grant belongs to another prepared writer");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), false);
    }

    /** Dedicated recovered-writer admission; callers supply the actual installed binding. */
    public void requireWriterResume(DatacenterAsyncPipelineIntent intent, long cut,
        String dn, String storage, String currentBoot, byte[] installedBinding)
        throws IOException {
      var c = getClaims();
      var receiver = new DatacenterAsyncProof.Target(dn, storage);
      var expected = DatacenterAsyncProof.writerResume(intent, cut, receiver, installedBinding,
          c.getSync());
      if (c.getPurpose() != expected.getPurpose()
          || c.getBlock().getNumBytes() != expected.getBlock().getNumBytes()
          || !MessageDigest.isEqual(c.getContentDigest(), expected.getContentDigest())
          || !MessageDigest.isEqual(c.getAuthorityDigest(), expected.getAuthorityDigest())
          || intent.getMembers().stream().noneMatch(member -> member.getDatanodeUuid().equals(dn)
              && member.getStorageId().equals(storage) && member.getBootId().equals(currentBoot))) {
        throw new InvalidToken("Resume grant does not match the installed successor and cut");
      }
      requireScope(intent.getFileId(), expected.getBlock(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), receiver, false);
    }

    public void requireWriterReady(org.apache.hadoop.hdfs.security.token.block
        .DatacenterAsyncWriterPublicationCommand command, byte[] installedBinding)
        throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT || c.getSync()
          || installedBinding == null
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), installedBinding)) {
        throw new InvalidToken("Proof belongs to another prepared writer");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), false);
      requireObservationNonce(scope.getObservation());
    }

    public void requireWriterAdoptionStatus(DatacenterAsyncWriterAdoptionCommand command,
        byte[] result) throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      var purpose = result == null ? DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_GRANT
          : DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_RECEIPT;
      if (c.getPurpose() != purpose || c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(),
              result == null ? command.getTargetDigest() : result)) {
        throw new InvalidToken("Proof belongs to another adopted-status request or result");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), false);
      if (result != null) {
        requireObservationNonce(scope.getObservation());
      }
    }

    public void requireWriterAdoption(DatacenterAsyncWriterAdoptionCommand command)
        throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      if (c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_ADOPTION_GRANT || c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.getTargetDigest())) {
        throw new InvalidToken("Proof belongs to another writer adoption target or revision");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), false);
    }

    public void requireWriterTransition(DatacenterAsyncWriterTransitionCommand command,
        byte[] marker) throws IOException {
      var c = getClaims();
      var scope = command.getScope();
      var intent = scope.getIntent();
      var purpose = marker == null ? DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARE_GRANT
          : DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARED_RECEIPT;
      if (c.getPurpose() != purpose || !c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(),
              marker == null ? command.getDecisionDigest() : marker)) {
        throw new InvalidToken("Proof belongs to another writer transition command/marker");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), scope.getEpoch(),
          scope.getOperationId(), intent.getContractDigest(), scope.getReceiver(), true);
      if (marker != null) {
        requireObservationNonce(scope.getObservation());
      }
    }

    public void requireWriterInspection(DatacenterAsyncWriterInspection command, byte[] result)
        throws IOException {
      var c = getClaims();
      var barrier = command.getBarrier();
      var intent = barrier.getIntent();
      var purpose = result == null ? DatacenterAsyncProof.Purpose.WRITER_INSPECTION_GRANT
          : DatacenterAsyncProof.Purpose.WRITER_INSPECTION_RECEIPT;
      if (c.getPurpose() != purpose || c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(),
              result == null ? barrier.getHeadDigest() : result)) {
        throw new InvalidToken("Proof belongs to another writer inspection scope/result");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), barrier.getEpoch(),
          barrier.getOperationId(), intent.getContractDigest(), barrier.getReceiver(), false);
      if (result != null) {
        requireObservationNonce(barrier.getObservation());
      }
    }

    /** Dedicated denial/drain scope; neither role can authorize packet IO or DATA health. */
    public void requireWriterFreeze(DatacenterAsyncWriterFreeze command) throws IOException {
      var c = getClaims();
      var intent = command.getIntent();
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_FREEZE_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_DRAINED_RECEIPT)
          || c.getSync() || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.getHeadDigest())) {
        throw new InvalidToken("Proof belongs to another writer freeze command");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), command.getEpoch(),
          command.getOperationId(), intent.getContractDigest(), command.getReceiver(), false);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(command.getObservation());
      }
    }

    /** Crypto/scope prerequisite only; caller still owes exact native IO and epoch fencing. */
    public void requireRetirementCommand(DatacenterAsyncRetirementCommand command)
        throws IOException {
      var c = getClaims();
      var inspection = command.getTarget();
      var intent = inspection.getIntent();
      var member = intent.getMembers().get(0);
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT)
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.getTargetFingerprint())
          || c.getEpoch() != intent.getAuthorityEpoch() || !c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()) {
        throw new InvalidToken("Proof belongs to another retirement command/revision");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(inspection.getObservation());
      }
    }

    /** Exact cancellation scope; sync denotes the denial record, not the DATA pair. */
    public void requireRetirementCancellation(DatacenterAsyncRetirementCommand command)
        throws IOException {
      var c = getClaims();
      var inspection = command.getTarget();
      var intent = inspection.getIntent();
      var member = intent.getMembers().get(0);
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_CANCEL_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_CANCELLED_RECEIPT)
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.getTargetFingerprint())
          || c.getEpoch() != intent.getAuthorityEpoch() || !c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()) {
        throw new InvalidToken("Proof belongs to another retirement cancellation command/revision");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(inspection.getObservation());
      }
    }

    /** Purge authority is distinct from quarantine and cancellation. */
    public void requireRetirementReclamation(DatacenterAsyncRetirementCommand command)
        throws IOException {
      var c = getClaims();
      var inspection = command.getTarget();
      var intent = inspection.getIntent();
      var member = intent.getMembers().get(0);
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIMED_RECEIPT)
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || !MessageDigest.isEqual(c.getContentDigest(), command.getTargetFingerprint())
          || c.getEpoch() != intent.getAuthorityEpoch() || !c.getSync()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()) {
        throw new InvalidToken("Proof belongs to another retirement reclamation command/revision");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), true);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(inspection.getObservation());
      }
    }

    /** Read-only observation scope; it is never a quarantine or durability capability. */
    public void requireRetirementStatus(DatacenterAsyncRetirementCommand command)
        throws IOException {
      var c = getClaims();
      var scope = command.getTarget();
      var intent = scope.getIntent();
      var member = intent.getMembers().get(0);
      if ((c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_GRANT
          && c.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT)
          || !MessageDigest.isEqual(c.getAuthorityDigest(), command.digest())
          || (c.getPurpose().isGrant() && !MessageDigest.isEqual(c.getContentDigest(),
              command.getTargetFingerprint())) || c.getSync()
          || c.getEpoch() != intent.getAuthorityEpoch()
          || c.getBlock().getNumBytes() != intent.getCapacity().getNumBytes()) {
        throw new InvalidToken("Proof belongs to another retirement status scope/role");
      }
      requireScope(intent.getFileId(), intent.getCapacity(), intent.getAuthorityEpoch(),
          intent.getStreamId(), intent.getContractDigest(), new DatacenterAsyncProof.Target(
              member.getDatanodeUuid(), member.getStorageId()), false);
      if (c.getPurpose().isReceipt()) {
        requireObservationNonce(scope.getObservation());
      }
    }

    public void requireRetirementStatusResult(DatacenterAsyncRetirementStatus status)
        throws IOException {
      requireRetirementStatus(status.getCommand());
      if (getClaims().getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT
          || !MessageDigest.isEqual(getClaims().getContentDigest(), status.digest())) {
        throw new InvalidToken("Retirement status result/phase changed");
      }
    }

    /** Crypto/boot prerequisite only;caller still owes per-block attempt drain and native IO. */
    public void requirePacketWriter(DatacenterAsyncPipelineIntent intent, String dn,
        String storage, String currentBoot) throws IOException {
      requirePipelineIntent(intent);
      if (proof.getClaims().getPurpose() != DatacenterAsyncProof.Purpose.BOUND_WRITE_GRANT
          || intent.getMembers().stream().noneMatch(member -> member.getDatanodeUuid().equals(dn)
              && member.getStorageId().equals(storage) && member.getBootId().equals(currentBoot))) {
        throw new InvalidToken("Proof does not authorize this DN boot as a packet writer");
      }
    }

    public void requireDeliveryReceiver(DatacenterAsyncPipelineIntent intent, String dn,
        String storage, String boot) throws IOException {
      requirePipelineIntent(intent);
      var claim = proof.getClaims();
      if (!claim.getPurpose().isDeliveryGrant() || !claim.getSync()
          || claim.getEpoch() != intent.getAuthorityEpoch() || intent.getMembers().size() != 1
          || claim.getContentDigest() == null || intent.getMembers().stream().noneMatch(member ->
              member.getDatanodeUuid().equals(dn) && member.getStorageId().equals(storage)
                  && member.getBootId().equals(boot))) {
        throw new InvalidToken("Proof does not authorize this native delivery receiver boot");
      }
    }

    /** Bind physical evidence to the CURRENT acknowledged DN installation,not historical intent. */
    public void requireObservationNonce(String nonce) throws InvalidToken {
      window.requireLive(clock);
      var claims = proof.getClaims();
      if (!claims.getPurpose().isReceipt() || !claims.getPurpose().isIntentBound()
          || nonce == null || !nonce.equals(claims.getTargets().get(0).getObservationNonce())) {
        throw new InvalidToken("Receipt belongs to another DN installation observation");
      }
    }

    /** Bind a MAC-valid claim to a native operation, never a path alone. */
    public void requireScope(long fileId, ExtendedBlock version, long epoch, String operation,
        byte[] contractDigest, DatacenterAsyncProof.Target target, boolean requireSync)
        throws InvalidToken {
      DatacenterAsyncProof.Claims c = proof.getClaims();
      ExtendedBlock signed = c.getBlock();
      boolean receipt = c.getPurpose().isReceipt();
      window.requireLive(clock);
      if (version == null || target == null || fileId != c.getFileId() || epoch != c.getEpoch()
          || !c.getOperation().equals(operation) || contractDigest == null
          || !MessageDigest.isEqual(c.getContractDigest(), contractDigest)
          || !signed.getBlockPoolId().equals(version.getBlockPoolId())
          || signed.getBlockId() != version.getBlockId()
          || signed.getGenerationStamp() != version.getGenerationStamp()
          || version.getNumBytes() < 0 || (receipt
              ? signed.getNumBytes() != version.getNumBytes()
              : signed.getNumBytes() < version.getNumBytes())
          || (requireSync && !c.getSync()) || c.getTargets().stream().noneMatch(t ->
              t.getDatanodeUuid().equals(target.getDatanodeUuid())
                  && t.getStorageId().equals(target.getStorageId()))) {
        throw new InvalidToken("Async proof does not match native operation scope");
      }
    }
  }

  private static byte[] asyncMac(DatacenterAsyncProof proof, BlockKey key) throws IOException {
    return asyncMac(proof.signingBytes(), key);
  }

  private static byte[] asyncMac(byte[] bytes, BlockKey key) throws IOException {
    if (key == null || key.getKey() == null) {
      throw new IOException("Missing async proof signing key");
    }
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key.getKey().getEncoded(), "HmacSHA256"));
      return mac.doFinal(bytes);
    } catch (GeneralSecurityException failure) {
      throw new IOException("Cannot authenticate async proof", failure);
    }
  }

  /**
   * Separate purpose-bound format using server-only block key material, not a
   * client-visible block token password. Master issues grants; workers receipts.
   * Caller must validate actual native authority or actual finalized/synced data
   * before calling. This method does NOT perform or expose either operation.
   */
  public byte[] generateDatacenterAsyncProof(DatacenterAsyncProof.Claims claims,
      long notAfterMs) throws IOException {
    if (claims == null || claims.getPurpose().isGrant() != isMaster || blockPoolId == null
        || !blockPoolId.equals(claims.getBlock().getBlockPoolId())) {
      throw new IOException("Wrong async signer role or block pool");
    }
    final BlockKey key;
    final long lifetime;
    synchronized (this) {
      key = currentKey;
      lifetime = tokenLifetime;
    }
    long now = timer.now();
    if (key == null || lifetime <= 0 || now < 0 || notAfterMs <= now) {
      throw new IOException("No live async proof key/deadline");
    }
    long nativeExpiry = now > Long.MAX_VALUE - lifetime ? Long.MAX_VALUE : now + lifetime;
    long expiry = Math.min(notAfterMs, Math.min(nativeExpiry, key.getExpiryDate()));
    if (expiry <= now) {
      throw new IOException("Async proof signing key expired");
    }
    DatacenterAsyncProof unsigned = new DatacenterAsyncProof(claims, key.getKeyId(), now,
        expiry, null);
    DatacenterAsyncProof signed = new DatacenterAsyncProof(claims, key.getKeyId(), now,
        expiry, asyncMac(unsigned, key));
    byte[] bytes = signed.toBytes();
    if (expiry <= timer.now()) {
      throw new IOException("Async proof deadline expired while signing");
    }
    return bytes;
  }

  /**
   * A worker may know keys from BOTH HA NNs; its arbitrary currentKey need not
   * belong to the grant issuer. Sign the receipt with the VERIFIED grant's key.
   */
  public byte[] generateDatacenterAsyncReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long notAfterMs) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, notAfterMs,
        receipt != null && receipt.getPurpose().isIntentBound()
            ? DatacenterAsyncProof.Purpose.BOUND_FINALIZED_RECEIPT
            : DatacenterAsyncProof.Purpose.LOCAL_FINALIZED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncPrefixReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long notAfterMs) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, notAfterMs,
        receipt != null && receipt.getPurpose().isIntentBound()
            ? DatacenterAsyncProof.Purpose.BOUND_PREFIX_RECEIPT
            : DatacenterAsyncProof.Purpose.LOCAL_CONFIRMED_PREFIX_RECEIPT);
  }

  public byte[] generateDatacenterAsyncDeliveryReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncPrefixDeliveryReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT);
  }

  public byte[] generateDatacenterAsyncRetirementReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.RETIREMENT_STATE_RECEIPT);
  }

  public byte[] generateDatacenterAsyncQuarantinedReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncCancelledReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.RETIREMENT_CANCELLED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncReclaimedReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIMED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncBlockReleasedReceipt(VerifiedAsyncProof grant)
      throws IOException {
    return generateBoundAsyncReceipt(DatacenterAsyncProof.blockReleasedReceipt(grant.getClaims()),
        grant, grant.getExpiresAt(), DatacenterAsyncProof.Purpose.BLOCK_RELEASED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncRetirementStatusReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_RECEIPT);
  }

  public byte[] generateDatacenterAsyncDrainedReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_DRAINED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncWriterInspectionReceipt(DatacenterAsyncProof.Claims result,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(result, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_INSPECTION_RECEIPT);
  }

  public byte[] generateDatacenterAsyncWriterPreparedReceipt(DatacenterAsyncProof.Claims result,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(result, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARED_RECEIPT);
  }

  public byte[] generateDatacenterAsyncAdoptedStatusReceipt(DatacenterAsyncProof.Claims result,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(result, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_RECEIPT);
  }

  public byte[] generateDatacenterAsyncWriterReadyReceipt(DatacenterAsyncProof.Claims result,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(result, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_READY_RECEIPT);
  }

  public byte[] generateDatacenterAsyncWriterFinalizedReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long deadline) throws IOException {
    return generateBoundAsyncReceipt(receipt, grant, deadline,
        DatacenterAsyncProof.Purpose.WRITER_FINALIZED_RECEIPT);
  }

  private boolean invalidBoundReceiptRole(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, DatacenterAsyncProof.Purpose expected) {
    var parent = grant.getClaims();
    DatacenterAsyncProof.Purpose required;
    boolean sameContent = true;
    switch (expected) {
    case BLOCK_RELEASED_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.BLOCK_RELEASE_GRANT
          || !receipt.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes();
    case WRITER_FINALIZED_RECEIPT:
      return (parent.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_RESUME_GRANT
          && parent.getPurpose() != DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT)
          || !receipt.getSync();
    case WRITER_READY_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_PUBLICATION_GRANT
          || receipt.getSync() || parent.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes();
    case WRITER_ADOPTED_STATUS_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_ADOPTED_STATUS_GRANT
          || receipt.getSync() || parent.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes();
    case WRITER_TRANSITION_PREPARED_RECEIPT:
      required = DatacenterAsyncProof.Purpose.WRITER_TRANSITION_PREPARE_GRANT;
      sameContent = false; // Marker fingerprint, never DATA health or durability.
      break;
    case WRITER_INSPECTION_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_INSPECTION_GRANT
          || receipt.getSync() || parent.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes();
    case WRITER_DRAINED_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.WRITER_FREEZE_GRANT
          || receipt.getSync() || parent.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes()
          || !java.util.Arrays.equals(receipt.getContentDigest(), parent.getContentDigest());
    case RETIREMENT_STATUS_RECEIPT:
      return parent.getPurpose() != DatacenterAsyncProof.Purpose.RETIREMENT_STATUS_GRANT
          || receipt.getSync()
          || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes();
    case RETIREMENT_STATE_RECEIPT:
      required = DatacenterAsyncProof.Purpose.RETIREMENT_INSPECTION_GRANT;
      sameContent = false; // STATE fingerprint, not the inspection's DATA hash.
      break;
    case RETIREMENT_RECLAIMED_RECEIPT:
      required = DatacenterAsyncProof.Purpose.RETIREMENT_RECLAIM_GRANT;
      break;
    case RETIREMENT_CANCELLED_RECEIPT:
      required = DatacenterAsyncProof.Purpose.RETIREMENT_CANCEL_GRANT;
      break;
    case RETIREMENT_QUARANTINED_RECEIPT:
      required = DatacenterAsyncProof.Purpose.RETIREMENT_QUARANTINE_GRANT;
      break;
    case DELIVERY_FINALIZED_RECEIPT:
      required = DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT;
      break;
    case DELIVERY_PREFIX_RECEIPT:
      required = DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT;
      break;
    default:
      return !parent.getPurpose().isWriteGrant() && !parent.getPurpose().isRepairGrant()
          && !parent.getPurpose().isSourceInspectionGrant();
    }
    return parent.getPurpose() != required || !receipt.getSync()
        || receipt.getBlock().getNumBytes() != parent.getBlock().getNumBytes()
        || (sameContent && !java.util.Arrays.equals(receipt.getContentDigest(),
            parent.getContentDigest()));
  }

  private byte[] generateBoundAsyncReceipt(DatacenterAsyncProof.Claims receipt,
      VerifiedAsyncProof grant, long notAfterMs, DatacenterAsyncProof.Purpose expected)
      throws IOException {
    if (isMaster || receipt == null || grant == null
        || invalidBoundReceiptRole(receipt, grant, expected)
        || receipt.getPurpose() != expected || !grant.getClaims().getPurpose().isGrant()
        || (expected.isFinalizedReceipt() && !grant.getClaims().getPurpose().isWriteGrant()
            && !grant.getClaims().getPurpose().isSourceInspectionGrant())
        || receipt.getPurpose().isIntentBound() != grant.getClaims().getPurpose().isIntentBound()
        || !java.util.Arrays.equals(receipt.getAuthorityDigest(),
            grant.getClaims().getAuthorityDigest())
        || !receipt.getBlock().getBlockPoolId().equals(blockPoolId)) {
      throw new IOException("Receipt requires a worker and verified write grant");
    }
    // Bind even a server-local Verified object to THIS manager's keys and clock;
    // a pool manager may have been replaced since the initial verification.
    grant = verifyDatacenterAsyncProof(grant.proof.toBytes(), grant.getClaims().getPurpose());
    grant.requireScope(receipt.getFileId(), receipt.getBlock(), receipt.getEpoch(),
        receipt.getOperation(), receipt.getContractDigest(), receipt.getTargets().get(0), false);
    if (grant.getClaims().getSync() && !receipt.getSync()) {
      throw new IOException("Receipt cannot weaken grant sync requirement");
    }
    final BlockKey key;
    final long lifetime;
    synchronized (this) {
      key = allKeys.get(grant.proof.getKeyId());
      lifetime = tokenLifetime;
    }
    long now = timer.now();
    if (key == null || lifetime <= 0 || now < 0) {
      throw new IOException("No live grant-issuer key for receipt");
    }
    long nativeExpiry = now > Long.MAX_VALUE - lifetime ? Long.MAX_VALUE : now + lifetime;
    long expiry = Math.min(Math.min(notAfterMs, grant.getExpiresAt()),
        Math.min(nativeExpiry, key.getExpiryDate()));
    DatacenterAsyncProof unsigned = new DatacenterAsyncProof(receipt, key.getKeyId(), now,
        expiry, null);
    byte[] signed = new DatacenterAsyncProof(receipt, key.getKeyId(), now, expiry,
        asyncMac(unsigned, key)).toBytes();
    grant.requireScope(receipt.getFileId(), receipt.getBlock(), receipt.getEpoch(),
        receipt.getOperation(), receipt.getContractDigest(), receipt.getTargets().get(0), false);
    if (expiry <= timer.now()) {
      throw new IOException("Receipt expired while signing");
    }
    return signed;
  }

  /**
   * Explicit purpose and complete-frame MAC check; no legacy-token fallback.
   * DN registration/storage/version/epoch and current inventory checks are still
   * required by native callers. An expired receipt is not fresh evidence.
   */
  public VerifiedAsyncProof verifyDatacenterAsyncProof(byte[] bytes,
      DatacenterAsyncProof.Purpose expected) throws IOException {
    DatacenterAsyncProof proof = DatacenterAsyncProof.fromBytes(bytes);
    if (expected == null || proof.getClaims().getPurpose() != expected || blockPoolId == null
        || !blockPoolId.equals(proof.getClaims().getBlock().getBlockPoolId())) {
      throw new InvalidToken("Async proof purpose or block pool mismatch");
    }
    final BlockKey key;
    synchronized (this) {
      key = allKeys.get(proof.getKeyId());
    }
    long now = timer.now();
    if (key == null || now < 0) {
      throw new InvalidToken("Unknown key or expired/future async proof");
    }
    if (!MessageDigest.isEqual(asyncMac(proof, key), proof.signature())) {
      throw new InvalidToken("Invalid async proof signature");
    }
    AsyncProofWindow window = new AsyncProofWindow(proof.getIssuedAt(),
        proof.getExpiresAt(), key.getExpiryDate(), asyncClockSkewMs);
    window.requireLive(timer);
    return new VerifiedAsyncProof(proof, timer, window);
  }

  /** MAC-valid bootstrap witness; still not a continuing write lease. */
  public static final class VerifiedAsyncAuthority {
    private final DatacenterAsyncAuthorityProof proof;
    private final Timer clock;
    private final AsyncProofWindow window;
    private VerifiedAsyncAuthority(DatacenterAsyncAuthorityProof proof, Timer clock,
        AsyncProofWindow window) {
      this.proof = proof;
      this.clock = clock;
      this.window = window;
    }
    public long getEpoch() {
      return proof.getEpoch();
    }
    public long getSyncedTxId() {
      return proof.getSyncedTxId();
    }
    public long getExpiresAt() {
      return window.expires;
    }
    public void requireScope(String pool, String datanode, String challenge) throws InvalidToken {
      window.requireLive(clock);
      if (!proof.getBlockPoolId().equals(pool) || !proof.getDatanodeUuid().equals(datanode)
          || !proof.getChallenge().equals(challenge)) {
        throw new InvalidToken("Authority witness expired or belongs to another DN incarnation");
      }
    }
  }

  /** Only a native NN caller AFTER fresh majority confirmation may issue this witness. */
  public byte[] generateDatacenterAsyncAuthorityProof(String datanode, String challenge,
      long epoch, long syncedTxId, long notAfterMs) throws IOException {
    final BlockKey key;
    final long lifetime;
    synchronized (this) {
      key = currentKey;
      lifetime = tokenLifetime;
    }
    long now = timer.now();
    if (!isMaster || key == null || lifetime <= 0 || notAfterMs <= now || now < 0) {
      throw new IOException("No master authority key or live deadline");
    }
    long duration = Math.min(lifetime, DatacenterAsyncAuthorityProof.MAX_LIFETIME_MS);
    long maxExpiry = now > Long.MAX_VALUE - duration ? Long.MAX_VALUE : now + duration;
    long expiry = Math.min(notAfterMs, Math.min(maxExpiry, key.getExpiryDate()));
    DatacenterAsyncAuthorityProof unsigned = new DatacenterAsyncAuthorityProof(blockPoolId,
        datanode, challenge, epoch, syncedTxId, key.getKeyId(), now, expiry, null);
    DatacenterAsyncAuthorityProof signed = new DatacenterAsyncAuthorityProof(blockPoolId,
        datanode, challenge, epoch, syncedTxId, key.getKeyId(), now, expiry,
        asyncMac(unsigned.signingBytes(), key));
    byte[] encoded = signed.toBytes();
    if (timer.now() >= expiry) {
      throw new IOException("Authority witness expired during signing");
    }
    return encoded;
  }

  public VerifiedAsyncAuthority verifyDatacenterAsyncAuthorityProof(byte[] bytes)
      throws IOException {
    DatacenterAsyncAuthorityProof proof = DatacenterAsyncAuthorityProof.fromBytes(bytes);
    final BlockKey key;
    synchronized (this) {
      key = allKeys.get(proof.getKeyId());
    }
    if (!proof.getBlockPoolId().equals(blockPoolId) || key == null
        || !MessageDigest.isEqual(asyncMac(proof.signingBytes(), key), proof.signature())) {
      throw new InvalidToken("Invalid/expired async authority witness");
    }
    AsyncProofWindow window = new AsyncProofWindow(proof.getIssuedAt(),
        proof.getExpiresAt(), key.getExpiryDate(), asyncClockSkewMs);
    VerifiedAsyncAuthority result = new VerifiedAsyncAuthority(proof, timer, window);
    result.requireScope(blockPoolId, proof.getDatanodeUuid(), proof.getChallenge());
    return result;
  }

  /** Generate an block token for current user */
  public Token<BlockTokenIdentifier> generateToken(ExtendedBlock block,
      EnumSet<BlockTokenIdentifier.AccessMode> modes,
      StorageType[] storageTypes, String[] storageIds) throws IOException {
    UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
    String userID = (ugi == null ? null : ugi.getShortUserName());
    return generateToken(userID, block, modes, storageTypes, storageIds);
  }

  /** Generate a block token for a specified user */
  public Token<BlockTokenIdentifier> generateToken(String userId,
      ExtendedBlock block, EnumSet<BlockTokenIdentifier.AccessMode> modes,
      StorageType[] storageTypes, String[] storageIds) {
    if (modes != null && (modes.contains(BlockTokenIdentifier.AccessMode.READ_AT_CUT)
        || modes.contains(BlockTokenIdentifier.AccessMode.ASYNC_TRANSPORT))) {
      throw new IllegalArgumentException("Use the dedicated capped capability issuer");
    }
    BlockTokenIdentifier id = new BlockTokenIdentifier(userId, block
        .getBlockPoolId(), block.getBlockId(), modes, storageTypes,
        storageIds, useProto);
    if (shouldWrapQOP) {
      String qop = Server.getAuxiliaryPortEstablishedQOP();
      if (qop != null) {
        id.setHandshakeMsg(qop.getBytes(StandardCharsets.UTF_8));
      }
    }
    return new Token<BlockTokenIdentifier>(id, this);
  }

  /** SASL credential only;NN caller must separately authorize/commit the bound write intent. */
  public Token<BlockTokenIdentifier> generateDatacenterAsyncTransportToken(String user,
      DatacenterAsyncPipelineIntent intent, long notAfterMs) throws IOException {
    if (!isMaster || user == null || user.isEmpty() || intent == null
        || !intent.getCapacity().getBlockPoolId().equals(blockPoolId)) {
      throw new IOException("Transport credential requires native NN and pipeline identity");
    }
    BlockKey key;
    long lifetime;
    synchronized (this) {
      key = currentKey;
      lifetime = tokenLifetime;
    }
    long now = timer.now();
    if (key == null || lifetime <= 0 || notAfterMs <= now || now < 0) {
      throw new IOException("No live key/deadline for async transport");
    }
    long duration = Math.min(lifetime, DatacenterAsyncAuthorityProof.MAX_LIFETIME_MS);
    long nativeExpiry = now > Long.MAX_VALUE - duration ? Long.MAX_VALUE : now + duration;
    long expiry = Math.min(notAfterMs, Math.min(nativeExpiry, key.getExpiryDate()));
    if (expiry <= now) {
      throw new IOException("Async transport signing key/deadline expired");
    }
    String[] storages = intent.getMembers().stream().map(DatacenterAsyncPipelineIntent.Member
        ::getStorageId).toArray(String[]::new);
    BlockTokenIdentifier id = new BlockTokenIdentifier(user, blockPoolId,
        intent.getCapacity().getBlockId(),
        EnumSet.of(BlockTokenIdentifier.AccessMode.ASYNC_TRANSPORT),
        null, storages, true); // New-role transport uses a strictly bounded protobuf frame.
    id.setExpiryDate(expiry);
    id.setKeyId(key.getKeyId());
    if (shouldWrapQOP) {
      String qop = Server.getAuxiliaryPortEstablishedQOP();
      if (qop != null) {
        id.setHandshakeMsg(qop.getBytes(StandardCharsets.UTF_8));
      }
    }
    byte[] bytes = id.getBytes();
    BlockTokenIdentifier.decodeAsyncTransport(bytes);
    byte[] password = createPassword(bytes, key.getKey());
    if (timer.now() >= expiry) {
      throw new IOException("Async transport credential expired during signing");
    }
    return new Token<BlockTokenIdentifier>(bytes, password, id.getKind(), new Text());
  }

  /** Authenticate the new transport role;not a data-write or IPC authorization. */
  public BlockTokenIdentifier verifyDatacenterAsyncTransportToken(Token<BlockTokenIdentifier> token,
      ExtendedBlock block, String storage) throws IOException {
    if (token == null || block == null || storage == null || storage.isEmpty()
        || !token.getKind().equals(new BlockTokenIdentifier().getKind())
        || token.getPassword() == null || token.getPassword().length == 0
        || token.getPassword().length > 1024) {
      throw new InvalidToken("Invalid async transport credential");
    }
    BlockTokenIdentifier id = BlockTokenIdentifier.decodeAsyncTransport(token.getIdentifier());
    checkAccess(id, null, block, BlockTokenIdentifier.AccessMode.ASYNC_TRANSPORT,
        null, new String[]{storage});
    if (!MessageDigest.isEqual(retrievePassword(id), token.getPassword())) {
      throw new InvalidToken("Async transport password mismatch");
    }
    return id;
  }

  /**
   * Issue an exclusive exact-version capability without changing the manager's
   * global token lifetime. The caller supplies the already capped absolute
   * session/proof/credential deadline (including its clock-skew margin).
   * This does not itself admit an autonomous session or expose a data operation.
   */
  public Token<BlockTokenIdentifier> generateAutonomousReadToken(String principal,
      ExtendedBlock block, long notAfterMs) throws IOException {
    BlockTokenIdentifier id = BlockTokenIdentifier.forAutonomousRead(principal, block);
    BlockKey key;
    long lifetime;
    synchronized (this) {
      key = currentKey;
      lifetime = tokenLifetime;
    }
    long now = timer.now();
    if (key == null || lifetime <= 0 || notAfterMs <= now) {
      throw new IOException("No live key/deadline for autonomous read token");
    }
    long nativeExpiry = now > Long.MAX_VALUE - lifetime ? Long.MAX_VALUE : now + lifetime;
    long expiry = Math.min(notAfterMs, Math.min(nativeExpiry, key.getExpiryDate()));
    if (expiry <= now) {
      throw new IOException("Autonomous read signing key or deadline expired");
    }
    id.setExpiryDate(expiry);
    id.setKeyId(key.getKeyId());
    if (shouldWrapQOP) {
      String qop = Server.getAuxiliaryPortEstablishedQOP();
      if (qop != null) {
        id.setHandshakeMsg(qop.getBytes(StandardCharsets.UTF_8));
      }
    }
    byte[] bytes = id.getBytes();
    byte[] password = createPassword(bytes, key.getKey());
    if (expiry <= timer.now()) {
      throw new IOException("Autonomous read deadline expired while signing");
    }
    return new Token<BlockTokenIdentifier>(bytes, password, id.getKind(), new Text());
  }

  /**
   * Check if access should be allowed. userID is not checked if null. This
   * method doesn't check if token password is correct. It should be used only
   * when token password has already been verified (e.g., in the RPC layer).
   *
   * Some places need to check the access using StorageTypes and for other
   * places the StorageTypes is not relevant.
   */
  public void checkAccess(BlockTokenIdentifier id, String userId,
      ExtendedBlock block, BlockTokenIdentifier.AccessMode mode,
      StorageType[] storageTypes, String[] storageIds) throws InvalidToken {
    checkAccess(id, userId, block, mode);
    if (ArrayUtils.isNotEmpty(storageTypes)) {
      checkAccess(id.getStorageTypes(), storageTypes, "StorageTypes");
    }
    if (ArrayUtils.isNotEmpty(storageIds)) {
      checkAccess(id.getStorageIds(), storageIds, "StorageIDs");
    }
  }

  /**
   * Check if access should be allowed. userID is not checked if null. This
   * method doesn't check if token password is correct. It should be used only
   * when token password has already been verified (e.g., in the RPC layer).
   *
   * Some places need to check the access using StorageTypes and for other
   * places the StorageTypes is not relevant.
   */
  public void checkAccess(BlockTokenIdentifier id, String userId,
      ExtendedBlock block, BlockTokenIdentifier.AccessMode mode,
      StorageType[] storageTypes) throws InvalidToken {
    checkAccess(id, userId, block, mode);
    if (ArrayUtils.isNotEmpty(storageTypes)) {
      checkAccess(id.getStorageTypes(), storageTypes, "StorageTypes");
    }
  }

  public void checkAccess(BlockTokenIdentifier id, String userId,
      ExtendedBlock block, BlockTokenIdentifier.AccessMode mode)
      throws InvalidToken {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Checking access for user=" + userId + ", block=" + block
          + ", access mode=" + mode + " using " + id);
    }
    if (userId != null && !userId.equals(id.getUserId())) {
      throw new InvalidToken("Block token with " + id
          + " doesn't belong to user " + userId);
    }
    if (!id.getBlockPoolId().equals(block.getBlockPoolId())) {
      throw new InvalidToken("Block token with " + id
          + " doesn't apply to block " + block);
    }
    if (id.getBlockId() != block.getBlockId()) {
      throw new InvalidToken("Block token with " + id
          + " doesn't apply to block " + block);
    }
    if (isExpired(id.getExpiryDate())) {
      throw new InvalidToken("Block token with " + id
          + " is expired.");
    }
    if (!id.getAccessModes().contains(mode)) {
      throw new InvalidToken("Block token with " + id
          + " doesn't have " + mode + " permission");
    }
    if (id.isAsyncTransport() && (mode != BlockTokenIdentifier.AccessMode.ASYNC_TRANSPORT
        || id.getAccessModes().size() != 1)) {
      throw new InvalidToken("Async transport credential does not authorize data operations");
    }
    if (id.isAutonomousRead() && (Time.now() >= id.getExpiryDate()
        || mode != BlockTokenIdentifier.AccessMode.READ_AT_CUT
        || id.getAccessModes().size() != 1
        || id.getReadAtCutGenerationStamp() < 0 || id.getReadAtCutLength() < 0
        || id.getReadAtCutGenerationStamp() != block.getGenerationStamp()
        || id.getReadAtCutLength() != block.getNumBytes())) {
      throw new InvalidToken("Autonomous block token version or operation mismatch");
    }
  }

  /**
   * Check if the requested values can be satisfied with the values in the
   * BlockToken. This is intended for use with StorageTypes and StorageIDs.
   *
   * The current node can only verify that one of the storage [Type|ID] is
   * available. The rest will be on different nodes.
   */
  public static <T> void checkAccess(T[] candidates, T[] requested, String msg)
      throws InvalidToken {
    if (ArrayUtils.isEmpty(requested)) {
      throw new InvalidToken("The request has no " + msg + ". "
          + "This is probably a configuration error.");
    }
    if (ArrayUtils.isEmpty(candidates)) {
      return;
    }

    Multiset<T> c = HashMultiset.create(Arrays.asList(candidates));

    for (T req : requested) {
      if (!c.remove(req)) {
        throw new InvalidToken("Block token with " + msg + " "
            + Arrays.toString(candidates)
            + " not valid for access with " + msg + " "
            + Arrays.toString(requested));
      }
    }
  }

  /** Check if access should be allowed. userID is not checked if null */
  public void checkAccess(Token<BlockTokenIdentifier> token, String userId,
      ExtendedBlock block, BlockTokenIdentifier.AccessMode mode,
      StorageType[] storageTypes, String[] storageIds) throws InvalidToken {
    BlockTokenIdentifier id = new BlockTokenIdentifier();
    try {
      id.readFields(new DataInputStream(new ByteArrayInputStream(token
          .getIdentifier())));
    } catch (IOException e) {
      throw new InvalidToken(
          "Unable to de-serialize block token identifier for user=" + userId
              + ", block=" + block + ", access mode=" + mode);
    }
    checkAccess(id, userId, block, mode, storageTypes, storageIds);
    if (!MessageDigest.isEqual(retrievePassword(id), token.getPassword())) {
      throw new InvalidToken("Block token with " + id
          + " doesn't have the correct token password");
    }
  }

  /** Check if access should be allowed. userID is not checked if null */
  public void checkAccess(Token<BlockTokenIdentifier> token, String userId,
      ExtendedBlock block, BlockTokenIdentifier.AccessMode mode)
      throws InvalidToken {
    BlockTokenIdentifier id = new BlockTokenIdentifier();
    try {
      id.readFields(new DataInputStream(new ByteArrayInputStream(token
          .getIdentifier())));
    } catch (IOException e) {
      throw new InvalidToken(
          "Unable to de-serialize block token identifier for user=" + userId
              + ", block=" + block + ", access mode=" + mode);
    }
    checkAccess(id, userId, block, mode);
    if (!MessageDigest.isEqual(retrievePassword(id), token.getPassword())) {
      throw new InvalidToken("Block token with " + id
          + " doesn't have the correct token password");
    }
  }

  private static boolean isExpired(long expiryDate) {
    return Time.now() > expiryDate;
  }

  /**
   * check if a token is expired. for unit test only. return true when token is
   * expired, false otherwise
   */
  static boolean isTokenExpired(Token<BlockTokenIdentifier> token)
      throws IOException {
    ByteArrayInputStream buf = new ByteArrayInputStream(token.getIdentifier());
    DataInputStream in = new DataInputStream(buf);
    long expiryDate = WritableUtils.readVLong(in);
    return isExpired(expiryDate);
  }

  /** set token lifetime. */
  public void setTokenLifetime(long tokenLifetime) {
    this.tokenLifetime = tokenLifetime;
  }

  /**
   * Create an empty block token identifier
   *
   * @return a newly created empty block token identifier
   */
  @Override
  public BlockTokenIdentifier createIdentifier() {
    return new BlockTokenIdentifier();
  }

  /**
   * Create a new password/secret for the given block token identifier.
   *
   * @param identifier
   *          the block token identifier
   * @return token password/secret
   */
  @Override
  protected byte[] createPassword(BlockTokenIdentifier identifier) {
    if (identifier.isAutonomousRead() || identifier.isAsyncTransport()) {
      throw new IllegalArgumentException("Capability requires a dedicated capped issuer");
    }
    BlockKey key = null;
    synchronized (this) {
      key = currentKey;
    }
    if (key == null) {
      throw new IllegalStateException("currentKey hasn't been initialized.");
    }
    identifier.setExpiryDate(timer.now() + tokenLifetime);
    identifier.setKeyId(key.getKeyId());
    if (LOG.isDebugEnabled()) {
      LOG.debug("Generating block token for " + identifier);
    }
    return createPassword(identifier.getBytes(), key.getKey());
  }

  /**
   * Look up the token password/secret for the given block token identifier.
   *
   * @param identifier
   *          the block token identifier to look up
   * @return token password/secret as byte[]
   * @throws InvalidToken
   */
  @Override
  public byte[] retrievePassword(BlockTokenIdentifier identifier)
      throws InvalidToken {
    if (identifier.isAsyncTransport() && identifier.getAccessModes().size() != 1) {
      throw new InvalidToken("Mixed async transport/data permissions are invalid");
    }
    if (isExpired(identifier.getExpiryDate())) {
      throw new InvalidToken("Block token with " + identifier
          + " is expired.");
    }
    BlockKey key = null;
    synchronized (this) {
      key = allKeys.get(identifier.getKeyId());
    }
    if (key == null) {
      throw new InvalidToken("Can't re-compute password for "
          + identifier + ", since the required block key (keyID="
          + identifier.getKeyId() + ") doesn't exist.");
    }
    return createPassword(identifier.getBytes(), key.getKey());
  }

  /**
   * Generate a data encryption key for this block pool, using the current
   * BlockKey.
   *
   * @return a data encryption key which may be used to encrypt traffic
   *         over the DataTransferProtocol
   */
  public DataEncryptionKey generateDataEncryptionKey() {
    byte[] nonce = new byte[8];
    nonceGenerator.nextBytes(nonce);
    BlockKey key = null;
    synchronized (this) {
      key = currentKey;
    }
    byte[] encryptionKey = createPassword(nonce, key.getKey());
    return new DataEncryptionKey(key.getKeyId(), blockPoolId, nonce,
        encryptionKey, timer.now() + tokenLifetime,
        encryptionAlgorithm);
  }

  /**
   * Recreate an encryption key based on the given key id and nonce.
   *
   * @param keyId identifier of the secret key used to generate the encryption key.
   * @param nonce random value used to create the encryption key
   * @return the encryption key which corresponds to this (keyId, blockPoolId, nonce)
   * @throws InvalidEncryptionKeyException
   */
  public byte[] retrieveDataEncryptionKey(int keyId, byte[] nonce)
      throws InvalidEncryptionKeyException {
    BlockKey key = null;
    synchronized (this) {
      key = allKeys.get(keyId);
      if (key == null) {
        throw new InvalidEncryptionKeyException("Can't re-compute encryption key"
            + " for nonce, since the required block key (keyID=" + keyId
            + ") doesn't exist. Current key: " + currentKey.getKeyId());
      }
    }
    return createPassword(nonce, key.getKey());
  }

  public BlockKey getCurrentKey() {
    return currentKey;
  }

  @VisibleForTesting
  public synchronized void setKeyUpdateIntervalForTesting(long millis) {
    this.keyUpdateInterval = millis;
  }

  @VisibleForTesting
  public void clearAllKeysForTesting() {
    allKeys.clear();
  }

  @VisibleForTesting
  public synchronized boolean hasKey(int keyId) {
    BlockKey key = allKeys.get(keyId);
    return key != null;
  }

  @VisibleForTesting
  public synchronized int getSerialNoForTesting() {
    return serialNo;
  }

}
