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
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Optional;

import org.apache.hadoop.classification.VisibleForTesting;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.AccessModeProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.BlockTokenSecretProto;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;

@InterfaceAudience.Private
public class BlockTokenIdentifier extends TokenIdentifier {
  static final Text KIND_NAME = new Text("HDFS_BLOCK_TOKEN");

  public enum AccessMode {
    READ, WRITE, COPY, REPLACE, READ_AT_CUT, ASYNC_TRANSPORT
  }

  private static final int AUTONOMOUS_MAX_BYTES = 65536;
  private static final byte AUTONOMOUS_FENCE_KEY = -88;
  private static final byte[] AUTONOMOUS_MAGIC =
      "HDFS-READ-AT-CUT/1\0".getBytes(StandardCharsets.US_ASCII);

  private long expiryDate;
  private int keyId;
  private String userId;
  private String blockPoolId;
  private long blockId;
  private final EnumSet<AccessMode> modes;
  private StorageType[] storageTypes;
  private String[] storageIds;
  private boolean useProto;
  private Long readAtCutGenerationStamp;
  private Long readAtCutLength;
  private byte[] handshakeMsg;

  private byte [] cache;

  public BlockTokenIdentifier() {
    this(null, null, 0, EnumSet.noneOf(AccessMode.class), null, null,
        false);
  }

  public BlockTokenIdentifier(String userId, String bpid, long blockId,
      EnumSet<AccessMode> modes, StorageType[] storageTypes,
      String[] storageIds, boolean useProto) {
    this.cache = null;
    this.userId = userId;
    this.blockPoolId = bpid;
    this.blockId = blockId;
    this.modes = modes == null ? EnumSet.noneOf(AccessMode.class) : modes;
    this.storageTypes = Optional.ofNullable(storageTypes)
                                .orElse(StorageType.EMPTY_ARRAY);
    this.storageIds = Optional.ofNullable(storageIds)
                              .orElse(new String[0]);
    this.useProto = useProto;
    this.handshakeMsg = new byte[0];
  }

  /** Separate capability: exact finalized version and finite expiry are enforced downstream. */
  public static BlockTokenIdentifier forAutonomousRead(String user, ExtendedBlock block) {
    if (user == null || user.isEmpty() || block == null || block.getBlockPoolId() == null
        || block.getBlockPoolId().isEmpty() || block.getGenerationStamp() < 0
        || block.getNumBytes() < 0) {
      throw new IllegalArgumentException("Autonomous token requires principal and block version");
    }
    BlockTokenIdentifier id = new BlockTokenIdentifier(user, block.getBlockPoolId(),
        block.getBlockId(), EnumSet.of(AccessMode.READ_AT_CUT), null, null, true);
    id.readAtCutGenerationStamp = block.getGenerationStamp();
    id.readAtCutLength = block.getNumBytes();
    return id;
  }

  public static final int MAX_ASYNC_TRANSPORT_BYTES = 16 * 1024;

  /** Strict protobuf-only transport role parser;decoding is NOT password verification. */
  public static BlockTokenIdentifier decodeAsyncTransport(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_ASYNC_TRANSPORT_BYTES) {
      throw new IOException("Invalid bounded async transport identifier");
    }
    BlockTokenSecretProto p = BlockTokenSecretProto.parseFrom(bytes);
    if (!p.getUnknownFields().asMap().isEmpty() || !p.hasExpiryDate() || p.getExpiryDate() <= 0
        || !p.hasKeyId() || p.getKeyId() < 0 || !p.hasUserId() || !p.hasBlockPoolId()
        || !p.hasBlockId() || p.getBlockId() == 0 || p.getModesCount() != 1
        || p.getModes(0) != AccessModeProto.ASYNC_TRANSPORT || p.getStorageTypesCount() != 0
        || p.getStorageIdsCount() == 0 || p.getStorageIdsCount() > DatacenterAsyncProof.MAX_TARGETS
        || !p.getUserIdBytes().isValidUtf8() || !p.getBlockPoolIdBytes().isValidUtf8()
        || p.getHandshakeSecret().size() > 1024 || p.hasReadAtCutGenerationStamp()
        || p.hasReadAtCutLength() || !Arrays.equals(bytes, p.toByteArray())) {
      throw new IOException("Unsupported async transport identifier shape/role/encoding");
    }
    DatacenterAsyncProof.requireText(p.getUserId());
    DatacenterAsyncProof.requireText(p.getBlockPoolId());
    for (int i = 0; i < p.getStorageIdsCount(); i++) {
      if (!p.getStorageIdsBytes(i).isValidUtf8()) {
        throw new IOException("Invalid async transport storage text");
      }
      DatacenterAsyncProof.requireText(p.getStorageIds(i));
    }
    BlockTokenIdentifier result = new BlockTokenIdentifier();
    // Shape and byte/count bounds above precede the native identifier decoder.
    result.readFields(new DataInputStream(new ByteArrayInputStream(bytes)));
    return result;
  }

  /** Handshake credential only;no data operation or DataNode IPC permission. */
  public boolean isAsyncTransport() {
    return modes.contains(AccessMode.ASYNC_TRANSPORT);
  }

  public boolean isAutonomousRead() {
    return modes.contains(AccessMode.READ_AT_CUT);
  }

  public long getReadAtCutGenerationStamp() {
    return readAtCutGenerationStamp == null ? -1 : readAtCutGenerationStamp;
  }

  public long getReadAtCutLength() {
    return readAtCutLength == null ? -1 : readAtCutLength;
  }

  private void validateAutonomousRead() throws IOException {
    if (isAutonomousRead()) {
      if (!useProto || modes.size() != 1 || getReadAtCutGenerationStamp() < 0
          || getReadAtCutLength() < 0) {
        throw new IOException("Invalid autonomous block token constraints");
      }
    } else if (readAtCutGenerationStamp != null || readAtCutLength != null) {
      throw new IOException("Autonomous block constraints require exclusive READ_AT_CUT");
    }
  }

  @Override
  public Text getKind() {
    return KIND_NAME;
  }

  @Override
  public UserGroupInformation getUser() {
    if (isAutonomousRead() || userId == null || "".equals(userId)) {
      String user = blockPoolId + ":" + Long.toString(blockId);
      return UserGroupInformation.createRemoteUser(user);
    }
    return UserGroupInformation.createRemoteUser(userId);
  }

  public long getExpiryDate() {
    return expiryDate;
  }

  public void setExpiryDate(long expiryDate) {
    this.cache = null;
    this.expiryDate = expiryDate;
  }

  public int getKeyId() {
    return this.keyId;
  }

  public void setKeyId(int keyId) {
    this.cache = null;
    this.keyId = keyId;
  }

  public String getUserId() {
    return userId;
  }

  public String getBlockPoolId() {
    return blockPoolId;
  }

  public long getBlockId() {
    return blockId;
  }

  public EnumSet<AccessMode> getAccessModes() {
    return modes;
  }

  public StorageType[] getStorageTypes(){
    return storageTypes;
  }

  public String[] getStorageIds(){
    return storageIds;
  }

  public byte[] getHandshakeMsg() {
    return handshakeMsg;
  }

  public void setHandshakeMsg(byte[] bytes) {
    cache = null; // invalidate the cache
    handshakeMsg = bytes;
  }

  @Override
  public String toString() {
    return "block_token_identifier (expiryDate=" + this.getExpiryDate()
        + ", keyId=" + this.getKeyId() + ", userId=" + this.getUserId()
        + ", blockPoolId=" + this.getBlockPoolId()
        + ", blockId=" + this.getBlockId() + ", access modes="
        + this.getAccessModes() + ", storageTypes= "
        + Arrays.toString(this.getStorageTypes()) + ", storageIds= "
        + Arrays.toString(this.getStorageIds()) + ")";
  }

  static boolean isEqual(Object a, Object b) {
    return a == null ? b == null : a.equals(b);
  }

  @Override
  public boolean equals(Object obj) {
    if (obj == this) {
      return true;
    }
    if (obj instanceof BlockTokenIdentifier) {
      BlockTokenIdentifier that = (BlockTokenIdentifier) obj;
      return this.expiryDate == that.expiryDate && this.keyId == that.keyId
          && isEqual(this.userId, that.userId)
          && isEqual(this.blockPoolId, that.blockPoolId)
          && this.blockId == that.blockId
          && isEqual(this.readAtCutGenerationStamp, that.readAtCutGenerationStamp)
          && isEqual(this.readAtCutLength, that.readAtCutLength)
          && isEqual(this.modes, that.modes)
          && Arrays.equals(this.storageTypes, that.storageTypes)
          && Arrays.equals(this.storageIds, that.storageIds);
    }
    return false;
  }

  @Override
  public int hashCode() {
    return (int) expiryDate ^ keyId ^ (int) blockId ^ modes.hashCode()
        ^ (readAtCutGenerationStamp == null ? 0 : readAtCutGenerationStamp.hashCode())
        ^ (readAtCutLength == null ? 0 : readAtCutLength.hashCode())
        ^ (userId == null ? 0 : userId.hashCode())
        ^ (blockPoolId == null ? 0 : blockPoolId.hashCode())
        ^ (storageTypes == null ? 0 : Arrays.hashCode(storageTypes))
        ^ (storageIds == null ? 0 : Arrays.hashCode(storageIds));
  }

  /**
   * readFields peeks at the first byte of the DataInput and determines if it
   * was written using WritableUtils ("Legacy") or Protobuf. We can do this
   * because we know the first field is the Expiry date.
   *
   * In the case of the legacy buffer, the expiry date is a VInt, so the size
   * (which should always be &gt;1) is encoded in the first byte - which is
   * always negative due to this encoding. However, there are sometimes null
   * BlockTokenIdentifier written so we also need to handle the case there
   * the first byte is also 0.
   *
   * In the case of protobuf, the first byte is a type tag for the expiry date
   * which is written as <code>field_number &lt;&lt; 3 | wire_type</code>.
   * So as long as the field_number  is less than 16, but also positive, then
   * we know we have a Protobuf.
   *
   * @param in <code>DataInput</code> to deserialize this object from.
   * @throws IOException
   */
  @Override
  public void readFields(DataInput in) throws IOException {
    this.cache = null;

    final DataInputStream dis = (DataInputStream)in;
    if (!dis.markSupported()) {
      throw new IOException("Could not peek first byte.");
    }

    // this.cache should be assigned the raw bytes from the input data for
    // upgrading compatibility. If we won't mutate fields and call getBytes()
    // for something (e.g retrieve password), we should return the raw bytes
    // instead of serializing the instance self fields to bytes, because we may
    // lose newly added fields which we can't recognize
    dis.mark(Integer.MAX_VALUE);
    int first = dis.read();
    int second = dis.read();
    dis.reset();
    if (first == 0 && second == (AUTONOMOUS_FENCE_KEY & 0xff)) {
      try (DataOutputBuffer bounded = new DataOutputBuffer()) {
        byte[] part = new byte[4096];
        int count;
        while ((count = dis.read(part, 0,
            Math.min(part.length, AUTONOMOUS_MAX_BYTES + 1 - bounded.getLength()))) >= 0) {
          if (bounded.getLength() + count > AUTONOMOUS_MAX_BYTES) {
            throw new IOException("Oversized autonomous block capability");
          }
          bounded.write(part, 0, count);
        }
        this.cache = Arrays.copyOf(bounded.getData(), bounded.getLength());
      }
      readAutonomousFence(cache);
      return;
    }
    this.cache = IOUtils.readFullyToByteArray(dis);
    dis.reset();

    dis.mark(1);
    final byte firstByte = dis.readByte();
    dis.reset();
    if (firstByte <= 0) {
      readFieldsLegacy(dis);
    } else {
      readFieldsProtobuf(dis);
    }
    if (isAutonomousRead()) {
      throw new IOException("Autonomous block tokens require the transport fence");
    }
  }

  /**
   * Old readers see an expired non-user token. Only new readers unwrap the
   * bounded inner capability; the native signature covers the WHOLE envelope.
   */
  private void readAutonomousFence(byte[] bytes) throws IOException {
    if (bytes.length > AUTONOMOUS_MAX_BYTES) {
      throw new IOException("Oversized autonomous block capability");
    }
    DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes));
    if (WritableUtils.readVLong(input) != 0
        || WritableUtils.readVInt(input) != AUTONOMOUS_FENCE_KEY || input.readInt() != -1) {
      throw new IOException("Invalid autonomous block transport fence");
    }
    int poolSize = input.readInt();
    if (poolSize <= 0 || poolSize > 256 || poolSize > input.available()) {
      throw new IOException("Invalid autonomous block pool scope");
    }
    byte[] poolBytes = new byte[poolSize];
    input.readFully(poolBytes);
    String pool = new String(poolBytes, StandardCharsets.UTF_8);
    if (!Arrays.equals(poolBytes, pool.getBytes(StandardCharsets.UTF_8))) {
      throw new IOException("Invalid autonomous block pool encoding");
    }
    long outerBlock = WritableUtils.readVLong(input);
    if (WritableUtils.readVInt(input) != 0 || WritableUtils.readVInt(input) != 0
        || WritableUtils.readVInt(input) != 0) {
      throw new IOException("Autonomous transport fence cannot carry ordinary privileges");
    }
    int payloadSize = WritableUtils.readVInt(input);
    if (payloadSize <= AUTONOMOUS_MAGIC.length || payloadSize != input.available()) {
      throw new IOException("Invalid autonomous capability envelope length");
    }
    byte[] magic = new byte[AUTONOMOUS_MAGIC.length];
    input.readFully(magic);
    if (!Arrays.equals(magic, AUTONOMOUS_MAGIC)) {
      throw new IOException("Unsupported autonomous capability envelope version");
    }
    readFieldsProtobuf(input);
    if (!isAutonomousRead() || !pool.equals(blockPoolId) || outerBlock != blockId) {
      throw new IOException("Autonomous inner and outer scope mismatch");
    }
  }

  private void writeAutonomousFence(DataOutput out) throws IOException {
    validateAutonomousRead();
    byte[] pool = blockPoolId == null ? new byte[0]
        : blockPoolId.getBytes(StandardCharsets.UTF_8);
    byte[] inner = PBHelperClient.convert(this).toByteArray();
    if (pool.length == 0 || pool.length > 256 || inner.length > AUTONOMOUS_MAX_BYTES - 512) {
      throw new IOException("Oversized autonomous block scope/capability");
    }
    try (DataOutputBuffer framed = new DataOutputBuffer()) {
      WritableUtils.writeVLong(framed, 0);
      WritableUtils.writeVInt(framed, AUTONOMOUS_FENCE_KEY);
      WritableUtils.writeString(framed, null);
      WritableUtils.writeString(framed, blockPoolId);
      WritableUtils.writeVLong(framed, blockId);
      WritableUtils.writeVInt(framed, 0); // No ordinary modes.
      WritableUtils.writeVInt(framed, 0); // No storage types.
      WritableUtils.writeVInt(framed, 0); // No storage IDs.
      WritableUtils.writeVInt(framed, AUTONOMOUS_MAGIC.length + inner.length);
      framed.write(AUTONOMOUS_MAGIC);
      framed.write(inner);
      if (framed.getLength() > AUTONOMOUS_MAX_BYTES) {
        throw new IOException("Oversized autonomous capability envelope");
      }
      out.write(framed.getData(), 0, framed.getLength());
    }
  }

  @VisibleForTesting
  void readFieldsLegacy(DataInput in) throws IOException {
    modes.clear();
    readAtCutGenerationStamp = null;
    readAtCutLength = null;
    expiryDate = WritableUtils.readVLong(in);
    keyId = WritableUtils.readVInt(in);
    userId = WritableUtils.readString(in);
    blockPoolId = WritableUtils.readString(in);
    blockId = WritableUtils.readVLong(in);
    int length = WritableUtils.readVIntInRange(in, 0,
        AccessMode.class.getEnumConstants().length);
    for (int i = 0; i < length; i++) {
      modes.add(WritableUtils.readEnum(in, AccessMode.class));
    }

    try {
      length = WritableUtils.readVInt(in);
      StorageType[] readStorageTypes = new StorageType[length];
      for (int i = 0; i < length; i++) {
        readStorageTypes[i] = WritableUtils.readEnum(in, StorageType.class);
      }
      storageTypes = readStorageTypes;

      length = WritableUtils.readVInt(in);
      String[] readStorageIds = new String[length];
      for (int i = 0; i < length; i++) {
        readStorageIds[i] = WritableUtils.readString(in);
      }
      storageIds = readStorageIds;

      int handshakeMsgLen = WritableUtils.readVInt(in);
      if (handshakeMsgLen != 0) {
        handshakeMsg = new byte[handshakeMsgLen];
        in.readFully(handshakeMsg);
      }
    } catch (EOFException eof) {
      // If the NameNode is on a version before HDFS-6708 and HDFS-9807, then
      // the block token won't have storage types or storage IDs. For backward
      // compatibility, swallow the EOF that we get when we try to read those
      // fields. Same for the handshake secret field from HDFS-14611.
    }

    useProto = false;
    validateAutonomousRead();
  }

  @VisibleForTesting
  void readFieldsProtobuf(DataInput in) throws IOException {
    modes.clear();
    readAtCutGenerationStamp = null;
    readAtCutLength = null;
    BlockTokenSecretProto blockTokenSecretProto =
        BlockTokenSecretProto.parseFrom((DataInputStream)in);
    expiryDate = blockTokenSecretProto.getExpiryDate();
    keyId = blockTokenSecretProto.getKeyId();
    if (blockTokenSecretProto.hasUserId()) {
      userId = blockTokenSecretProto.getUserId();
    } else {
      userId = null;
    }
    if (blockTokenSecretProto.hasBlockPoolId()) {
      blockPoolId = blockTokenSecretProto.getBlockPoolId();
    } else {
      blockPoolId = null;
    }
    blockId = blockTokenSecretProto.getBlockId();
    for (int i = 0; i < blockTokenSecretProto.getModesCount(); i++) {
      AccessModeProto accessModeProto = blockTokenSecretProto.getModes(i);
      modes.add(PBHelperClient.convert(accessModeProto));
    }

    storageTypes = blockTokenSecretProto.getStorageTypesList().stream()
        .map(PBHelperClient::convertStorageType)
        .toArray(StorageType[]::new);
    storageIds = blockTokenSecretProto.getStorageIdsList().stream()
        .toArray(String[]::new);
    useProto = true;
    if (blockTokenSecretProto.hasReadAtCutGenerationStamp()) {
      readAtCutGenerationStamp = blockTokenSecretProto.getReadAtCutGenerationStamp();
    }
    if (blockTokenSecretProto.hasReadAtCutLength()) {
      readAtCutLength = blockTokenSecretProto.getReadAtCutLength();
    }
    validateAutonomousRead();

    if(blockTokenSecretProto.hasHandshakeSecret()) {
      handshakeMsg = blockTokenSecretProto
          .getHandshakeSecret().toByteArray();
    } else {
      handshakeMsg = new byte[0];
    }
  }

  @Override
  public void write(DataOutput out) throws IOException {
    if (isAutonomousRead()) {
      writeAutonomousFence(out);
    } else if (useProto) {
      writeProtobuf(out);
    } else {
      writeLegacy(out);
    }
  }

  @VisibleForTesting
  void writeLegacy(DataOutput out) throws IOException {
    if (isAutonomousRead() || readAtCutGenerationStamp != null || readAtCutLength != null) {
      throw new IOException("Autonomous block tokens require protobuf encoding");
    }
    WritableUtils.writeVLong(out, expiryDate);
    WritableUtils.writeVInt(out, keyId);
    WritableUtils.writeString(out, userId);
    WritableUtils.writeString(out, blockPoolId);
    WritableUtils.writeVLong(out, blockId);
    WritableUtils.writeVInt(out, modes.size());
    for (AccessMode aMode : modes) {
      WritableUtils.writeEnum(out, aMode);
    }
    if (storageTypes != null) {
      WritableUtils.writeVInt(out, storageTypes.length);
      for (StorageType type : storageTypes) {
        WritableUtils.writeEnum(out, type);
      }
    }
    if (storageIds != null) {
      WritableUtils.writeVInt(out, storageIds.length);
      for (String id : storageIds) {
        WritableUtils.writeString(out, id);
      }
    }
    if (handshakeMsg != null && handshakeMsg.length > 0) {
      WritableUtils.writeVInt(out, handshakeMsg.length);
      out.write(handshakeMsg);
    }
  }

  @VisibleForTesting
  void writeProtobuf(DataOutput out) throws IOException {
    validateAutonomousRead();
    BlockTokenSecretProto secret = PBHelperClient.convert(this);
    out.write(secret.toByteArray());
  }

  @Override
  public byte[] getBytes() {
    if(cache == null) cache = super.getBytes();

    return cache;
  }

  @InterfaceAudience.Private
  public static class Renewer extends Token.TrivialRenewer {
    @Override
    protected Text getKind() {
      return KIND_NAME;
    }
  }
}
