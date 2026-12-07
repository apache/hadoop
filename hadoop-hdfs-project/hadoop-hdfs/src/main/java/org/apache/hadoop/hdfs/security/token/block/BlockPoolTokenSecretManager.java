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
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier.AccessMode;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;

import org.apache.hadoop.classification.VisibleForTesting;
import org.apache.hadoop.fs.StorageType;

/**
 * Manages a {@link BlockTokenSecretManager} per block pool. Routes the requests
 * given a block pool Id to corresponding {@link BlockTokenSecretManager}
 */
public class BlockPoolTokenSecretManager extends
    SecretManager<BlockTokenIdentifier> {
  
  private final Map<String, BlockTokenSecretManager> map =
      new ConcurrentHashMap<>();

  /**
   * Add a block pool Id and corresponding {@link BlockTokenSecretManager} to map
   * @param bpid block pool Id
   * @param secretMgr {@link BlockTokenSecretManager}
   */
  public void addBlockPool(String bpid, BlockTokenSecretManager secretMgr) {
    map.put(bpid, secretMgr);
  }

  @VisibleForTesting
  public BlockTokenSecretManager get(String bpid) {
    BlockTokenSecretManager secretMgr = map.get(bpid);
    if (secretMgr == null) {
      throw new IllegalArgumentException(
          "Block pool " + bpid + " is not found");
    }
    return secretMgr;
  }
  
  public boolean isBlockPoolRegistered(String bpid) {
    return map.containsKey(bpid);
  }

  /** Cryptographic async verification, separate from ordinary IPC/data token access. */
  public BlockTokenSecretManager.VerifiedAsyncProof verifyDatacenterAsyncProof(String pool,
      byte[] bytes, DatacenterAsyncProof.Purpose expected) throws IOException {
    BlockTokenSecretManager manager = map.get(pool);
    if (manager == null) {
      throw new IOException("No block keys registered for async proof pool");
    }
    return manager.verifyDatacenterAsyncProof(bytes, expected);
  }

  /** Sign server-owned claims only after the native caller's physical/authority checks. */
  public byte[] generateDatacenterAsyncProof(DatacenterAsyncProof.Claims claims, long deadline)
      throws IOException {
    if (claims == null) {
      throw new IOException("Missing async proof claims");
    }
    BlockTokenSecretManager manager = map.get(claims.getBlock().getBlockPoolId());
    if (manager == null) {
      throw new IOException("No block keys registered for async receipt pool");
    }
    return manager.generateDatacenterAsyncProof(claims, deadline);
  }

  /** Receipt signing follows the verified grant issuer, not the DN's incidental current key. */
  public byte[] generateDatacenterAsyncReceipt(DatacenterAsyncProof.Claims receipt,
      BlockTokenSecretManager.VerifiedAsyncProof grant, long deadline) throws IOException {
    if (receipt == null) {
      throw new IOException("Missing native receipt facts");
    }
    BlockTokenSecretManager manager = map.get(receipt.getBlock().getBlockPoolId());
    if (manager == null) {
      throw new IOException("No registered receipt block pool");
    }
    return manager.generateDatacenterAsyncReceipt(receipt, grant, deadline);
  }

  public byte[] generateDatacenterAsyncPrefixReceipt(DatacenterAsyncProof.Claims receipt,
      BlockTokenSecretManager.VerifiedAsyncProof grant, long deadline) throws IOException {
    if (receipt == null) {
      throw new IOException("Missing native prefix facts");
    }
    BlockTokenSecretManager manager = map.get(receipt.getBlock().getBlockPoolId());
    if (manager == null) {
      throw new IOException("No registered prefix receipt pool");
    }
    return manager.generateDatacenterAsyncPrefixReceipt(receipt, grant, deadline);
  }

  public BlockTokenIdentifier verifyDatacenterAsyncTransportToken(String pool,
      Token<BlockTokenIdentifier> token, ExtendedBlock block, String storage) throws IOException {
    BlockTokenSecretManager manager = map.get(pool);
    if (manager == null) {
      throw new IOException("No registered async transport pool");
    }
    return manager.verifyDatacenterAsyncTransportToken(token, block, storage);
  }

  /** Explicit pool-bound authority witness verification, not IPC authentication. */
  public BlockTokenSecretManager.VerifiedAsyncAuthority verifyDatacenterAsyncAuthorityProof(
      String pool, byte[] bytes) throws IOException {
    BlockTokenSecretManager manager = map.get(pool);
    if (manager == null) {
      throw new IOException("No block keys registered for async authority pool");
    }
    return manager.verifyDatacenterAsyncAuthorityProof(bytes);
  }

  /** Return an empty BlockTokenIdentifer */
  @Override
  public BlockTokenIdentifier createIdentifier() {
    return new BlockTokenIdentifier();
  }

  @Override
  public byte[] createPassword(BlockTokenIdentifier identifier) {
    return get(identifier.getBlockPoolId()).createPassword(identifier);
  }

  @Override
  public byte[] retrievePassword(BlockTokenIdentifier identifier)
      throws InvalidToken {
    return get(identifier.getBlockPoolId()).retrievePassword(identifier);
  }

  /** DataNode IPC cannot authenticate a data-transfer-only autonomous capability. */
  public SecretManager<BlockTokenIdentifier> clientRpcVerifier() {
    return new SecretManager<BlockTokenIdentifier>() {
      @Override
      public BlockTokenIdentifier createIdentifier() {
        return new BlockTokenIdentifier();
      }

      @Override
      protected byte[] createPassword(BlockTokenIdentifier identifier) {
        if (identifier.isAutonomousRead() || identifier.isAsyncTransport()) {
          throw new IllegalArgumentException("Data-transfer capability is not an IPC credential");
        }
        return BlockPoolTokenSecretManager.this.createPassword(identifier);
      }

      @Override
      public byte[] retrievePassword(BlockTokenIdentifier identifier) throws InvalidToken {
        if (identifier.isAutonomousRead() || identifier.isAsyncTransport()) {
          throw new InvalidToken("Data-transfer capability cannot authenticate DataNode IPC");
        }
        return BlockPoolTokenSecretManager.this.retrievePassword(identifier);
      }
    };
  }

  /**
   * See {@link BlockTokenSecretManager#checkAccess(BlockTokenIdentifier,
   *                String, ExtendedBlock, BlockTokenIdentifier.AccessMode,
   *                StorageType[], String[])}
   */
  public void checkAccess(BlockTokenIdentifier id, String userId,
      ExtendedBlock block, AccessMode mode,
      StorageType[] storageTypes, String[] storageIds)
      throws InvalidToken {
    get(block.getBlockPoolId()).checkAccess(id, userId, block, mode,
        storageTypes, storageIds);
  }

  /**
   * See {@link BlockTokenSecretManager#checkAccess(BlockTokenIdentifier,
   * String, ExtendedBlock, BlockTokenIdentifier.AccessMode,
   * StorageType[])}
   */
  public void checkAccess(BlockTokenIdentifier id, String userId,
      ExtendedBlock block, AccessMode mode, StorageType[] storageTypes)
      throws InvalidToken {
    get(block.getBlockPoolId()).checkAccess(id, userId, block, mode,
        storageTypes);
  }

  /**
   * See {@link BlockTokenSecretManager#checkAccess(BlockTokenIdentifier,
   * String, ExtendedBlock, BlockTokenIdentifier.AccessMode)}.
   */
  public void checkAccess(BlockTokenIdentifier id, String userId,
                          ExtendedBlock block, AccessMode mode)
      throws InvalidToken {
    get(block.getBlockPoolId()).checkAccess(id, userId, block, mode);
  }

  /**
   * See {@link BlockTokenSecretManager#checkAccess(Token, String,
   *                ExtendedBlock, BlockTokenIdentifier.AccessMode)}.
   */
  public void checkAccess(Token<BlockTokenIdentifier> token,
      String userId, ExtendedBlock block, AccessMode mode)
      throws InvalidToken {
    get(block.getBlockPoolId()).checkAccess(token, userId, block, mode);
  }

  /**
   * See {@link BlockTokenSecretManager#checkAccess(Token, String,
   *                ExtendedBlock, BlockTokenIdentifier.AccessMode,
   *                StorageType[], String[])}
   */
  public void checkAccess(Token<BlockTokenIdentifier> token,
      String userId, ExtendedBlock block, AccessMode mode,
      StorageType[] storageTypes, String[] storageIds)
      throws InvalidToken {
    get(block.getBlockPoolId()).checkAccess(token, userId, block, mode,
        storageTypes, storageIds);
  }

  /**
   * See {@link BlockTokenSecretManager#addKeys(ExportedBlockKeys)}.
   */
  public void addKeys(String bpid, ExportedBlockKeys exportedKeys,
      boolean updateCurrentKey) throws IOException {
    get(bpid).addKeys(exportedKeys, updateCurrentKey);
  }

  /**
   * See {@link BlockTokenSecretManager#generateToken(ExtendedBlock, EnumSet,
   *  StorageType[], String[])}.
   */
  public Token<BlockTokenIdentifier> generateToken(ExtendedBlock b,
      EnumSet<AccessMode> of, StorageType[] storageTypes, String[] storageIds)
      throws IOException {
    return get(b.getBlockPoolId()).generateToken(b, of, storageTypes,
        storageIds);
  }
  
  @VisibleForTesting
  public void clearAllKeysForTesting() {
    for (BlockTokenSecretManager btsm : map.values()) {
      btsm.clearAllKeysForTesting();
    }
  }

  public DataEncryptionKey generateDataEncryptionKey(String blockPoolId) {
    return get(blockPoolId).generateDataEncryptionKey();
  }
  
  public byte[] retrieveDataEncryptionKey(int keyId, String blockPoolId,
      byte[] nonce) throws IOException {
    return get(blockPoolId).retrieveDataEncryptionKey(keyId, nonce);
  }
}
