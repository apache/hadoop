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
package org.apache.hadoop.hdfs.protocol;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;

/** Detached one-block descriptor tied to one boot/cookie/cut; not an ordinary read token. */
@InterfaceAudience.Private
public final class AutonomousReadBlock {
  private final AutonomousReadSession session;
  private final long fileId;
  private final long fileLength;
  private final long offset;
  private final String datacenter;
  private final LocatedBlock block;

  public AutonomousReadBlock(AutonomousReadSession session, long fileId, long fileLength,
      long offset, String datacenter, LocatedBlock block) throws IOException {
    if (session == null || fileId <= 0 || fileLength < 0 || offset < 0
        || datacenter == null || datacenter.isEmpty() || datacenter.length() > 128) {
      throw new IOException("Invalid autonomous block descriptor scope");
    }
    if (block == null) {
      if (offset < fileLength) {
        throw new IOException("Missing autonomous block before EOF");
      }
    } else {
      ExtendedBlock version = block.getBlock();
      if (offset >= fileLength || version == null || block.isStriped() || block.isCorrupt()
          || version.getNumBytes() <= 0 || block.getStartOffset() < 0
          || block.getStartOffset() > offset
          || version.getNumBytes() > fileLength - block.getStartOffset()
          || offset - block.getStartOffset() >= version.getNumBytes()
          || !session.getBlockPoolId().equals(version.getBlockPoolId())
          || block.getLocations().length == 0 || block.getBlockToken() == null) {
        throw new IOException("Invalid autonomous located block/range");
      }
      BlockTokenIdentifier token = new BlockTokenIdentifier();
      token.readFields(new DataInputStream(new ByteArrayInputStream(
          block.getBlockToken().getIdentifier())));
      if (!token.isAutonomousRead() || token.getAccessModes().size() != 1
          || !session.getBlockPoolId().equals(token.getBlockPoolId())
          || version.getBlockId() != token.getBlockId()
          || version.getGenerationStamp() != token.getReadAtCutGenerationStamp()
          || version.getNumBytes() != token.getReadAtCutLength() || token.getExpiryDate() <= 0) {
        throw new IOException("Autonomous located block lacks its exact-version capability");
      }
    }
    this.session = session;
    this.fileId = fileId;
    this.fileLength = fileLength;
    this.offset = offset;
    this.datacenter = datacenter;
    this.block = block;
  }

  public AutonomousReadSession getSession() {
    return session;
  }

  public long getFileId() {
    return fileId;
  }

  public long getFileLength() {
    return fileLength;
  }

  public long getOffset() {
    return offset;
  }

  public String getDatacenter() {
    return datacenter;
  }

  public LocatedBlock getBlock() {
    return block;
  }
}
