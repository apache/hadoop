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
package org.apache.hadoop.hdfs.client;

import java.io.EOFException;
import java.io.IOException;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.BlockReader;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.protocol.AutonomousReadSession;

/**
 * Sequential file read at one session/cut. Only one DN block operation is open.
 * The stream owns its block reader, not the caller's logical session. Seeking
 * closes the current operation; the next operation requires live admission. No
 * speculative next-block acquisition, implicit renewal or strict-mode fallback.
 */
@InterfaceAudience.Private
public final class AutonomousReadInputStream extends FSInputStream {
  private final AutonomousReadSessionClient client;
  private final String path;
  private final String datacenter;
  private final int timeoutMs;
  private final AutonomousReadBlock initial;
  private final Runnable onClose;
  private long position;
  private long blockEnd;
  private BlockReader reader;
  private boolean closed;
  private boolean initialUsed;

  AutonomousReadInputStream(AutonomousReadSessionClient client, String path,
      String datacenter, int timeoutMs) throws IOException {
    this(client, path, datacenter, timeoutMs, () -> { });
  }

  AutonomousReadInputStream(AutonomousReadSessionClient client, String path,
      String datacenter, int timeoutMs, Runnable onClose) throws IOException {
    this.onClose = onClose;
    if (timeoutMs <= 0) {
      throw new IOException("Positive autonomous data transport timeout required");
    }
    this.client = client;
    this.path = path;
    this.datacenter = datacenter;
    this.timeoutMs = timeoutMs;
    initial = client.getBlock(path, 0, datacenter);
  }

  @Override
  public synchronized int read() throws IOException {
    byte[] single = new byte[1];
    return read(single, 0, 1) < 0 ? -1 : single[0] & 0xff;
  }

  @Override
  public synchronized int read(byte[] bytes, int offset, int length) throws IOException {
    if (bytes == null) {
      throw new NullPointerException("bytes");
    }
    if (offset < 0 || length < 0 || offset > bytes.length - length) {
      throw new IndexOutOfBoundsException();
    }
    if (closed) {
      throw new IOException("Autonomous file stream is closed");
    }
    if (length == 0) {
      return 0;
    }
    if (position == initial.getFileLength()) {
      return -1;
    }
    try {
      if (reader == null) {
        AutonomousReadBlock next = !initialUsed && position == 0 ? initial
            : client.getBlock(path, position, datacenter);
        initialUsed = true;
        requireSameFile(next);
        // openBlock checks current TTL/scope. Once started, this block operation
        // may finish; the next operation must pass admission again.
        reader = client.openBlock(next, timeoutMs);
        blockEnd = next.getBlock().getStartOffset() + next.getBlock().getBlock().getNumBytes();
      }
      int count = reader.read(bytes, offset, (int) Math.min(length, blockEnd - position));
      if (count <= 0) {
        throw new EOFException("Autonomous block ended before its confirmed length");
      }
      position += count;
      if (position == blockEnd) {
        reader.close();
        reader = null;
      }
      return count;
    } catch (IOException failure) {
      try {
        close();
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private void requireSameFile(AutonomousReadBlock next) throws IOException {
    AutonomousReadSession expected = initial.getSession();
    AutonomousReadSession supplied = next.getSession();
    if (next.getFileId() != initial.getFileId()
        || next.getFileLength() != initial.getFileLength() || next.getOffset() != position
        || !expected.getBlockPoolId().equals(supplied.getBlockPoolId())
        || !expected.getServerBootId().equals(supplied.getServerBootId())
        || !expected.getHandle().equals(supplied.getHandle())
        || expected.getConfirmedTxId() != supplied.getConfirmedTxId()
        || expected.getWriterEpoch() != supplied.getWriterEpoch()) {
      throw new IOException("Autonomous stream cannot change file identity or session/cut");
    }
  }

  @Override
  public synchronized int read(long target, byte[] bytes, int offset, int length)
      throws IOException {
    validatePositionedReadArgs(target, bytes, offset, length);
    if (offset < 0) {
      throw new IndexOutOfBoundsException();
    }
    if (closed) {
      throw new IOException("Autonomous file stream is closed");
    }
    if (length == 0) {
      return 0;
    }
    if (target >= initial.getFileLength()) {
      return -1;
    }
    long saved = position;
    IOException primary = null;
    try {
      seek(target);
      return read(bytes, offset, length);
    } catch (IOException failure) {
      primary = failure;
      throw failure;
    } finally {
      // Unlike FSInputStream's generic fallback, never swallow premature EOF
      // from an admitted block, or mask its error by seeking a failed stream.
      if (!closed) {
        try {
          seek(saved);
        } catch (IOException restore) {
          if (primary != null) {
            primary.addSuppressed(restore);
          } else {
            throw restore;
          }
        }
      }
    }
  }

  @Override
  public synchronized long getPos() throws IOException {
    if (closed) {
      throw new IOException("Autonomous file stream is closed");
    }
    return position;
  }

  @Override
  public synchronized void seek(long target) throws IOException {
    if (closed) {
      throw new IOException("Autonomous file stream is closed");
    }
    if (target < 0 || target > initial.getFileLength()) {
      throw new EOFException("Seek outside the confirmed autonomous file length");
    }
    if (target != position) {
      if (reader != null) {
        try {
          reader.close();
        } finally {
          reader = null;
        }
      }
      initialUsed = true;
      position = target;
    }
  }

  @Override
  public synchronized boolean seekToNewSource(long target) throws IOException {
    seek(target);
    return false;
  }

  boolean owns(AutonomousReadSessionClient owner) {
    return client == owner;
  }

  public long getFileLength() {
    return initial.getFileLength();
  }

  /** Drop an admitted operation; a subsequent read must pass admission again. */
  public synchronized void unbuffer() throws IOException {
    initialUsed = true;
    if (reader != null) {
      try {
        reader.close();
      } finally {
        reader = null;
      }
    }
  }

  @Override
  public synchronized void close() throws IOException {
    if (!closed) {
      closed = true;
      try {
        unbuffer();
      } finally {
        onClose.run();
      }
    }
  }
}
