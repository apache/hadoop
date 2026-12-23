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
package org.apache.hadoop.hdfs;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import org.apache.hadoop.fs.ReadOption;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.hdfs.client.AutonomousReadInputStream;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.io.ByteBufferPool;

/** DFSInputStream API bridge; all data operations stay on the fixed autonomous cut. */
final class AutonomousDFSInputStream extends DFSInputStream {
  private final AutonomousReadInputStream autonomous;

  AutonomousDFSInputStream(DFSClient client, String path, AutonomousReadInputStream stream)
      throws IOException {
    // Complete immutable metadata avoids a legacy NN/last-block RPC in the superclass constructor.
    super(client, path, true, new LocatedBlocks(stream.getFileLength(), false,
        Collections.emptyList(), null, true, null, null));
    autonomous = stream;
  }

  @Override
  public synchronized int read() throws IOException {
    byte[] one = new byte[1];
    return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
  }

  @Override
  public synchronized int read(byte[] bytes, int offset, int length) throws IOException {
    int count = autonomous.read(bytes, offset, length);
    if (count > 0) {
      pos += count;
      readStatistics.addRemoteBytes(count);
    }
    return count;
  }

  @Override
  public synchronized int read(long position, byte[] bytes, int offset, int length)
      throws IOException {
    int count = autonomous.read(position, bytes, offset, length);
    if (count > 0) {
      readStatistics.addRemoteBytes(count);
    }
    return count;
  }

  @Override
  public synchronized int read(ByteBuffer buffer) throws IOException {
    if (buffer.isReadOnly()) {
      throw new java.nio.ReadOnlyBufferException();
    }
    byte[] bytes = new byte[Math.min(buffer.remaining(), 65536)];
    int count = read(bytes, 0, bytes.length);
    if (count > 0) {
      buffer.put(bytes, 0, count);
    }
    return count;
  }

  @Override
  public synchronized int read(long position, ByteBuffer buffer) throws IOException {
    if (buffer.isReadOnly()) {
      throw new java.nio.ReadOnlyBufferException();
    }
    byte[] bytes = new byte[Math.min(buffer.remaining(), 65536)];
    int count = read(position, bytes, 0, bytes.length);
    if (count > 0) {
      buffer.put(bytes, 0, count);
    }
    return count;
  }

  @Override
  public synchronized void seek(long target) throws IOException {
    autonomous.seek(target);
    pos = target;
  }

  @Override
  public synchronized long getPos() {
    return pos;
  }

  @Override
  public synchronized boolean seekToNewSource(long target) throws IOException {
    seek(target);
    return false;
  }

  @Override
  public synchronized int available() throws IOException {
    // Validates stream close state; this metadata query issues no permission or DN operation.
    return (int) Math.min(Integer.MAX_VALUE, getFileLength() - autonomous.getPos());
  }

  @Override
  public synchronized void close() throws IOException {
    closed.set(true);
    autonomous.close();
  }

  @Override
  public List<LocatedBlock> getAllBlocks() throws IOException {
    throw new IOException("Autonomous streams expose no reusable legacy block locations");
  }

  @Override
  public synchronized void setReadahead(Long value) throws IOException {
    throw new IOException("Autonomous stream readahead is not supported");
  }

  @Override
  public synchronized void setDropBehind(Boolean value) throws IOException {
    throw new IOException("Autonomous stream drop-behind is not supported");
  }

  @Override
  public synchronized ByteBuffer read(ByteBufferPool pool, int length, EnumSet<ReadOption> options)
      throws IOException {
    throw new IOException("Autonomous zero-copy/checksum-bypass reads are not supported");
  }

  @Override
  public synchronized void releaseBuffer(ByteBuffer buffer) {
    throw new IllegalArgumentException("Autonomous stream has no enhanced read buffers");
  }

  @Override
  public synchronized void unbuffer() {
    try {
      autonomous.unbuffer();
    } catch (IOException failure) {
      try {
        close();
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw new java.io.UncheckedIOException(failure);
    }
  }

  @Override
  public boolean hasCapability(String capability) {
    return StreamCapabilities.UNBUFFER.equalsIgnoreCase(capability)
        || StreamCapabilities.READBYTEBUFFER.equalsIgnoreCase(capability)
        || StreamCapabilities.PREADBYTEBUFFER.equalsIgnoreCase(capability);
  }
}
