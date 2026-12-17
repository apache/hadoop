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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.io.DataOutputBuffer;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native edit decoding/replay boundaries, not a namespace or network mock. */
public class TestAutonomousReadEditBatch {
  private static final class Source extends EditLogBackupInputStream {
    private boolean closed;

    private Source(byte[] bytes, int version) throws IOException {
      super("native-test-edits");
      setBytes(bytes, version);
    }

    @Override
    public void close() throws IOException {
      closed = true;
      super.close();
    }
  }

  private Source source(int version, long... txids) throws IOException {
    DataOutputBuffer out = new DataOutputBuffer();
    FSEditLogOp.Writer writer = new FSEditLogOp.Writer(out);
    FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(
        new FSEditLogOp.OpInstanceCache());
    for (long txid : txids) {
      op.reset();
      op.setTransactionId(txid);
      op.setInodeId(100 + txid);
      op.setPath("/dir" + txid);
      op.setTimestamp(txid);
      op.setPermissionStatus(PermissionStatus.createImmutable("user", "group",
          new FsPermission((short) 0750)));
      writer.writeOp(op, version);
    }
    return new Source(Arrays.copyOf(out.getData(), out.getLength()), version);
  }

  private AutonomousReadEditBatch fetch(Collection<EditLogInputStream> sources,
      long target) throws IOException {
    return AutonomousReadEditBatch.fetch(sources, 0, target, 10, 65536, 8192, 1000);
  }

  @Test
  public void testNativeVersionsReusableOperationsAndExactStop() throws Exception {
    for (int version : new int[]{-67, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION}) {
      Source first = source(version, 1, 2);
      Source second = source(version, 3, 4);
      Source unused = source(version, 5);
      try (AutonomousReadEditBatch batch = fetch(Arrays.asList(first, second, unused), 3)) {
        assertTrue(first.closed && second.closed && unused.closed);
        assertEquals(0, batch.getBaseTxId());
        assertEquals(3, batch.getTargetTxId());
        assertEquals(3, batch.getTransactionCount());
        List<Long> txids = new ArrayList<>();
        for (EditLogInputStream stream : batch.claimStreams()) {
          assertEquals(version, stream.getVersion(true));
          for (FSEditLogOp op; (op = stream.readOp()) != null;) {
            txids.add(op.getTransactionId());
            assertEquals("/dir" + op.getTransactionId(), ((FSEditLogOp.MkdirOp) op).path);
          }
          assertNull(stream.readOp());
        }
        assertEquals(Arrays.asList(1L, 2L, 3L), txids);
        assertThrows(IOException.class, batch::claimStreams);
      }
    }
  }

  @Test
  public void testIncompleteGapDuplicateAndCorruptNeverProduceBatch() throws Exception {
    for (long[] ids : new long[][]{{1}, {1, 3}, {1, 1}, {2, 3}}) {
      Source source = source(-67, ids);
      assertThrows(IOException.class, () -> fetch(Collections.singletonList(source), 3));
      assertTrue(source.closed);
    }
    Source source = source(-67, 1, 2, 3);
    DataOutputBuffer out = new DataOutputBuffer();
    FSEditLogOp.Writer writer = new FSEditLogOp.Writer(out);
    for (FSEditLogOp op; (op = source.readOp()) != null;) {
      writer.writeOp(op, -67);
    }
    byte[] bytes = Arrays.copyOf(out.getData(), out.getLength());
    bytes[bytes.length - 1] ^= 1;
    Source corrupt = new Source(bytes, -67);
    assertThrows(IOException.class, () -> fetch(Collections.singletonList(corrupt), 3));
    assertTrue(corrupt.closed);
    source.close();
  }

  @Test
  public void testResourceVersionAndCooperativeBudgetLimits() throws Exception {
    Source source = source(-67, 1, 2, 3);
    assertThrows(IOException.class, () -> AutonomousReadEditBatch.fetch(
        Collections.singletonList(source), 0, 3, 2, 65536, 8192, 1000));
    assertTrue(source.closed);
    Source small = source(-67, 1, 2, 3);
    assertThrows(IOException.class, () -> AutonomousReadEditBatch.fetch(
        Collections.singletonList(small), 0, 3, 10, 80, 80, 1000));
    assertTrue(small.closed);
    Source old = source(-67, 1);
    old.setBytes(new byte[0], -55);
    assertThrows(IOException.class, () -> fetch(Collections.singletonList(old), 1));
    assertTrue(old.closed);
    Source interrupted = source(-67, 1);
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedIOException.class,
          () -> fetch(Collections.singletonList(interrupted), 1));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertTrue(interrupted.closed);
    Source late = source(-67, 1);
    AtomicLong clock = new AtomicLong();
    assertThrows(IOException.class, () -> AutonomousReadEditBatch.fetch(
        Collections.singletonList(late), 0, 1, 10, 65536, 8192, 2,
        clock::getAndIncrement));
    assertTrue(late.closed);
  }
}
