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
import java.util.EnumSet;
import org.apache.hadoop.hdfs.client.AutonomousReadInputStream;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Adapter must never consult the legacy metadata/data path. */
public class TestAutonomousDFSInputStream {
  @Test
  public void testDelegationAndUnsupportedOptionsWithoutLegacyRpc() throws Exception {
    DFSClient client = mock(DFSClient.class);
    when(client.getConf()).thenReturn(new org.apache.hadoop.hdfs.client.impl.DfsClientConf(
        new HdfsConfiguration()));
    ClientProtocol namenode = mock(ClientProtocol.class);
    when(client.getNamenode()).thenReturn(namenode);
    var source = mock(AutonomousReadInputStream.class);
    when(source.getFileLength()).thenReturn(17L);
    when(source.read(any(byte[].class), anyInt(), anyInt())).thenAnswer(call -> {
      byte[] bytes = call.getArgument(0);
      int offset = call.getArgument(1);
      bytes[offset] = 23;
      return 1;
    });
    try (var stream = new AutonomousDFSInputStream(client, "/file", source)) {
      var wrapped = new org.apache.hadoop.hdfs.client.HdfsDataInputStream(stream);
      assertSame(stream, wrapped.getWrappedStream());
      assertEquals(17, wrapped.getVisibleLength());
      assertEquals(23, stream.read());
      assertEquals(1, stream.getPos());
      ByteBuffer bytes = ByteBuffer.allocateDirect(3);
      assertEquals(1, stream.read(bytes));
      assertEquals(23, bytes.get(0));
      stream.seek(7);
      assertEquals(7, stream.getPos());
      verify(source).seek(7);
      assertTrue(stream.hasCapability("in:readbytebuffer"));
      assertFalse(stream.hasCapability("in:readahead"));
      assertThrows(IOException.class, stream::getAllBlocks);
      assertThrows(IOException.class, () -> stream.setReadahead(1L));
      assertThrows(IOException.class, () -> stream.setDropBehind(true));
      assertThrows(IOException.class, () -> stream.read(null, 1, EnumSet.noneOf(
          org.apache.hadoop.fs.ReadOption.class)));
      verifyNoInteractions(namenode);
    }
    verify(source).close();
  }
}
