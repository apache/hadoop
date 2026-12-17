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
package org.apache.hadoop.fs.cosn;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link ByteBufferInputStream}.
 */
public class TestByteBufferInputStream {

  private static byte[] randomBytes(int size) {
    byte[] data = new byte[size];
    new Random(20107L).nextBytes(data);
    return data;
  }

  @Test
  public void testBulkRead() throws IOException {
    byte[] data = randomBytes(64 * 1024);
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(data));
    byte[] result = new byte[data.length];
    // smaller than the data, so that several bulk reads are needed
    byte[] chunk = new byte[1000];
    int total = 0;
    int bytesRead;
    while ((bytesRead = in.read(chunk, 0, chunk.length)) != -1) {
      System.arraycopy(chunk, 0, result, total, bytesRead);
      total += bytesRead;
    }
    assertEquals(data.length, total);
    assertArrayEquals(data, result);
    assertEquals(0, in.available());
    assertEquals(-1, in.read(chunk, 0, chunk.length));
    assertEquals(-1, in.read());
  }

  @Test
  public void testBulkReadWithOffset() throws IOException {
    byte[] data = randomBytes(16);
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(data));
    byte[] buf = new byte[32];
    // the request is larger than what remains: a short read is returned
    assertEquals(data.length, in.read(buf, 8, 24));
    assertArrayEquals(new byte[8], Arrays.copyOfRange(buf, 0, 8));
    assertArrayEquals(data, Arrays.copyOfRange(buf, 8, 24));
    assertArrayEquals(new byte[8], Arrays.copyOfRange(buf, 24, 32));
  }

  @Test
  public void testBulkReadMixedWithSingleByteRead() throws IOException {
    byte[] data = randomBytes(10);
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(data));
    assertEquals(data[0] & 0xFF, in.read());
    byte[] buf = new byte[4];
    assertEquals(4, in.read(buf, 0, 4));
    assertArrayEquals(Arrays.copyOfRange(data, 1, 5), buf);
    assertEquals(data[5] & 0xFF, in.read());
    assertEquals(4, in.available());
  }

  @Test
  public void testBulkReadMarkAndReset() throws IOException {
    byte[] data = randomBytes(100);
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(data));
    byte[] buf = new byte[40];
    assertEquals(40, in.read(buf, 0, 40));
    in.mark(0);
    assertEquals(40, in.read(buf, 0, 40));
    assertArrayEquals(Arrays.copyOfRange(data, 40, 80), buf);
    in.reset();
    Arrays.fill(buf, (byte) 0);
    assertEquals(40, in.read(buf, 0, 40));
    assertArrayEquals(Arrays.copyOfRange(data, 40, 80), buf);
  }

  @Test
  public void testBulkReadZeroLength() throws IOException {
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(randomBytes(4)));
    assertEquals(0, in.read(new byte[4], 0, 0));
    assertEquals(4, in.available());
    // a zero length read at the end of the stream still returns 0
    assertEquals(4, in.read(new byte[4], 0, 4));
    assertEquals(0, in.read(new byte[4], 0, 0));
  }

  @Test
  public void testBulkReadInvalidArguments() throws IOException {
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(randomBytes(4)));
    byte[] buf = new byte[4];
    assertThrows(IndexOutOfBoundsException.class, () -> in.read(buf, -1, 2));
    assertThrows(IndexOutOfBoundsException.class, () -> in.read(buf, 0, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> in.read(buf, 2, 3));
    assertThrows(NullPointerException.class, () -> in.read(null, 0, 1));
    // nothing was consumed by the rejected calls
    assertEquals(4, in.available());
  }

  @Test
  public void testBulkReadAfterClose() throws IOException {
    ByteBufferInputStream in =
        new ByteBufferInputStream(ByteBuffer.wrap(randomBytes(4)));
    in.close();
    assertThrows(IOException.class, () -> in.read(new byte[4], 0, 4));
    // as with the InputStream default, the arguments are validated and a
    // zero-length read returns 0 before the closed state is looked at
    assertEquals(0, in.read(new byte[4], 0, 0));
    assertEquals(0, in.read(new byte[4], 4, 0));
    assertThrows(IndexOutOfBoundsException.class,
        () -> in.read(new byte[4], 0, 5));
    assertThrows(IndexOutOfBoundsException.class,
        () -> in.read(new byte[4], -1, 1));
    assertThrows(NullPointerException.class, () -> in.read(null, 0, 1));
  }
}
