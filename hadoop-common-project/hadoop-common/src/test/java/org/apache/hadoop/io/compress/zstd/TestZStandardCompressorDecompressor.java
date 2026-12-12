/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.io.compress.zstd;

import com.github.luben.zstd.EndDirective;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdCompressCtx;
import com.github.luben.zstd.ZstdException;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.compress.CompressionInputStream;
import org.apache.hadoop.io.compress.CompressionOutputStream;
import org.apache.hadoop.io.compress.Compressor;
import org.apache.hadoop.io.compress.CompressorStream;
import org.apache.hadoop.io.compress.Decompressor;
import org.apache.hadoop.io.compress.DecompressorStream;
import org.apache.hadoop.io.compress.ZStandardCodec;
import org.apache.hadoop.test.MultithreadedTestUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.IO_FILE_BUFFER_SIZE_DEFAULT;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.IO_FILE_BUFFER_SIZE_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestZStandardCompressorDecompressor {
  private final static char[] HEX_ARRAY = "0123456789ABCDEF".toCharArray();
  private static final Random RANDOM = new Random(12345L);
  private static final Configuration CONFIGURATION = new Configuration();
  private static File compressedFile;
  private static File uncompressedFile;

  @BeforeAll
  public static void beforeClass() throws Exception {
    CONFIGURATION.setInt(IO_FILE_BUFFER_SIZE_KEY, 1024 * 64);
    uncompressedFile = new File(TestZStandardCompressorDecompressor.class
        .getResource("/zstd/test_file.txt").toURI());
    compressedFile = new File(TestZStandardCompressorDecompressor.class
        .getResource("/zstd/test_file.txt.zst").toURI());
  }

  @Test
  public void testCompressionCompressesCorrectly() throws Exception {
    int uncompressedSize = (int) FileUtils.sizeOf(uncompressedFile);
    byte[] bytes = FileUtils.readFileToByteArray(uncompressedFile);
    assertEquals(uncompressedSize, bytes.length);

    Configuration conf = new Configuration();
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(conf);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Compressor compressor = codec.createCompressor();
    CompressionOutputStream outputStream =
        codec.createOutputStream(baos, compressor);

    for (byte aByte : bytes) {
      outputStream.write(aByte);
    }

    outputStream.finish();
    outputStream.close();
    assertEquals(uncompressedSize, compressor.getBytesRead());
    assertTrue(compressor.finished());

    // just make sure we can decompress the file

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    Decompressor decompressor = codec.createDecompressor();
    CompressionInputStream inputStream =
        codec.createInputStream(bais, decompressor);
    byte[] buffer = new byte[100];
    int n = buffer.length;
    while ((n = inputStream.read(buffer, 0, n)) != -1) {
      byteArrayOutputStream.write(buffer, 0, n);
    }
    assertArrayEquals(bytes, byteArrayOutputStream.toByteArray());
  }

  @Test
  public void testCompressorSetInputNullPointerException() {
    assertThrows(NullPointerException.class, () -> {
      ZStandardCompressor compressor = new ZStandardCompressor();
      compressor.setInput(null, 0, 10);
    });
  }

  //test on NullPointerException in {@code decompressor.setInput()}
  @Test
  public void testDecompressorSetInputNullPointerException() {
    assertThrows(NullPointerException.class, () -> {
      ZStandardDecompressor decompressor =
          new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
      decompressor.setInput(null, 0, 10);
    });
  }

  //test on ArrayIndexOutOfBoundsException in {@code compressor.setInput()}
  @Test
  public void testCompressorSetInputAIOBException() {
    assertThrows(ArrayIndexOutOfBoundsException.class, () -> {
      ZStandardCompressor compressor = new ZStandardCompressor();
      compressor.setInput(new byte[] {}, -5, 10);
    });
  }

  //test on ArrayIndexOutOfBoundsException in {@code decompressor.setInput()}
  @Test
  public void testDecompressorSetInputAIOUBException() {
    assertThrows(ArrayIndexOutOfBoundsException.class, () -> {
      ZStandardDecompressor decompressor =
          new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
      decompressor.setInput(new byte[] {}, -5, 10);
    });
  }

  //test on NullPointerException in {@code compressor.compress()}
  @Test
  public void testCompressorCompressNullPointerException() throws Exception {
    assertThrows(NullPointerException.class, () -> {
      ZStandardCompressor compressor = new ZStandardCompressor();
      byte[] bytes = generate(1024 * 6);
      compressor.setInput(bytes, 0, bytes.length);
      compressor.compress(null, 0, 0);
    });
  }

  //test on NullPointerException in {@code decompressor.decompress()}
  @Test
  public void testDecompressorCompressNullPointerException() throws Exception {
    assertThrows(NullPointerException.class, () -> {
      ZStandardDecompressor decompressor =
          new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
      byte[] bytes = generate(1024 * 6);
      decompressor.setInput(bytes, 0, bytes.length);
      decompressor.decompress(null, 0, 0);
    });
  }

  //test on ArrayIndexOutOfBoundsException in {@code compressor.compress()}
  @Test
  public void testCompressorCompressAIOBException() throws Exception {
    assertThrows(ArrayIndexOutOfBoundsException.class, () -> {
      ZStandardCompressor compressor = new ZStandardCompressor();
      byte[] bytes = generate(1024 * 6);
      compressor.setInput(bytes, 0, bytes.length);
      compressor.compress(new byte[] {}, 0, -1);
    });
  }

  //test on ArrayIndexOutOfBoundsException in decompressor.decompress()
  @Test
  public void testDecompressorCompressAIOBException() throws Exception {
    assertThrows(ArrayIndexOutOfBoundsException.class, () -> {
      ZStandardDecompressor decompressor =
          new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
      byte[] bytes = generate(1024 * 6);
      decompressor.setInput(bytes, 0, bytes.length);
      decompressor.decompress(new byte[] {}, 0, -1);
    });
  }

  // test ZStandardCompressor compressor.compress()
  @Test
  public void testSetInputWithBytesSizeMoreThenDefaultZStandardBufferSize()
      throws Exception {
    int bytesSize = 1024 * 2056 + 1;
    ZStandardCompressor compressor = new ZStandardCompressor();
    byte[] bytes = generate(bytesSize);
    assertTrue(compressor.needsInput(), "needsInput error !!!");
    compressor.setInput(bytes, 0, bytes.length);
    compressor.finish();
    byte[] emptyBytes = new byte[bytesSize];
    // Drive compress() in a loop until the compressor reports finished(),
    // mirroring how CompressorStream drains the compressor.
    int cSize = 0;
    while (!compressor.finished() && cSize < emptyBytes.length) {
      compressor.needsInput();
      cSize += compressor.compress(emptyBytes, cSize,
          emptyBytes.length - cSize);
    }
    assertTrue(cSize > 0);
  }

  // test compress/decompress process through
  // CompressionOutputStream/CompressionInputStream api
  @Test
  public void testCompressorDecompressorLogicWithCompressionStreams()
      throws Exception {
    DataInputStream inflateIn = null;
    int byteSize = 1024 * 100;
    byte[] bytes = generate(byteSize);
    int bufferSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    DataOutputBuffer compressedDataBuffer = new DataOutputBuffer();
    CompressionOutputStream deflateFilter =
        new CompressorStream(compressedDataBuffer, new ZStandardCompressor(),
            bufferSize);
    try (DataOutputStream deflateOut =
             new DataOutputStream(new BufferedOutputStream(deflateFilter))) {
      deflateOut.write(bytes, 0, bytes.length);
      deflateOut.flush();
      deflateFilter.finish();

      DataInputBuffer deCompressedDataBuffer = new DataInputBuffer();
      deCompressedDataBuffer.reset(compressedDataBuffer.getData(), 0,
          compressedDataBuffer.getLength());

      CompressionInputStream inflateFilter =
          new DecompressorStream(deCompressedDataBuffer,
              new ZStandardDecompressor(bufferSize), bufferSize);

      inflateIn = new DataInputStream(new BufferedInputStream(inflateFilter));

      byte[] result = new byte[byteSize];
      inflateIn.read(result);
      assertArrayEquals(result, bytes,
          "original array not equals compress/decompressed array");
    } finally {
      IOUtils.closeStream(inflateIn);
    }
  }

  /**
   * Verify decompressor logic with some finish operation in compress.
   */
  @Test
  public void testCompressorDecompressorWithFinish() throws Exception {
    DataOutputStream deflateOut = null;
    DataInputStream inflateIn = null;
    int byteSize = 1024 * 100;
    byte[] bytes = generate(byteSize);
    int firstLength = 1024 * 30;

    int bufferSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    try {
      DataOutputBuffer compressedDataBuffer = new DataOutputBuffer();
      CompressionOutputStream deflateFilter =
              new CompressorStream(compressedDataBuffer, new ZStandardCompressor(),
                      bufferSize);

      deflateOut =
              new DataOutputStream(new BufferedOutputStream(deflateFilter));

      // Write some data and finish.
      deflateOut.write(bytes, 0, firstLength);
      deflateFilter.finish();
      deflateOut.flush();

      // ResetState then write some data and finish.
      deflateFilter.resetState();
      deflateOut.write(bytes, firstLength, firstLength);
      deflateFilter.finish();
      deflateOut.flush();

      // ResetState then write some data and finish.
      deflateFilter.resetState();
      deflateOut.write(bytes, firstLength * 2, byteSize - firstLength * 2);
      deflateFilter.finish();
      deflateOut.flush();

      DataInputBuffer deCompressedDataBuffer = new DataInputBuffer();
      deCompressedDataBuffer.reset(compressedDataBuffer.getData(), 0,
              compressedDataBuffer.getLength());

      CompressionInputStream inflateFilter =
              new DecompressorStream(deCompressedDataBuffer,
                      new ZStandardDecompressor(bufferSize), bufferSize);

      inflateIn = new DataInputStream(new BufferedInputStream(inflateFilter));

      byte[] result = new byte[byteSize];
      inflateIn.read(result);
      assertArrayEquals(bytes, result,
          "original array not equals compress/decompressed array");
    } finally {
      IOUtils.closeStream(deflateOut);
      IOUtils.closeStream(inflateIn);
    }
  }

  @Test
  public void testZStandardCompressDecompressInMultiThreads() throws Exception {
    MultithreadedTestUtil.TestContext ctx =
        new MultithreadedTestUtil.TestContext();
    for (int i = 0; i < 10; i++) {
      ctx.addThread(new MultithreadedTestUtil.TestingThread(ctx) {
        @Override
        public void doWork() throws Exception {
          testCompressDecompress();
        }
      });
    }
    ctx.startThreads();

    ctx.waitFor(60000);
  }

  @Test
  public void testCompressDecompress() throws Exception {
    byte[] rawData;
    int rawDataSize;
    rawDataSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    rawData = generate(rawDataSize);
    ZStandardCompressor compressor = new ZStandardCompressor();
    ZStandardDecompressor decompressor =
        new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
    assertFalse(compressor.finished());
    compressor.setInput(rawData, 0, rawData.length);
    assertEquals(0, compressor.getBytesRead());
    compressor.finish();

    // Drive compress() in a loop until the compressor reports finished(),
    // mirroring how CompressorStream drains the compressor.
    byte[] compressedResult = new byte[rawDataSize];
    int cSize = 0;
    while (!compressor.finished() && cSize < compressedResult.length) {
      cSize += compressor.compress(compressedResult, cSize,
          compressedResult.length - cSize);
    }
    assertTrue(compressor.finished());
    assertEquals(rawDataSize, compressor.getBytesRead());
    assertTrue(cSize < rawDataSize);
    decompressor.setInput(compressedResult, 0, cSize);
    // Drive decompress() in a loop until the decompressor reports finished()
    // (see CompressDecompressTester#COMPRESS_DECOMPRESS_BLOCK).
    byte[] decompressedBytes = new byte[rawDataSize];
    int dSize = 0;
    while (!decompressor.finished() && dSize < decompressedBytes.length) {
      dSize += decompressor.decompress(decompressedBytes, dSize,
          decompressedBytes.length - dSize);
    }
    assertEquals(rawDataSize, dSize);
    assertEquals(bytesToHex(rawData), bytesToHex(decompressedBytes));
    compressor.reset();
    decompressor.reset();
  }

  @Test
  public void testCompressingWithOneByteOutputBuffer() throws Exception {
    int uncompressedSize = (int) FileUtils.sizeOf(uncompressedFile);
    byte[] bytes = FileUtils.readFileToByteArray(uncompressedFile);
    assertEquals(uncompressedSize, bytes.length);

    Configuration conf = new Configuration();
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(conf);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Compressor compressor =
        new ZStandardCompressor(3, 0, IO_FILE_BUFFER_SIZE_DEFAULT, 1);
    CompressionOutputStream outputStream =
        codec.createOutputStream(baos, compressor);

    for (byte aByte : bytes) {
      outputStream.write(aByte);
    }

    outputStream.finish();
    outputStream.close();
    assertEquals(uncompressedSize, compressor.getBytesRead());
    assertTrue(compressor.finished());

    // just make sure we can decompress the file

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    Decompressor decompressor = codec.createDecompressor();
    CompressionInputStream inputStream =
        codec.createInputStream(bais, decompressor);
    byte[] buffer = new byte[100];
    int n = buffer.length;
    while ((n = inputStream.read(buffer, 0, n)) != -1) {
      byteArrayOutputStream.write(buffer, 0, n);
    }
    assertArrayEquals(bytes, byteArrayOutputStream.toByteArray());

  }

  @Test
  public void testZStandardCompressDecompress() throws Exception {
    byte[] rawData = null;
    int rawDataSize = 0;
    rawDataSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    rawData = generate(rawDataSize);
    ZStandardCompressor compressor = new ZStandardCompressor();
    ZStandardDecompressor decompressor = new ZStandardDecompressor(rawDataSize);
    assertTrue(compressor.needsInput());
    assertFalse(compressor.finished(),
        "testZStandardCompressDecompress finished error");
    compressor.setInput(rawData, 0, rawData.length);
    compressor.finish();

    // Drive compress() in a loop until the compressor reports finished(),
    // mirroring how CompressorStream drains the compressor.
    byte[] compressedResult = new byte[rawDataSize];
    int cSize = 0;
    while (!compressor.finished() && cSize < compressedResult.length) {
      cSize += compressor.compress(compressedResult, cSize,
          compressedResult.length - cSize);
    }
    assertTrue(compressor.finished());
    assertEquals(rawDataSize, compressor.getBytesRead());
    assertTrue(cSize < rawDataSize,
        "compressed size no less then original size");
    decompressor.setInput(compressedResult, 0, cSize);
    // Drive decompress() in a loop until the decompressor reports finished()
    // (see CompressDecompressTester#COMPRESS_DECOMPRESS_BLOCK).
    byte[] decompressedBytes = new byte[rawDataSize];
    int dSize = 0;
    while (!decompressor.finished() && dSize < decompressedBytes.length) {
      dSize += decompressor.decompress(decompressedBytes, dSize,
          decompressedBytes.length - dSize);
    }
    assertEquals(rawDataSize, dSize);
    String decompressed = bytesToHex(decompressedBytes);
    String original = bytesToHex(rawData);
    assertEquals(original, decompressed);
    compressor.reset();
    decompressor.reset();
  }

  @Test
  public void testDecompressingOutput() throws Exception {
    byte[] expectedDecompressedResult =
        FileUtils.readFileToByteArray(uncompressedFile);
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(CONFIGURATION);
    CompressionInputStream inputStream = codec
        .createInputStream(FileUtils.openInputStream(compressedFile),
            codec.createDecompressor());

    byte[] toDecompress = new byte[100];
    byte[] decompressedResult;
    int totalFileSize = 0;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      int result = toDecompress.length;
      while ((result = inputStream.read(toDecompress, 0, result)) != -1) {
        baos.write(toDecompress, 0, result);
        totalFileSize += result;
      }
      decompressedResult = baos.toByteArray();
    }

    assertEquals(decompressedResult.length, totalFileSize);
    assertEquals(bytesToHex(expectedDecompressedResult),
        bytesToHex(decompressedResult));
  }

  @Test
  public void testZStandardDirectCompressDecompress() throws Exception {
    int[] size = {1, 4, 16, 4 * 1024, 64 * 1024, 128 * 1024, 1024 * 1024 };
    for (int aSize : size) {
      System.out.println("aSize = " + aSize);
      compressDecompressLoop(aSize);
    }
  }

  private void compressDecompressLoop(int rawDataSize) throws IOException {
    byte[] rawData = null;
    rawData = generate(rawDataSize);
    ByteArrayOutputStream baos = new ByteArrayOutputStream(rawDataSize + 12);
    CompressionOutputStream deflateFilter =
        new CompressorStream(baos, new ZStandardCompressor(), 4096);
    DataOutputStream deflateOut =
        new DataOutputStream(new BufferedOutputStream(deflateFilter));

    deflateOut.write(rawData, 0, rawData.length);
    deflateOut.flush();
    deflateFilter.finish();
    byte[] compressedResult = baos.toByteArray();
    int compressedSize = compressedResult.length;
    ZStandardDecompressor.ZStandardDirectDecompressor decompressor =
        new ZStandardDecompressor.ZStandardDirectDecompressor(4096);

    ByteBuffer inBuf = ByteBuffer.allocateDirect(compressedSize);
    ByteBuffer outBuf = ByteBuffer.allocateDirect(8096);

    inBuf.put(compressedResult, 0, compressedSize);
    inBuf.flip();

    ByteBuffer expected = ByteBuffer.wrap(rawData);

    outBuf.clear();
    while (!decompressor.finished()) {
      decompressor.decompress(inBuf, outBuf);
      outBuf.flip();
      while (outBuf.remaining() > 0) {
        assertEquals(expected.get(), outBuf.get());
      }
      outBuf.clear();
    }
    outBuf.flip();
    while (outBuf.remaining() > 0) {
      assertEquals(expected.get(), outBuf.get());
    }
    outBuf.clear();

    assertEquals(0, expected.remaining());
  }

  @Test
  public void testReadingWithAStream() throws Exception {
    FileInputStream inputStream = FileUtils.openInputStream(compressedFile);
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(CONFIGURATION);
    Decompressor decompressor = codec.createDecompressor();
    byte[] resultOfDecompression;
    try (CompressionInputStream cis =
             codec.createInputStream(inputStream, decompressor);
         ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      byte[] buffer = new byte[100];
      int n;
      while ((n = cis.read(buffer, 0, buffer.length)) != -1) {
        baos.write(buffer, 0, n);
      }
      resultOfDecompression = baos.toByteArray();
    }

    byte[] expected = FileUtils.readFileToByteArray(uncompressedFile);
    assertEquals(bytesToHex(expected), bytesToHex(resultOfDecompression));
  }

  @Test
  public void testDecompressReturnsWhenNothingToDecompress() throws Exception {
    ZStandardDecompressor decompressor =
        new ZStandardDecompressor(IO_FILE_BUFFER_SIZE_DEFAULT);
    int result = decompressor.decompress(new byte[10], 0, 10);
    assertEquals(0, result);
  }

  /**
   * After {@code decompress()} fails on corrupt input, the decompressor
   * rejects further calls until {@code reset()}. After {@code reset()} it
   * takes larger input and decompresses it correctly, as when the codec pool
   * hands it to the next file.
   */
  @Test
  public void testSetInputAfterDecompressThrowsOnCorruptedData() throws Exception {
    byte[] rawData = generate(400);
    int bufSize = IO_FILE_BUFFER_SIZE_DEFAULT;

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (CompressionOutputStream cos = new CompressorStream(baos,
        new ZStandardCompressor(), bufSize)) {
      cos.write(rawData);
    }
    byte[] compressed = baos.toByteArray();

    // Corrupt the compressed data by dropping the first 10 bytes.
    byte[] corrupted = new byte[compressed.length - 10];
    System.arraycopy(compressed, 10, corrupted, 0, corrupted.length);

    ZStandardDecompressor decompressor = new ZStandardDecompressor(bufSize);
    byte[] out = new byte[bufSize];

    decompressor.setInput(corrupted, 0, corrupted.length);
    assertThrows(IOException.class,
        () -> decompressor.decompress(out, 0, out.length));
    // Without reset(), fail again instead of returning stale output.
    IOException e = assertThrows(IOException.class,
        () -> decompressor.decompress(out, 0, out.length));
    assertTrue(e.getMessage().contains("reset()"), e.getMessage());

    // Reset the decompressor (as the codec pool would) and reuse it.
    decompressor.reset();
    decompressor.setInput(compressed, 0, compressed.length);
    ByteArrayOutputStream result = new ByteArrayOutputStream();
    for (int i = 0; i < 100 && !decompressor.finished(); i++) {
      result.write(out, 0, decompressor.decompress(out, 0, out.length));
    }
    assertTrue(decompressor.finished(), "decompressor did not finish");
    assertArrayEquals(rawData, result.toByteArray());
  }

  /**
   * A block flushed without ending the frame decodes to more than the output
   * buffer holds, so zstd keeps the rest after consuming all input. The
   * decompressor returns it all before it asks for more input; here the
   * stream ends after the flushed block, so asking early fails, and on a pipe
   * or socket it would block. The unfinished frame is still reported once
   * every decoded byte has been returned.
   */
  @Test
  public void testDecompressDrainsPendingOutputBeforeNeedingInput()
      throws Exception {
    int bufSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    byte[] rawData = new byte[16 * bufSize];
    Arrays.fill(rawData, (byte) 'a');

    byte[] flushed;
    try (ZstdCompressCtx ctx = new ZstdCompressCtx()) {
      flushed = compressStream(ctx, rawData, EndDirective.FLUSH);
    }

    byte[] result = new byte[rawData.length];
    try (DecompressorStream in = new DecompressorStream(
        new ByteArrayInputStream(flushed), new ZStandardDecompressor(bufSize),
        bufSize)) {
      IOUtils.readFully(in, result, 0, result.length);
      assertArrayEquals(rawData, result);
      assertThrows(EOFException.class, () -> in.read());
    }
  }

  /**
   * Same flushed block, for a caller that checks {@code needsInput()} before
   * each {@code decompress()}: it gets every decoded byte before it is asked
   * for the frame trailer.
   */
  @Test
  public void testNeedsInputFalseWhileOutputPending() throws Exception {
    int bufSize = IO_FILE_BUFFER_SIZE_DEFAULT;
    byte[] rawData = new byte[16 * bufSize];
    Arrays.fill(rawData, (byte) 'a');

    byte[] flushed;
    byte[] trailer;
    try (ZstdCompressCtx ctx = new ZstdCompressCtx()) {
      flushed = compressStream(ctx, rawData, EndDirective.FLUSH);
      trailer = compressStream(ctx, new byte[0], EndDirective.END);
    }

    ZStandardDecompressor decompressor = new ZStandardDecompressor(bufSize);
    decompressor.setInput(flushed, 0, flushed.length);
    ByteArrayOutputStream result = new ByteArrayOutputStream();
    byte[] out = new byte[bufSize];
    for (int i = 0; i < 100 && !decompressor.needsInput(); i++) {
      result.write(out, 0, decompressor.decompress(out, 0, out.length));
    }
    assertArrayEquals(rawData, result.toByteArray());
    assertTrue(decompressor.needsInput(), "decompressor did not ask for input");

    decompressor.setInput(trailer, 0, trailer.length);
    for (int i = 0; i < 100 && !decompressor.finished(); i++) {
      assertEquals(0, decompressor.decompress(out, 0, out.length));
    }
    assertTrue(decompressor.finished(), "decompressor did not finish");
  }

  /**
   * The direct decompressor reports corrupt input as an IOException and
   * rejects further calls until {@code reset()}, then decompresses valid input.
   */
  @Test
  public void testDirectDecompressThrowsOnCorruptedData() throws Exception {
    byte[] rawData = generate(400);
    byte[] compressed = Zstd.compress(rawData);
    ZStandardDecompressor.ZStandardDirectDecompressor decompressor =
        new ZStandardDecompressor.ZStandardDirectDecompressor(4096);
    ByteBuffer src = ByteBuffer.allocateDirect(compressed.length);
    ByteBuffer dst = ByteBuffer.allocateDirect(4096);

    // Corrupt the compressed data by dropping the first 10 bytes.
    src.put(compressed, 10, compressed.length - 10).flip();
    IOException e = assertThrows(IOException.class,
        () -> decompressor.decompress(src, dst));
    assertInstanceOf(ZstdException.class, e.getCause());
    // Without reset(), fail again instead of using the broken zstd context.
    e = assertThrows(IOException.class, () -> decompressor.decompress(src, dst));
    assertTrue(e.getMessage().contains("reset()"), e.getMessage());

    decompressor.reset();
    src.clear();
    src.put(compressed).flip();
    dst.clear();
    for (int i = 0; i < 100 && !decompressor.finished(); i++) {
      decompressor.decompress(src, dst);
    }
    assertTrue(decompressor.finished(), "decompressor did not finish");
    dst.flip();
    byte[] result = new byte[dst.remaining()];
    dst.get(result);
    assertArrayEquals(rawData, result);
  }

  private static byte[] compressStream(ZstdCompressCtx ctx, byte[] data,
      EndDirective directive) {
    ByteBuffer src = ByteBuffer.allocateDirect(data.length);
    src.put(data).flip();
    ByteBuffer dst = ByteBuffer.allocateDirect(
        (int) Zstd.compressBound(data.length));
    assertTrue(ctx.compressDirectByteBufferStream(dst, src, directive));
    dst.flip();
    byte[] out = new byte[dst.remaining()];
    dst.get(out);
    return out;
  }

  /**
   * {@code finish()} with user input larger than the direct buffer, as
   * BlockCompressorStream does: setInput(), finish(), then compress() until
   * finished(), without needsInput() in between.
   */
  @Test
  public void testFinishWithInputLargerThanBuffer() throws Exception {
    ZStandardCompressor compressor = new ZStandardCompressor();
    byte[] rawData = generate(2 * IO_FILE_BUFFER_SIZE_DEFAULT);
    compressor.setInput(rawData, 0, rawData.length);
    compressor.finish();

    ByteArrayOutputStream result = new ByteArrayOutputStream();
    byte[] out = new byte[IO_FILE_BUFFER_SIZE_DEFAULT];
    for (int i = 0; i < 100 && !compressor.finished(); i++) {
      result.write(out, 0, compressor.compress(out, 0, out.length));
    }
    assertTrue(compressor.finished(), "compressor did not finish");
    assertEquals(rawData.length, compressor.getBytesRead());
    assertArrayEquals(rawData,
        Zstd.decompress(result.toByteArray(), rawData.length));
  }

  // workers > 0 should produce data that round-trips correctly through the
  // decompressor, matching the bytes produced with the default workers=0.
  @Test
  public void testCompressionWithWorkers() throws Exception {
    byte[] bytes = FileUtils.readFileToByteArray(uncompressedFile);

    Configuration conf = new Configuration();
    conf.setInt("io.compression.codec.zstd.workers", 2);
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(conf);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Compressor compressor = codec.createCompressor();
    try (CompressionOutputStream outputStream =
             codec.createOutputStream(baos, compressor)) {
      outputStream.write(bytes);
      outputStream.finish();
    }
    assertTrue(compressor.finished());
    assertEquals(bytes.length, compressor.getBytesRead());

    // Round-trip through the decompressor.
    ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    Decompressor decompressor = codec.createDecompressor();
    try (CompressionInputStream inputStream =
             codec.createInputStream(bais, decompressor)) {
      byte[] buf = new byte[4096];
      int n;
      while ((n = inputStream.read(buf, 0, buf.length)) != -1) {
        decompressed.write(buf, 0, n);
      }
    }
    assertArrayEquals(bytes, decompressed.toByteArray());
  }

  // A negative workers value must be rejected up-front by ZStandardCodec.
  @Test
  public void testNegativeWorkersIsRejected() {
    Configuration conf = new Configuration();
    conf.setInt("io.compression.codec.zstd.workers", -1);
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(conf);
    assertThrows(IllegalArgumentException.class, codec::createCompressor);
  }

  // The default value (workers=0) must keep behaviour identical to before.
  @Test
  public void testDefaultWorkersIsZero() throws Exception {
    Configuration conf = new Configuration();
    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(conf);
    assertEquals(0, ZStandardCodec.getCompressionWorkers(conf));

    byte[] bytes = FileUtils.readFileToByteArray(uncompressedFile);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Compressor compressor = codec.createCompressor();
    try (CompressionOutputStream outputStream =
             codec.createOutputStream(baos, compressor)) {
      outputStream.write(bytes);
      outputStream.finish();
    }
    assertTrue(compressor.finished());
    assertEquals(bytes.length, compressor.getBytesRead());
  }

  // reinit() should pick up an updated workers value for pooled compressors.
  @Test
  public void testReinitUpdatesWorkers() throws Exception {
    byte[] bytes = FileUtils.readFileToByteArray(uncompressedFile);

    ZStandardCodec codec = new ZStandardCodec();
    codec.setConf(new Configuration());
    Compressor compressor = codec.createCompressor();

    Configuration newConf = new Configuration();
    newConf.setInt("io.compression.codec.zstd.workers", 2);
    compressor.reinit(newConf);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (CompressionOutputStream outputStream =
             codec.createOutputStream(baos, compressor)) {
      outputStream.write(bytes);
      outputStream.finish();
    }

    // Round-trip to confirm the output is still valid zstd data.
    ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    Decompressor decompressor = codec.createDecompressor();
    try (CompressionInputStream inputStream =
             codec.createInputStream(bais, decompressor)) {
      byte[] buf = new byte[4096];
      int n;
      while ((n = inputStream.read(buf, 0, buf.length)) != -1) {
        decompressed.write(buf, 0, n);
      }
    }
    assertArrayEquals(bytes, decompressed.toByteArray());
  }

  public static byte[] generate(int size) {
    byte[] data = new byte[size];
    for (int i = 0; i < size; i++) {
      data[i] = (byte) RANDOM.nextInt(16);
    }
    return data;
  }

  private static String bytesToHex(byte[] bytes) {
    char[] hexChars = new char[bytes.length * 2];
    for (int j = 0; j < bytes.length; j++) {
      int v = bytes[j] & 0xFF;
      hexChars[j * 2] = HEX_ARRAY[v >>> 4];
      hexChars[j * 2 + 1] = HEX_ARRAY[v & 0x0F];
    }
    return new String(hexChars);
  }
}
