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
package org.apache.hadoop.fs;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import static org.apache.hadoop.test.LambdaTestUtils.intercept;
import static org.apache.hadoop.test.PlatformAssumptions.assumeWindows;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Tests that {@link FileContext.Util#copy(Path, Path)} refuses to copy a
 * directory into itself or its subdirectory when both paths are on the same
 * file system, including file systems with an authority such as HDFS.
 */
public class TestFileContextCopyDependencies {

  private static final Path SRC = new Path("hdfs://nn:8020/a");

  @Test
  public void testCopyToSubdirectoryOfSameAuthority() throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util()
            .copy(SRC, new Path("hdfs://nn:8020/a/b")));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToSubdirectoryWithDefaultPortOmitted()
      throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util()
            .copy(SRC, new Path("hdfs://nn/a/b")));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToSubdirectoryWithUpperCaseHost() throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util()
            .copy(SRC, new Path("hdfs://NN:8020/a/b")));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToItselfSameAuthority() throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(SRC, SRC));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToOtherAuthorityIsAllowed() throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    AbstractFileSystem otherFs = mockFileSystem("hdfs://other:8020");
    Path dst = new Path("hdfs://other:8020/a/b");
    // FileContext creates the file system of dst through this factory.
    try (MockedStatic<AbstractFileSystem> factory =
        mockStatic(AbstractFileSystem.class)) {
      factory.when(() -> AbstractFileSystem.get(any(URI.class),
          any(Configuration.class))).thenReturn(otherFs);
      assertTrue(newFileContext(afs).util().copy(SRC, dst));
    }
    verify(otherFs).mkdir(eq(dst), any(), eq(true));
  }

  @ParameterizedTest
  @CsvSource({
      "abfs://raw@account.example, abfs://curated@account.example",
      "viewfs://cluster_a, viewfs://cluster_b",
      "viewfs://cluster, viewfs://CLUSTER",
      "hdfs://nn:8020, hdfs://nn:9000"
  })
  public void testCopyToSamePathOnDifferentFileSystems(
      String sourceUri, String destinationUri) throws Exception {
    Path src = new Path(sourceUri + "/data");
    Path dst = new Path(destinationUri + "/data");
    AbstractFileSystem defaultFs = mockFileSystem("hdfs://default:8020");
    AbstractFileSystem sourceFs = mockFileSystem(sourceUri, src);
    AbstractFileSystem destinationFs = mockFileSystem(destinationUri);
    try (MockedStatic<AbstractFileSystem> factory =
        mockStatic(AbstractFileSystem.class)) {
      factory.when(() -> AbstractFileSystem.get(any(URI.class),
          any(Configuration.class))).thenAnswer(invocation -> {
            URI requested = invocation.getArgument(0);
            // URI.equals ignores host case, but ViewFS table names keep it.
            if (src.toString().equals(requested.toString())) {
              return sourceFs;
            }
            assertEquals(dst.toString(), requested.toString());
            return destinationFs;
          });
      assertTrue(newFileContext(defaultFs).util().copy(src, dst));
    }
    verify(destinationFs).mkdir(eq(dst), any(), eq(true));
    verify(sourceFs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToSamePathRoutedToDefaultFileSystem() throws Exception {
    Path src = new Path("viewfs://cluster_a/data");
    Path dst = new Path("viewfs://cluster_b/data");
    AbstractFileSystem afs = mockFileSystem("viewfs://cluster_a", src);
    // Both paths pass the default file system's checkPath.
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(src, dst, true, true));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
    verify(afs, never()).delete(any(), anyBoolean());
  }

  @Test
  public void testCopyToSubdirectoryWithoutAuthority() throws Exception {
    Path src = new Path("file:///a");
    AbstractFileSystem afs = mockFileSystem("file:///", src);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util().copy(src, new Path("file:///a/b")));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyFilesystemRootToSubdirectory() throws Exception {
    Path root = new Path("file:/");
    Path dst = new Path("file:/a");
    AbstractFileSystem afs = mockFileSystem("file:///", root, dst);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util().copy(root, dst));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyWindowsDriveRootToSubdirectory() throws Exception {
    assumeWindows();
    Path root = new Path(URI.create("file:/C:/"));
    Path dst = new Path("file:/C:/a");
    AbstractFileSystem afs = mockFileSystem("file:///", root, dst);
    intercept(IOException.class, "to its subdirectory",
        () -> newFileContext(afs).util().copy(root, dst));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyTrailingSeparatorSourceToItself() throws Exception {
    Path src = new Path(URI.create("file:/a/"));
    AbstractFileSystem afs = mockFileSystem("file:///", src);
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(src, new Path("file:/a")));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
  }

  @Test
  public void testCopyToNameSharingSourcePrefixIsAllowed() throws Exception {
    Path src = new Path("file:/a");
    Path dst = new Path("file:/a2");
    AbstractFileSystem afs = mockFileSystem("file:///", src);
    assertTrue(newFileContext(afs).util().copy(src, dst));
    verify(afs).mkdir(eq(dst), any(), eq(true));
  }

  @Test
  public void testCopyFileToItself() throws Exception {
    Path f = new Path("file:/a/x");
    AbstractFileSystem afs = mockFileSystem("file:///");
    doReturn(new FileStatus(1, false, 1, 0, 0, f)).when(afs).getFileStatus(f);
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(f, f, false, true));
  }

  @Test
  public void testCopyFileToItselfOmittedDefaultPort() throws Exception {
    Path src = new Path("hdfs://nn:8020/a/x");
    Path dst = new Path("hdfs://nn/a/x");
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020");
    doReturn(new FileStatus(1, false, 1, 0, 0, src)).when(afs).getFileStatus(src);
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(src, dst, false, true));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCopyFileToItselfWithDeleteSourceAndOverwrite(
      boolean trailingSeparator, @TempDir java.nio.file.Path tmp)
      throws Exception {
    FileContext fc = FileContext.getLocalFSFileContext();
    Path file = fc.makeQualified(new Path(tmp.toString(), "file"));
    Path dst = trailingSeparator
        ? new Path(URI.create(file.toUri() + Path.SEPARATOR)) : file;
    byte[] data = "some data".getBytes(StandardCharsets.UTF_8);
    FileContextTestHelper.writeFile(fc, file, data);
    intercept(IOException.class, "to itself",
        () -> fc.util().copy(file, dst, true, true));
    assertEquals(data.length, fc.getFileStatus(file).getLen());
    assertArrayEquals(data,
        FileContextTestHelper.readFile(fc, file, data.length));
  }

  @Test
  public void testCopyDirectoryToItselfWithDeleteSourceAndOverwrite()
      throws Exception {
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", SRC);
    intercept(IOException.class, "to itself",
        () -> newFileContext(afs).util().copy(SRC, SRC, true, true));
    verify(afs, never()).mkdir(any(), any(), anyBoolean());
    verify(afs, never()).delete(any(), anyBoolean());
  }

  @Test
  public void testCopyFilesystemRootToExistingFile() throws Exception {
    Path root = new Path("hdfs://nn:8020/");
    AbstractFileSystem afs = mockFileSystem("hdfs://nn:8020", root);
    AbstractFileSystem otherFs = mockFileSystem("hdfs://other:8020");
    Path dst = new Path("hdfs://other:8020/a");
    doReturn(new FileStatus(1, false, 1, 0, 0, dst)).when(otherFs)
        .getFileStatus(dst);
    try (MockedStatic<AbstractFileSystem> factory =
        mockStatic(AbstractFileSystem.class)) {
      factory.when(() -> AbstractFileSystem.get(any(URI.class),
          any(Configuration.class))).thenReturn(otherFs);
      intercept(IOException.class, "already exists",
          () -> newFileContext(afs).util().copy(root, dst, false, false));
    }
  }

  /**
   * Mock a file system on which each of {@code dirs} is an empty directory
   * and no other path exists. Its URI carries the default port, as the URI
   * of a real file system does, and it accepts paths with the real
   * {@link AbstractFileSystem#checkPath(Path)}.
   * @param uri the URI of the file system.
   * @param dirs the directories that exist.
   * @return the mock file system.
   * @throws Exception if stubbing fails.
   */
  private static AbstractFileSystem mockFileSystem(String uri, Path... dirs)
      throws Exception {
    URI fsUri = URI.create(uri);
    AbstractFileSystem afs = mock(AbstractFileSystem.class);
    doReturn(fsUri).when(afs).getUri();
    doReturn(fsUri.getPort()).when(afs).getUriDefaultPort();
    doCallRealMethod().when(afs).checkPath(any(Path.class));
    doThrow(new FileNotFoundException()).when(afs)
        .getFileStatus(any(Path.class));
    for (Path dir : dirs) {
      doReturn(new FileStatus(0, true, 1, 0, 0, dir)).when(afs)
          .getFileStatus(dir);
    }
    doReturn(new FileStatus[0]).when(afs).listStatus(any(Path.class));
    return afs;
  }

  private static FileContext newFileContext(AbstractFileSystem afs) {
    return FileContext.getFileContext(afs, new Configuration(false));
  }
}
