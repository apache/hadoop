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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.util.DiskChecker.DiskErrorException;
import org.apache.hadoop.util.DiskValidator;
import org.apache.hadoop.util.DiskValidatorFactory;
import org.apache.hadoop.util.ReadWriteDiskValidator;
import org.apache.hadoop.util.Shell;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.apache.hadoop.fs.LocalDirAllocator.E_NO_SPACE_AVAILABLE;
import static org.apache.hadoop.test.LambdaTestUtils.intercept;
import static org.apache.hadoop.test.PlatformAssumptions.assumeNotWindows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** This test LocalDirAllocator works correctly;
 * Every test case uses different buffer dirs to
 * enforce the AllocatorPerContext initialization.
 * This test does not run on Cygwin because under Cygwin
 * a directory can be created in a read-only directory
 * which breaks this test.
 */
public class TestLocalDirAllocator {
  final static private Configuration conf = new Configuration();
  final static private String BUFFER_DIR_ROOT = "build/test/temp";
  final static private String ABSOLUTE_DIR_ROOT;
  final static private String QUALIFIED_DIR_ROOT;
  final static private Path BUFFER_PATH_ROOT = new Path(BUFFER_DIR_ROOT);
  final static private File BUFFER_ROOT = new File(BUFFER_DIR_ROOT);
  final static private String CONTEXT = "mapred.local.dir";
  final static private String FILENAME = "block";
  final static private LocalDirAllocator dirAllocator =
    new LocalDirAllocator(CONTEXT);
  static LocalFileSystem localFs;
  final static int SMALL_FILE_SIZE = 100;
  final static private String RELATIVE = "/RELATIVE";
  final static private String ABSOLUTE = "/ABSOLUTE";
  final static private String QUALIFIED = "/QUALIFIED";
  private String root;
  private String prefix;

  static {
    try {
      localFs = FileSystem.getLocal(conf);
      rmBufferDirs();
    } catch(IOException e) {
      System.out.println(e.getMessage());
      e.printStackTrace();
      System.exit(-1);
    }

    // absolute path in test environment
    // /home/testuser/src/hadoop-common-project/hadoop-common/build/test/temp
    ABSOLUTE_DIR_ROOT = new Path(localFs.getWorkingDirectory(),
        BUFFER_DIR_ROOT).toUri().getPath();
    // file:/home/testuser/src/hadoop-common-project/hadoop-common/build/test/temp
    QUALIFIED_DIR_ROOT = new Path(localFs.getWorkingDirectory(),
        BUFFER_DIR_ROOT).toUri().toString();
  }

  public void initTestLocalDirAllocator(String paramRoot, String paramPrefix) {
    this.root = paramRoot;
    this.prefix = paramPrefix;
  }

  public static Collection<Object[]> params() {
    Object [][] data = new Object[][] {
      { BUFFER_DIR_ROOT, RELATIVE },
      { ABSOLUTE_DIR_ROOT, ABSOLUTE },
      { QUALIFIED_DIR_ROOT, QUALIFIED }
    };

    return Arrays.asList(data);
  }

  private static void rmBufferDirs() throws IOException {
    assertTrue(!localFs.exists(BUFFER_PATH_ROOT) ||
        localFs.delete(BUFFER_PATH_ROOT, true));
  }

  private static void validateTempDirCreation(String dir) throws IOException {
    File result = createTempFile(SMALL_FILE_SIZE);
    assertTrue(result.getPath().startsWith(new Path(dir, FILENAME).toUri().getPath()),
        "Checking for " + dir + " in " + result + " - FAILED!");
  }

  private static File createTempFile() throws IOException {
    return createTempFile(-1);
  }

  private static File createTempFile(long size) throws IOException {
    File result = dirAllocator.createTmpFileForWrite(FILENAME, size, conf);
    result.delete();
    return result;
  }

  private String buildBufferDir(String dir, int i) {
    return dir + prefix + i;
  }

  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void test0(String paramRoot, String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String dir1 = buildBufferDir(root, 1);
    try {
      conf.set(CONTEXT, dir0 + "," + dir1);
      assertTrue(localFs.mkdirs(new Path(dir1)));
      BUFFER_ROOT.setReadOnly();
      validateTempDirCreation(dir1);
      validateTempDirCreation(dir1);
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      rmBufferDirs();
    }
  }

  /** Two buffer dirs. The first dir exists & is on a read-only disk;
   * The second dir exists & is RW
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testROBufferDirAndRWBufferDir(String paramRoot, String paramPrefix)
      throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir1 = buildBufferDir(root, 1);
    String dir2 = buildBufferDir(root, 2);
    try {
      conf.set(CONTEXT, dir1 + "," + dir2);
      assertTrue(localFs.mkdirs(new Path(dir2)));
      BUFFER_ROOT.setReadOnly();
      validateTempDirCreation(dir2);
      validateTempDirCreation(dir2);
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      rmBufferDirs();
    }
  }

  /** Two buffer dirs. Both do not exist but on a RW disk.
   * Check if tmp dirs are allocated in a round-robin
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testDirsNotExist(String paramRoot, String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir2 = buildBufferDir(root, 2);
    String dir3 = buildBufferDir(root, 3);
    try {
      conf.set(CONTEXT, dir2 + "," + dir3);

      // create the first file, and then figure the round-robin sequence
      createTempFile(SMALL_FILE_SIZE);
      int firstDirIdx = (dirAllocator.getCurrentDirectoryIndex() == 0) ? 2 : 3;
      int secondDirIdx = (firstDirIdx == 2) ? 3 : 2;

      // check if tmp dirs are allocated in a round-robin manner
      validateTempDirCreation(buildBufferDir(root, firstDirIdx));
      validateTempDirCreation(buildBufferDir(root, secondDirIdx));
      validateTempDirCreation(buildBufferDir(root, firstDirIdx));
    } finally {
      rmBufferDirs();
    }
  }

  /** Two buffer dirs. Both exists and on a R/W disk.
   * Later disk1 becomes read-only.
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testRWBufferDirBecomesRO(String paramRoot, String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir3 = buildBufferDir(root, 3);
    String dir4 = buildBufferDir(root, 4);
    try {
      conf.set(CONTEXT, dir3 + "," + dir4);
      assertTrue(localFs.mkdirs(new Path(dir3)));
      assertTrue(localFs.mkdirs(new Path(dir4)));

      // Create the first small file
      createTempFile(SMALL_FILE_SIZE);

      // Determine the round-robin sequence
      int nextDirIdx = (dirAllocator.getCurrentDirectoryIndex() == 0) ? 3 : 4;
      validateTempDirCreation(buildBufferDir(root, nextDirIdx));

      // change buffer directory 2 to be read only
      new File(new Path(dir4).toUri().getPath()).setReadOnly();
      validateTempDirCreation(dir3);
      validateTempDirCreation(dir3);
    } finally {
      rmBufferDirs();
    }
  }

  /**
   * Two buffer dirs, on read-write disk.
   *
   * Try to create a whole bunch of files.
   *  Verify that they do indeed all get created where they should.
   *
   *  Would ideally check statistical properties of distribution, but
   *  we don't have the nerve to risk false-positives here.
   *
   * @throws Exception
   */
  static final int TRIALS = 100;

  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testCreateManyFiles(String paramRoot, String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir5 = buildBufferDir(root, 5);
    String dir6 = buildBufferDir(root, 6);
    try {

      conf.set(CONTEXT, dir5 + "," + dir6);
      assertTrue(localFs.mkdirs(new Path(dir5)));
      assertTrue(localFs.mkdirs(new Path(dir6)));

      int inDir5=0, inDir6=0;
      for(int i = 0; i < TRIALS; ++i) {
        File result = createTempFile();
        if(result.getPath().startsWith(
              new Path(dir5, FILENAME).toUri().getPath())) {
          inDir5++;
        } else if(result.getPath().startsWith(
              new Path(dir6, FILENAME).toUri().getPath())) {
          inDir6++;
        }
        result.delete();
      }

      assertTrue(inDir5 + inDir6 == TRIALS);

    } finally {
      rmBufferDirs();
    }
  }

  /**
   * Five buffer dirs, on read-write disk.
   *
   * Try to create a whole bunch of files.
   *  Verify that each successive creation uses a different disk
   *  than the previous one (for sized requests).
   *
   *  Would ideally check statistical properties of distribution, but
   *  we don't have the nerve to risk false-positives here.
   *
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testCreateManyFilesRandom(String paramRoot, String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    final int numDirs = 5;
    final int numTries = 100;
    String[] dirs = new String[numDirs];
    for (int d = 0; d < numDirs; ++d) {
      dirs[d] = buildBufferDir(root, d);
    }
    boolean next_dir_not_selected_at_least_once = false;
    try {
      conf.set(CONTEXT, dirs[0] + "," + dirs[1] + "," + dirs[2] + ","
          + dirs[3] + "," + dirs[4]);
      Path[] paths = new Path[5];
      for (int d = 0; d < numDirs; ++d) {
        paths[d] = new Path(dirs[d]);
        assertTrue(localFs.mkdirs(paths[d]));
      }

      int inDir=0;
      int prevDir = -1;
      int[] counts = new int[5];
      for(int i = 0; i < numTries; ++i) {
        File result = createTempFile(SMALL_FILE_SIZE);
        for (int d = 0; d < numDirs; ++d) {
          if (result.getPath().startsWith(paths[d].toUri().getPath())) {
            inDir = d;
            break;
          }
        }
        // Verify we always select a different dir
        assertNotEquals(prevDir, inDir);
        // Verify we are not always selecting the next dir - that was the old
        // algorithm.
        if ((prevDir != -1) && (inDir != ((prevDir + 1) % numDirs))) {
          next_dir_not_selected_at_least_once = true;
        }
        prevDir = inDir;
        counts[inDir]++;
        result.delete();
      }
    } finally {
      rmBufferDirs();
    }
    assertTrue(next_dir_not_selected_at_least_once);
  }

  /** Two buffer dirs. The first dir does not exist & is on a read-only disk;
   * The second dir exists & is RW
   * getLocalPathForWrite with checkAccess set to false should create a parent
   * directory. With checkAccess true, the directory should not be created.
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testLocalPathForWriteDirCreation(String paramRoot, String paramPrefix)
      throws IOException {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String dir1 = buildBufferDir(root, 1);
    try {
      conf.set(CONTEXT, dir0 + "," + dir1);
      assertTrue(localFs.mkdirs(new Path(dir1)));
      BUFFER_ROOT.setReadOnly();
      Path p1 =
        dirAllocator.getLocalPathForWrite("p1/x", SMALL_FILE_SIZE, conf);
      assertTrue(localFs.getFileStatus(p1.getParent()).isDirectory());

      Path p2 =
        dirAllocator.getLocalPathForWrite("p2/x", SMALL_FILE_SIZE, conf,
            false);
      try {
        localFs.getFileStatus(p2.getParent());
      } catch (Exception e) {
        assertEquals(e.getClass(), FileNotFoundException.class);
      }
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      rmBufferDirs();
    }
  }

  /*
   * Test when mapred.local.dir not configured and called
   * getLocalPathForWrite
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testShouldNotthrowNPE(String paramRoot, String paramPrefix) throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    Configuration conf1 = new Configuration();
    try {
      dirAllocator.getLocalPathForWrite("/test", conf1);
      fail("Exception not thrown when " + CONTEXT + " is not set");
    } catch (IOException e) {
      assertEquals(CONTEXT + " not configured", e.getMessage());
    } catch (NullPointerException e) {
      fail("Lack of configuration should not have thrown a NPE.");
    }

    String  NEW_CONTEXT = CONTEXT + ".new";
    conf1.set(NEW_CONTEXT, "");
    LocalDirAllocator newDirAllocator = new LocalDirAllocator(NEW_CONTEXT);
    try {
      newDirAllocator.getLocalPathForWrite("/test", conf1);
      fail("Exception not thrown when " + NEW_CONTEXT +
          " is set to empty string");
    } catch (IOException e) {
      assertTrue(e instanceof DiskErrorException);
    } catch (NullPointerException e) {
      fail("Wrong configuration should not have thrown a NPE.");
    }

    try {
      newDirAllocator.getLocalPathToRead("/test", conf1);
      fail("Exception not thrown when " + NEW_CONTEXT +
          " is set to empty string");
    } catch (IOException e) {
      assertTrue(e instanceof DiskErrorException);
    } catch (NullPointerException e) {
      fail("Wrong configuration should not have thrown a NPE.");
    }
  }

  /** Test no side effect files are left over. After creating a temp
   * temp file, remove both the temp file and its parent. Verify that
   * no files or directories are left over as can happen when File objects
   * are mistakenly created from fully qualified path strings.
   * @throws IOException
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testNoSideEffects(String paramRoot, String paramPrefix) throws IOException {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir = buildBufferDir(root, 0);
    try {
      conf.set(CONTEXT, dir);
      File result = dirAllocator.createTmpFileForWrite(FILENAME, -1, conf);
      assertTrue(result.delete());
      assertTrue(result.getParentFile().delete());
      assertFalse(new File(dir).exists());
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      rmBufferDirs();
    }
  }

  /**
   * Test getLocalPathToRead() returns correct filename and "file" schema.
   *
   * @throws IOException
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testGetLocalPathToRead(String paramRoot, String paramPrefix) throws IOException {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir = buildBufferDir(root, 0);
    try {
      conf.set(CONTEXT, dir);
      assertTrue(localFs.mkdirs(new Path(dir)));
      File f1 = dirAllocator.createTmpFileForWrite(FILENAME, SMALL_FILE_SIZE,
          conf);
      Path p1 = dirAllocator.getLocalPathToRead(f1.getName(), conf);
      assertEquals(f1.getName(), p1.getName());
      assertEquals("file", p1.getFileSystem(conf).getUri().getScheme());
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      rmBufferDirs();
    }
  }

  /**
   * Test that {@link LocalDirAllocator#getAllLocalPathsToRead(String, Configuration)} 
   * returns correct filenames and "file" schema.
   *
   * @throws IOException
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testGetAllLocalPathsToRead(String paramRoot, String paramPrefix) throws IOException {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String dir1 = buildBufferDir(root, 1);
    try {
      conf.set(CONTEXT, dir0 + "," + dir1);
      assertTrue(localFs.mkdirs(new Path(dir0)));
      assertTrue(localFs.mkdirs(new Path(dir1)));
      
      localFs.create(new Path(dir0 + Path.SEPARATOR + FILENAME));
      localFs.create(new Path(dir1 + Path.SEPARATOR + FILENAME));

      // check both the paths are returned as paths to read:  
      final Iterable<Path> pathIterable = dirAllocator.getAllLocalPathsToRead(FILENAME, conf);
      int count = 0;
      for (final Path p: pathIterable) {
        count++;
        assertEquals(FILENAME, p.getName());
        assertEquals("file", p.getFileSystem(conf).getUri().getScheme());
      }
      assertEquals(2, count);

      // test #next() while no element to iterate any more: 
      try {
        Path p = pathIterable.iterator().next();
        assertFalse(true, "NoSuchElementException must be thrown, but returned ["+p
            +"] instead."); // exception expected
      } catch (NoSuchElementException nsee) {
        // okay
      }
      
      // test modification not allowed:
      final Iterable<Path> pathIterable2 = dirAllocator.getAllLocalPathsToRead(FILENAME, conf);
      final Iterator<Path> it = pathIterable2.iterator();
      try {
        it.remove();
        assertFalse(true); // exception expected
      } catch (UnsupportedOperationException uoe) {
        // okay
      }
    } finally {
      Shell.execCommand(new String[] { "chmod", "u+w", BUFFER_DIR_ROOT });
      rmBufferDirs();
    }
  }
  
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testRemoveContext(String paramRoot, String paramPrefix) throws IOException {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir = buildBufferDir(root, 0);
    try {
      String contextCfgItemName = "application_1340842292563_0004.app.cache.dirs";
      conf.set(contextCfgItemName, dir);
      LocalDirAllocator localDirAllocator = new LocalDirAllocator(
          contextCfgItemName);
      localDirAllocator.getLocalPathForWrite("p1/x", SMALL_FILE_SIZE, conf);
      assertTrue(LocalDirAllocator.isContextValid(contextCfgItemName));
      LocalDirAllocator.removeContext(contextCfgItemName);
      assertFalse(LocalDirAllocator.isContextValid(contextCfgItemName));
    } finally {
      rmBufferDirs();
    }
  }

  /**
   * Test to check the LocalDirAllocation for the invalid path HADOOP-8437
   *
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testGetLocalPathForWriteForInvalidPaths(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    conf.set(CONTEXT, " ");
    intercept(IOException.class, E_NO_SPACE_AVAILABLE, () ->
        dirAllocator.getLocalPathForWrite("/test", conf));
  }

  /**
   * Test to verify LocalDirAllocator log details to provide diagnostics when file creation fails.
   *
   * @throws Exception
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testGetLocalPathForWriteForLessSpace(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String dir1 = buildBufferDir(root, 1);
    conf.set(CONTEXT, dir0 + "," + dir1);
    final DiskErrorException ex = intercept(DiskErrorException.class,
        String.format("Could not find any valid local directory for %s with requested size %s",
            "p1/x", Long.MAX_VALUE - 1), "Expect a DiskErrorException.",
        () -> dirAllocator.getLocalPathForWrite("p1/x", Long.MAX_VALUE - 1, conf));
    Assertions.assertThat(ex.getMessage())
        .contains(new File(dir0).getName())
        .contains(new File(dir1).getName());
  }

  /**
   * Test that the SIZE_UNKNOWN roulette-wheel allocation raises a
   * DiskErrorException instead of an ArithmeticException when every
   * directory with positive reported capacity fails the createPath check
   * while a directory with zero capacity is still left unsearched.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testGetLocalPathForWriteWhenAllDirsFailCreate(String paramRoot,
      String paramPrefix) throws Exception {
    assumeNotWindows();
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 7);
    String dir1 = buildBufferDir(root, 8);
    File dir0File = new File(new Path(dir0).toUri().getPath());
    File dir1File = new File(new Path(dir1).toUri().getPath());
    try {
      conf.set(CONTEXT, dir0 + "," + dir1);
      assertTrue(localFs.mkdirs(new Path(dir0)));
      assertTrue(localFs.mkdirs(new Path(dir1)));
      // build and cache the allocator context while both dirs are healthy
      assertNotNull(dirAllocator.getLocalPathForWrite(FILENAME, conf));

      // dir0: delete it, then make the buffer root read-only so the
      // allocation loop cannot recreate it; it now reports zero
      // availability yet still counts towards numDirs
      assertTrue(localFs.delete(new Path(dir0), true));
      assertTrue(BUFFER_ROOT.setReadOnly());
      assertFalse(dir0File.exists());
      // dir1: still present with capacity, but no longer writable, so
      // createPath(dir1) returns null
      assertTrue(dir1File.setWritable(false));

      final DiskErrorException ex = intercept(DiskErrorException.class,
          "Could not find any valid local directory for p1/x",
          "Expect a DiskErrorException, not an ArithmeticException.",
          () -> dirAllocator.getLocalPathForWrite("p1/x", conf));
      Assertions.assertThat(ex.getMessage())
          .contains(dir0File.getName())
          .contains(dir1File.getName());
    } finally {
      Shell.execCommand(Shell.getSetPermissionCommand("u+w", false,
                                                      BUFFER_DIR_ROOT));
      dir1File.setWritable(true);
      rmBufferDirs();
    }
  }

  /**
   * Test for HADOOP-18636 LocalDirAllocator cannot recover from directory tree deletion.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testDirectoryRecovery(String paramRoot, String paramPrefix) throws Throwable {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String subdir = dir0 + "/subdir1/subdir2";

    conf.set(CONTEXT, subdir);
    // get local path and an ancestor
    final Path pathForWrite = dirAllocator.getLocalPathForWrite("file", -1, conf);
    final Path ancestor = pathForWrite.getParent().getParent();

    // delete that ancestor
    localFs.delete(ancestor, true);
    // and expect to get a new file back
    dirAllocator.getLocalPathForWrite("file2", -1, conf);
  }

  /**
   * Test for HADOOP-19554. LocalDirAllocator still doesn't always recover
   * from directory tree deletion.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testDirectoryRecoveryKnownSize(String paramRoot, String paramPrefix) throws Throwable {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String subdir = dir0 + "/subdir1/subdir2";

    conf.set(CONTEXT, subdir);
    // get local path and an ancestor
    final Path pathForWrite = dirAllocator.getLocalPathForWrite("file", 512, conf);
    final Path ancestor = pathForWrite.getParent().getParent();

    // delete that ancestor
    localFs.delete(ancestor, true);
    // and expect to get a new file back
    dirAllocator.getLocalPathForWrite("file2", -1, conf);
  }

  private static File localDirFile(String dir) {
    return new File(new Path(dir).toUri().getPath()).getAbsoluteFile();
  }

  /** A DiskValidator that records every directory it is asked to check. */
  private static final class RecordingDiskValidator implements DiskValidator {
    private final List<File> checked = new CopyOnWriteArrayList<>();
    private volatile File failUnder;

    @Override
    public void checkStatus(File dir) throws DiskErrorException {
      File abs = dir.getAbsoluteFile();
      checked.add(abs);
      if (failUnder != null && abs.toPath().startsWith(failUnder.toPath())) {
        throw new DiskErrorException("Injected failure for " + abs);
      }
    }
  }

  /**
   * Test for YARN-11906: with ReadWriteDiskValidator, getLocalPathForWrite
   * must create the missing parent directories, as it does with the default
   * BasicDiskValidator, instead of rejecting every local directory.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testReadWriteValidatorCreatesMissingParent(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 0);
    String dir1 = buildBufferDir(root, 1);
    String rwContext = CONTEXT + ".rw.parent";
    try {
      conf.set(rwContext, dir0 + "," + dir1);
      LocalDirAllocator rwAllocator = new LocalDirAllocator(rwContext,
          DiskValidatorFactory.getInstance(ReadWriteDiskValidator.NAME));
      Path p1 = rwAllocator.getLocalPathForWrite("app_1/container_1/x", conf);
      assertTrue(localFs.getFileStatus(p1.getParent()).isDirectory());
      Path p2 = rwAllocator.getLocalPathForWrite("app_1/container_2/x",
          SMALL_FILE_SIZE, conf);
      assertTrue(localFs.getFileStatus(p2.getParent()).isDirectory());
    } finally {
      LocalDirAllocator.removeContext(rwContext);
      conf.unset(rwContext);
      rmBufferDirs();
    }
  }

  /**
   * Test for YARN-11908: the configured DiskValidator must only be asked to
   * check the configured local directories, never the per-request parents,
   * so validators that keep per-directory state stay bounded.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testValidatorOnlyChecksLocalDirs(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 2);
    String dir1 = buildBufferDir(root, 3);
    String context = CONTEXT + ".recording";
    RecordingDiskValidator validator = new RecordingDiskValidator();
    try {
      conf.set(context, dir0 + "," + dir1);
      LocalDirAllocator allocator = new LocalDirAllocator(context, validator);
      for (int i = 0; i < 10; i++) {
        allocator.getLocalPathForWrite("app_2/container_" + i + "/x", conf);
        allocator.getLocalPathForWrite("app_2/container_" + i + "/y",
            SMALL_FILE_SIZE, conf);
      }
      Set<File> localDirs = new HashSet<>(
          Arrays.asList(localDirFile(dir0), localDirFile(dir1)));
      assertFalse(validator.checked.isEmpty());
      for (File checked : validator.checked) {
        assertTrue(localDirs.contains(checked), "Validator called on "
            + checked + ", expected one of " + localDirs);
      }
    } finally {
      LocalDirAllocator.removeContext(context);
      conf.unset(context);
      rmBufferDirs();
    }
  }

  /**
   * Test for YARN-11908 with the real ReadWriteDiskValidator: a metrics
   * source is registered for the local directory, and none for the
   * per-request parent directories.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testReadWriteValidatorMetricsPerLocalDir(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 4);
    String rwContext = CONTEXT + ".rw.metrics";
    String sourcePrefix = "ReadWriteDiskValidatorMetrics,dir=";
    try {
      conf.set(rwContext, dir0);
      LocalDirAllocator rwAllocator = new LocalDirAllocator(rwContext,
          DiskValidatorFactory.getInstance(ReadWriteDiskValidator.NAME));
      Path p = null;
      for (int i = 0; i < 10; i++) {
        p = rwAllocator.getLocalPathForWrite(
            "app_3/container_" + i + "/x", conf);
        String parent = new File(p.getParent().toUri().getPath()).toString();
        assertNull(
            DefaultMetricsSystem.instance().getSource(sourcePrefix + parent),
            "Metrics source registered for " + parent);
      }
      // The validator runs on the local dir, under the same name that
      // confChanged and the NodeManager disk checker use.
      String localDir =
          new File(p.getParent().getParent().getParent().toUri().getPath())
              .toString();
      assertNotNull(
          DefaultMetricsSystem.instance().getSource(sourcePrefix + localDir),
          "No metrics source for local dir " + localDir);
    } finally {
      LocalDirAllocator.removeContext(rwContext);
      conf.unset(rwContext);
      rmBufferDirs();
    }
  }

  /**
   * A local directory whose configured DiskValidator starts failing after the
   * context was built must be skipped by getLocalPathForWrite.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testFailingValidatorSkipsLocalDir(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 5);
    String dir1 = buildBufferDir(root, 6);
    String context = CONTEXT + ".failing";
    RecordingDiskValidator validator = new RecordingDiskValidator();
    try {
      conf.set(context, dir0 + "," + dir1);
      LocalDirAllocator allocator = new LocalDirAllocator(context, validator);
      // build the context with both directories healthy
      allocator.getLocalPathForWrite("warmup/x", conf);
      validator.failUnder = localDirFile(dir0);
      java.nio.file.Path good = localDirFile(dir1).toPath();
      for (int i = 0; i < 10; i++) {
        Path p1 = allocator.getLocalPathForWrite("p" + i + "/x", conf);
        Path p2 = allocator.getLocalPathForWrite("q" + i + "/x",
            SMALL_FILE_SIZE, conf);
        for (Path p : new Path[] {p1, p2}) {
          assertTrue(new File(p.toUri().getPath()).getAbsoluteFile()
              .toPath().startsWith(good), p + " is not under " + good);
        }
      }
      // nothing is created in a local directory that fails validation
      for (int i = 0; i < 10; i++) {
        assertFalse(new File(localDirFile(dir0), "p" + i).exists());
        assertFalse(new File(localDirFile(dir0), "q" + i).exists());
      }
    } finally {
      LocalDirAllocator.removeContext(context);
      conf.unset(context);
      rmBufferDirs();
    }
  }

  /**
   * A local directory where the requested parent is a regular file must be
   * skipped, even if the local directory itself passes the validation.
   */
  @Timeout(value = 30)
  @MethodSource("params")
  @ParameterizedTest
  public void testParentIsRegularFileSkipsLocalDir(String paramRoot, String paramPrefix)
      throws Exception {
    initTestLocalDirAllocator(paramRoot, paramPrefix);
    String dir0 = buildBufferDir(root, 7);
    String dir1 = buildBufferDir(root, 8);
    String rwContext = CONTEXT + ".rw.file";
    try {
      conf.set(rwContext, dir0 + "," + dir1);
      LocalDirAllocator rwAllocator = new LocalDirAllocator(rwContext,
          DiskValidatorFactory.getInstance(ReadWriteDiskValidator.NAME));
      // build the context, which creates both local directories
      rwAllocator.getLocalPathForWrite("warmup/x", conf);
      assertTrue(new File(localDirFile(dir0), "blocked").createNewFile());
      java.nio.file.Path good = localDirFile(dir1).toPath();
      for (int i = 0; i < 10; i++) {
        Path p1 = rwAllocator.getLocalPathForWrite("blocked/x", conf);
        Path p2 = rwAllocator.getLocalPathForWrite("blocked/y",
            SMALL_FILE_SIZE, conf);
        for (Path p : new Path[] {p1, p2}) {
          assertTrue(new File(p.toUri().getPath()).getAbsoluteFile()
              .toPath().startsWith(good), p + " is not under " + good);
        }
      }
    } finally {
      LocalDirAllocator.removeContext(rwContext);
      conf.unset(rwContext);
      rmBufferDirs();
    }
  }

}

