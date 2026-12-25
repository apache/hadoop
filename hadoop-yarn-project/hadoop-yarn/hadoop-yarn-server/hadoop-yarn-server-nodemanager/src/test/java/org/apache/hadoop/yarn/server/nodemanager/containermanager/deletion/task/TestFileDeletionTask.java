/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.yarn.server.nodemanager.containermanager.deletion.task;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.yarn.proto.YarnServerNodemanagerRecoveryProtos.DeletionServiceDeleteTaskProto;
import org.apache.hadoop.yarn.server.nodemanager.DeletionService;
import org.apache.hadoop.yarn.server.nodemanager.recovery.NMStateStoreService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test the attributes of the {@link FileDeletionTask} class.
 */
public class TestFileDeletionTask {

  private static final int ID = 0;
  private static final String USER = "user";
  private static final Path SUBDIR = new Path("subdir");
  private static final Path BASEDIR = new Path("basedir");

  @TempDir
  private java.nio.file.Path testDir;

  private List<Path> baseDirs = new ArrayList<>();
  private DeletionService deletionService;
  private FileDeletionTask deletionTask;

  @BeforeEach
  public void setUp() throws Exception {
    deletionService = mock(DeletionService.class);
    when(deletionService.getStateStore()).thenReturn(mock(NMStateStoreService.class));
    baseDirs.add(BASEDIR);
    deletionTask = new FileDeletionTask(ID, deletionService, USER, SUBDIR,
        baseDirs);
  }

  @AfterEach
  public void tearDown() throws Exception {
    baseDirs.clear();
  }

  @Test
  public void testGetUser() throws Exception {
    assertEquals(USER, deletionTask.getUser());
  }

  @Test
  public void testGetSubDir() throws Exception {
    assertEquals(SUBDIR, deletionTask.getSubDir());
  }

  @Test
  public void testGetBaseDirs() throws Exception {
    assertEquals(1, deletionTask.getBaseDirs().size());
    assertEquals(baseDirs, deletionTask.getBaseDirs());
  }

  @Test
  public void testConvertDeletionTaskToProto() throws Exception {
    DeletionServiceDeleteTaskProto proto =
        deletionTask.convertDeletionTaskToProto();
    assertEquals(ID, proto.getId());
    assertEquals(USER, proto.getUser());
    assertEquals(SUBDIR, new Path(proto.getSubdir()));
    assertEquals(BASEDIR, new Path(proto.getBasedirs(0)));
    assertEquals(1, proto.getBasedirsCount());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testFailedDeletionBlocksSuccessor(boolean useBaseDirs)
      throws Exception {
    assumeTrue(Files.getFileStore(testDir)
        .supportsFileAttributeView(PosixFileAttributeView.class));
    java.nio.file.Path parent = Files.createDirectory(testDir.resolve("parent"));
    java.nio.file.Path file = Files.createFile(parent.resolve("file"));
    Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(parent);
    Files.setPosixFilePermissions(parent, PosixFilePermissions.fromString("r-x------"));
    try {
      assumeFalse(Files.isWritable(parent), "Requires an unprivileged user");
      FileDeletionTask task = createDeletionTask(file, useBaseDirs);
      FileDeletionTask successor = createDeletionTask(parent, false);
      task.addDeletionTaskDependency(successor);

      task.run();

      assertFalse(task.getSucess());
      assertTrue(Files.exists(file));
      assertFalse(successor.getSucess());
      verify(deletionService, never()).delete(successor);
    } finally {
      Files.setPosixFilePermissions(parent, permissions);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testSuccessfulDeletionSchedulesSuccessor(boolean useBaseDirs)
      throws Exception {
    java.nio.file.Path file = Files.createFile(testDir.resolve("file"));
    FileDeletionTask task = createDeletionTask(file, useBaseDirs);
    FileDeletionTask successor = createDeletionTask(testDir, false);
    task.addDeletionTaskDependency(successor);

    task.run();

    assertTrue(task.getSucess());
    assertFalse(Files.exists(file));
    verify(deletionService).delete(successor);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMissingPathIsSuccessful(boolean useBaseDirs) {
    FileDeletionTask task = createDeletionTask(testDir.resolve("missing"), useBaseDirs);

    task.run();

    assertTrue(task.getSucess());
  }

  private FileDeletionTask createDeletionTask(java.nio.file.Path file, boolean useBaseDirs) {
    return new FileDeletionTask(deletionService, null,
        useBaseDirs ? new Path(file.getFileName().toString()) : new Path(file.toUri()),
        useBaseDirs ? Collections.singletonList(new Path(file.getParent().toUri())) : null);
  }
}
