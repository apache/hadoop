/*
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

package org.apache.hadoop.fs.s3a.commit.magic;

import java.io.IOException;
import java.util.Collections;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileSystemTestHelper;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.hadoop.fs.s3a.commit.files.SinglePendingCommit;
import org.apache.hadoop.fs.s3a.impl.StoreContext;
import org.apache.hadoop.fs.s3a.statistics.CommitterStatistics;
import org.apache.hadoop.fs.store.audit.AuditSpanSource;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskID;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;

import static org.apache.hadoop.fs.s3a.commit.CommitConstants.FS_S3A_COMMITTER_MAGIC_TRACK_COMMITS_IN_MEMORY_ENABLED;
import static org.apache.hadoop.fs.s3a.commit.InternalCommitterConstants.FS_S3A_COMMITTER_UUID;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for task setup and commit checks in the magic committer.
 * With in-memory commit tracking an empty task attempt must not touch the
   * store. With the flag off, setup recreates the task attempt directory.
 */
public class TestMagicS3GuardCommitter {

  private static final Path OUTPUT_PATH =
      new Path("s3a://magic-committer-test/output");
  private static final TaskAttemptID TASK_ATTEMPT_ID = new TaskAttemptID(
      new TaskID("job", 1, TaskType.MAP, 2), 3);

  private TaskAttemptContext context;
  private S3AFileSystem fileSystem;

  @BeforeEach
  public void setup() throws Exception {
    Configuration conf = new Configuration();
    conf.set(FS_S3A_COMMITTER_UUID, "magic-test-job");
    context = new TaskAttemptContextImpl(conf, TASK_ATTEMPT_ID);
    fileSystem = mock(S3AFileSystem.class);
    when(fileSystem.isMagicCommitEnabled()).thenReturn(true);
    when(fileSystem.isMultipartUploadEnabled()).thenReturn(true);
    when(fileSystem.createStoreContext()).thenReturn(mock(StoreContext.class));
    when(fileSystem.getAuditSpanSource()).thenReturn(mock(AuditSpanSource.class));
    when(fileSystem.newCommitterStatistics()).thenReturn(mock(CommitterStatistics.class));
    when(fileSystem.isMagicCommitPath(any(Path.class))).thenReturn(true);
    when(fileSystem.makeQualified(any(Path.class)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    // bind the mock into the FS cache so the committer resolves it from the
    // output path, as it does in production.
    FileSystemTestHelper.addFileSystemForTesting(OUTPUT_PATH.toUri(), conf,
        fileSystem);
  }

  @AfterEach
  public void teardown() throws Exception {
    FileSystem.closeAll();
    InMemoryMagicCommitTracker.getTaskAttemptIdToMpuMetadata()
        .remove(TASK_ATTEMPT_ID.toString());
  }

  @Test
  public void testInMemoryEmptyTaskSkipsFileSystemOperations()
      throws Exception {
    MagicS3GuardCommitter committer = createCommitter(true);

    committer.setupTask(context);

    assertFalse(committer.needsTaskCommit(context));
    verify(fileSystem, never()).delete(any(Path.class), anyBoolean());
    verify(fileSystem, never()).mkdirs(any(Path.class));
    verify(fileSystem, never()).exists(any(Path.class));
  }

  @Test
  public void testInMemoryTaskWithZeroByteFileNeedsTaskCommit()
      throws Exception {
    MagicS3GuardCommitter committer = createCommitter(true);
    SinglePendingCommit pendingCommit = new SinglePendingCommit();
    pendingCommit.setLength(0);
    InMemoryMagicCommitTracker.getTaskAttemptIdToMpuMetadata().put(
        TASK_ATTEMPT_ID.toString(),
        Collections.singletonList(pendingCommit));

    assertTrue(committer.needsTaskCommit(context));
    assertTrue(committer.needsTaskCommit(context));
    verify(fileSystem, never()).exists(any(Path.class));
  }

  @Test
  public void testS3TrackingKeepsExistingTaskPathBehavior() throws Exception {
    MagicS3GuardCommitter committer = createCommitter(false);

    committer.setupTask(context);

    assertTrue(committer.needsTaskCommit(context));
    verify(fileSystem).mkdirs(committer.getTaskAttemptPath(context));
    verify(fileSystem).delete(committer.getTaskAttemptPath(context), true);
  }

  private MagicS3GuardCommitter createCommitter(boolean trackInMemory)
      throws IOException {
    context.getConfiguration().setBoolean(
        FS_S3A_COMMITTER_MAGIC_TRACK_COMMITS_IN_MEMORY_ENABLED, trackInMemory);
    return new MagicS3GuardCommitter(OUTPUT_PATH, context);
  }
}
