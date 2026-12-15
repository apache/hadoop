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

package org.apache.hadoop.fs.s3a.impl;

import java.util.concurrent.ForkJoinPool;

import org.junit.jupiter.api.Test;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.s3a.S3AFileStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Tests for directory deletion with a single request. */
public class TestDeleteOperation {

  @Test
  public void testSingleDeleteWithUploadPurge() throws Exception {
    Path path = new Path("/dir");
    StoreContext context = mock(StoreContext.class);
    when(context.pathToKey(path)).thenReturn("dir");
    when(context.createThrottledExecutor(1))
        .thenReturn(ForkJoinPool.commonPool());
    when(context.getExecutor()).thenReturn(ForkJoinPool.commonPool());
    OperationCallbacks callbacks = mock(OperationCallbacks.class);
    when(callbacks.abortMultipartUploadsUnderPrefix("dir/")).thenReturn(2L);
    DeleteOperation delete = new DeleteOperation(context,
        new S3AFileStatus(false, path, "owner"), true, callbacks, 1, true, true);

    assertThat(delete.execute()).isTrue();
    assertThat(delete.getUploadsAborted()).contains(2L);
    verify(callbacks).abortMultipartUploadsUnderPrefix("dir/");
    verify(callbacks).deleteObjectAtPath(path, "dir/", false);
    verifyNoMoreInteractions(callbacks);
  }
}
