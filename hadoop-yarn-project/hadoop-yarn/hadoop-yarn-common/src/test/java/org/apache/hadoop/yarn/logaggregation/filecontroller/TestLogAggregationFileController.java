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

package org.apache.hadoop.yarn.logaggregation.filecontroller;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatcher;
import org.mockito.Mockito;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.yarn.api.records.ApplicationAttemptId;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.NodeId;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.logaggregation.ContainerLogMeta;
import org.apache.hadoop.yarn.logaggregation.ContainerLogsRequest;
import org.apache.hadoop.yarn.logaggregation.LogAggregationUtils;
import org.apache.hadoop.yarn.logaggregation.TestContainerLogsUtils;
import org.apache.hadoop.yarn.logaggregation.filecontroller.tfile.LogAggregationTFileController;

import static org.apache.hadoop.yarn.logaggregation.filecontroller.LogAggregationFileController.TLDIR_PERMISSIONS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Test for the abstract {@link LogAggregationFileController} class,
 * checking its core functionality.
 */
public class TestLogAggregationFileController {

  @Test
  void testRemoteDirCreationDefault() throws Exception {
    FileSystem fs = mock(FileSystem.class);
    doReturn(new URI("")).when(fs).getUri();
    doThrow(FileNotFoundException.class).when(fs)
        .getFileStatus(any(Path.class));

    Configuration conf = new Configuration();
    LogAggregationFileController controller = mock(
        LogAggregationFileController.class, Mockito.CALLS_REAL_METHODS);
    doReturn(fs).when(controller).getFileSystem(any(Configuration.class));

    UserGroupInformation ugi = UserGroupInformation.createUserForTesting(
        "yarn_user", new String[]{"yarn_group", "other_group"});
    UserGroupInformation.setLoginUser(ugi);

    controller.initialize(conf, "TFile");
    controller.verifyAndCreateRemoteLogDir();

    verify(fs).setOwner(any(), eq("yarn_user"), eq("yarn_group"));
  }

  @Test
  void testRemoteDirCreationWithCustomGroup() throws Exception {
    String testGroupName = "testGroup";

    FileSystem fs = mock(FileSystem.class);
    doReturn(new URI("")).when(fs).getUri();
    doThrow(FileNotFoundException.class).when(fs)
        .getFileStatus(any(Path.class));

    Configuration conf = new Configuration();
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR_GROUPNAME, testGroupName);
    LogAggregationFileController controller = mock(
        LogAggregationFileController.class, Mockito.CALLS_REAL_METHODS);
    doReturn(fs).when(controller).getFileSystem(any(Configuration.class));

    UserGroupInformation ugi = UserGroupInformation.createUserForTesting(
        "yarn_user", new String[]{"yarn_group", "other_group"});
    UserGroupInformation.setLoginUser(ugi);

    controller.initialize(conf, "TFile");
    controller.verifyAndCreateRemoteLogDir();

    verify(fs).setOwner(any(), eq("yarn_user"), eq(testGroupName));
  }

  @Test
  void testCleanOldLogsKeepsFilesOfNodeWithSameSuffix(@TempDir File tempDir)
      throws Exception {
    Configuration conf = new Configuration();
    conf.setInt(YarnConfiguration.NM_LOG_AGGREGATION_NUM_LOG_FILES_SIZE_PER_APP, 2);
    LogAggregationFileController controller = mock(
        LogAggregationFileController.class, Mockito.CALLS_REAL_METHODS);
    controller.initialize(conf, "TFile");

    NodeId thisNode = NodeId.newInstance("nm1.example.com", 8041);
    NodeId otherNode = NodeId.newInstance("dev-nm1.example.com", 8041);
    File appDir = new File(tempDir, "application_1_0001");
    assertTrue(appDir.mkdirs());
    File[] otherNodeFiles = {
        createLogFile(appDir, LogAggregationUtils.getNodeString(otherNode) + "_1000", 1000),
        createLogFile(appDir, LogAggregationUtils.getNodeString(otherNode) + "_2000", 2000)};
    createLogFile(appDir, LogAggregationUtils.getNodeString(thisNode) + "_3000", 3000);

    Path thisNodeLogFile = new Path(appDir.getAbsolutePath(),
        LogAggregationUtils.getNodeString(thisNode));
    controller.cleanOldLogs(thisNodeLogFile, thisNode,
        UserGroupInformation.getCurrentUser());

    for (File otherNodeFile : otherNodeFiles) {
      assertTrue(otherNodeFile.exists(),
          "cleanOldLogs deleted " + otherNodeFile.getName() + " of another node whose"
              + " name only ends with this node's name");
    }
  }

  @Test
  void testTFileReadForNodeIgnoresFilesOfNodeWithSameSuffix(@TempDir File tempDir)
      throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(YarnConfiguration.LOG_AGGREGATION_ENABLED, true);
    conf.setStrings(YarnConfiguration.LOG_AGGREGATION_FILE_FORMATS, "TFile");
    conf.setClass(String.format(
        YarnConfiguration.LOG_AGGREGATION_FILE_CONTROLLER_FMT, "TFile"),
        LogAggregationTFileController.class, LogAggregationFileController.class);
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR, tempDir.getAbsolutePath());
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR_SUFFIX, "logs");
    FileSystem fs = FileSystem.getLocal(conf);
    String user = "testUser";
    String logFileName = "syslog";
    ApplicationId appId = ApplicationId.newInstance(200, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);
    ContainerId thisContainer = ContainerId.newContainerId(attemptId, 1);
    ContainerId otherContainer = ContainerId.newContainerId(attemptId, 2);
    NodeId thisNode = NodeId.newInstance("nm1.example.com", 8041);
    NodeId otherNode = NodeId.newInstance("dev-nm1.example.com", 8041);
    String rootLocalLogDir = new File(tempDir, "local").getAbsolutePath();

    TestContainerLogsUtils.createContainerLogFileInRemoteFS(conf, fs,
        rootLocalLogDir, appId, Collections.singletonMap(otherContainer, "other-node-log"),
        otherNode, logFileName, user, true);
    TestContainerLogsUtils.createContainerLogFileInRemoteFS(conf, fs,
        rootLocalLogDir, appId, Collections.singletonMap(thisContainer, "this-node-log"),
        thisNode, logFileName, user, false);

    ContainerLogsRequest request = new ContainerLogsRequest();
    request.setAppId(appId);
    request.setAppOwner(user);
    request.setNodeId(thisNode.toString());
    request.setBytes(Long.MAX_VALUE);
    LogAggregationFileController reader =
        new LogAggregationFileControllerFactory(conf).getFileControllerForRead(appId, user);
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    assertTrue(reader.readAggregatedLogs(request, output));

    String logs = output.toString(StandardCharsets.UTF_8.name());
    assertThat(logs).contains("this-node-log");
    assertFalse(logs.contains("other-node-log"),
        "TFile read for " + thisNode + " returned the log of " + otherNode);
  }

  @Test
  void testTFileReadMetaForNodeIgnoresFilesOfNodeWithSameSuffix(
      @TempDir File tempDir) throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(YarnConfiguration.LOG_AGGREGATION_ENABLED, true);
    conf.setStrings(YarnConfiguration.LOG_AGGREGATION_FILE_FORMATS, "TFile");
    conf.setClass(String.format(
        YarnConfiguration.LOG_AGGREGATION_FILE_CONTROLLER_FMT, "TFile"),
        LogAggregationTFileController.class, LogAggregationFileController.class);
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR, tempDir.getAbsolutePath());
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR_SUFFIX, "logs");
    FileSystem fs = FileSystem.getLocal(conf);
    String user = "testUser";
    String logFileName = "syslog";
    ApplicationId appId = ApplicationId.newInstance(200, 1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);
    ContainerId thisContainer = ContainerId.newContainerId(attemptId, 1);
    ContainerId otherContainer = ContainerId.newContainerId(attemptId, 2);
    NodeId thisNode = NodeId.newInstance("nm1.example.com", 8041);
    NodeId otherNode = NodeId.newInstance("dev-nm1.example.com", 8041);
    String rootLocalLogDir = new File(tempDir, "local").getAbsolutePath();

    TestContainerLogsUtils.createContainerLogFileInRemoteFS(conf, fs,
        rootLocalLogDir, appId, Collections.singletonMap(otherContainer, "other-node-log"),
        otherNode, logFileName, user, true);
    TestContainerLogsUtils.createContainerLogFileInRemoteFS(conf, fs,
        rootLocalLogDir, appId, Collections.singletonMap(thisContainer, "this-node-log"),
        thisNode, logFileName, user, false);

    ContainerLogsRequest request = new ContainerLogsRequest();
    request.setAppId(appId);
    request.setAppOwner(user);
    request.setNodeId(thisNode.toString());
    LogAggregationFileController reader =
        new LogAggregationFileControllerFactory(conf).getFileControllerForRead(appId, user);
    List<ContainerLogMeta> meta = reader.readAggregatedLogsMeta(request);

    assertThat(meta).extracting(ContainerLogMeta::getContainerId)
        .containsExactly(thisContainer.toString());
  }

  private static File createLogFile(File dir, String name, long modificationTime)
      throws IOException {
    File file = new File(dir, name);
    assertTrue(file.createNewFile());
    assertTrue(file.setLastModified(modificationTime));
    return file;
  }

  private static class PathContainsString implements ArgumentMatcher<Path> {
    private final String expected;

    PathContainsString(String expected) {
      this.expected = expected;
    }

    @Override
    public boolean matches(Path path) {
      return path.getName().contains(expected);
    }

    @Override
    public String toString() {
      return "Path with name=" + expected;
    }
  }

  @Test
  void testRemoteDirCreationWithCustomUser() throws Exception {
    LogAggregationFileController controller = mock(
        LogAggregationFileController.class, Mockito.CALLS_REAL_METHODS);
    FileSystem fs = mock(FileSystem.class);
    setupCustomUserMocks(controller, fs, "/tmp/logs");

    controller.initialize(new Configuration(), "TFile");
    controller.fsSupportsChmod = false;

    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs);
    assertTrue(controller.fsSupportsChmod);

    doThrow(UnsupportedOperationException.class).when(fs).setPermission(any(), any());
    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs); // still once -> cached
    assertTrue(controller.fsSupportsChmod);

    controller.fsSupportsChmod = false;
    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs); // still once -> cached
    assertTrue(controller.fsSupportsChmod);
  }

  @Test
  void testRemoteDirCreationWithCustomUserFsChmodNotSupported() throws Exception {
    LogAggregationFileController controller = mock(
        LogAggregationFileController.class, Mockito.CALLS_REAL_METHODS);
    FileSystem fs = mock(FileSystem.class);
    setupCustomUserMocks(controller, fs, "/tmp/logs2");
    doThrow(UnsupportedOperationException.class).when(fs).setPermission(any(), any());

    Configuration conf = new Configuration();
    conf.set(YarnConfiguration.NM_REMOTE_APP_LOG_DIR, "/tmp/logs2");
    controller.initialize(conf, "TFile");
    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs);
    assertFalse(controller.fsSupportsChmod);

    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs); // still once -> cached
    assertFalse(controller.fsSupportsChmod);

    controller.fsSupportsChmod = true;
    controller.verifyAndCreateRemoteLogDir();
    assertPermissionFileWasUsedOneTime(fs); // still once -> cached
    assertFalse(controller.fsSupportsChmod);
  }

  private static void setupCustomUserMocks(LogAggregationFileController controller,
                                           FileSystem fs, String path)
      throws URISyntaxException, IOException {
    doReturn(new URI("")).when(fs).getUri();
    doReturn(new FileStatus(128, false, 0, 64, System.currentTimeMillis(),
        System.currentTimeMillis(), new FsPermission(TLDIR_PERMISSIONS),
        "not_yarn_user", "yarn_group", new Path(path))).when(fs)
        .getFileStatus(any(Path.class));
    doReturn(fs).when(controller).getFileSystem(any(Configuration.class));

    UserGroupInformation ugi = UserGroupInformation.createUserForTesting(
        "yarn_user", new String[]{"yarn_group", "other_group"});
    UserGroupInformation.setLoginUser(ugi);
  }

  private static void assertPermissionFileWasUsedOneTime(FileSystem fs) throws IOException {
    verify(fs, times(1))
        .createNewFile(argThat(new PathContainsString(".permission_check")));
    verify(fs, times(1))
        .setPermission(argThat(new PathContainsString(".permission_check")),
        eq(new FsPermission(TLDIR_PERMISSIONS)));
    verify(fs, times(1))
        .delete(argThat(new PathContainsString(".permission_check")), eq(false));
  }
}
