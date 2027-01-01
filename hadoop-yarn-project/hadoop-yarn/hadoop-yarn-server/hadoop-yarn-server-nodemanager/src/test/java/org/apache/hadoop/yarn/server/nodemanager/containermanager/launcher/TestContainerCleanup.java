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

package org.apache.hadoop.yarn.server.nodemanager.containermanager.launcher;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.yarn.api.records.ApplicationAttemptId;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.ContainerLaunchContext;
import org.apache.hadoop.yarn.api.records.SignalContainerCommand;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.event.Dispatcher;
import org.apache.hadoop.yarn.event.InlineDispatcher;
import org.apache.hadoop.yarn.server.nodemanager.ContainerExecutor;
import org.apache.hadoop.yarn.server.nodemanager.Context;
import org.apache.hadoop.yarn.server.nodemanager.DeletionService;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.Container;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.deletion.task.DockerContainerDeletionTask;
import org.apache.hadoop.yarn.server.nodemanager.executor.ContainerSignalContext;
import org.apache.hadoop.yarn.server.nodemanager.executor.ContainerStartContext;
import org.apache.hadoop.yarn.server.nodemanager.recovery.NMStateStoreService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.hadoop.yarn.conf.YarnConfiguration.NM_SLEEP_DELAY_BEFORE_SIGKILL_MS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link ContainerCleanup}.
 */
public class TestContainerCleanup {

  private YarnConfiguration conf;
  private ContainerId containerId;
  private ContainerExecutor executor;
  private ContainerLaunch launch;
  private ContainerCleanup cleanup;
  private Context context;
  private Dispatcher dispatcher;
  private Container container;

  @BeforeEach
  public void setup() throws Exception {
    conf = new YarnConfiguration();
    conf.setLong(NM_SLEEP_DELAY_BEFORE_SIGKILL_MS, 60000);
    context = mock(Context.class);
    NMStateStoreService storeService = mock(NMStateStoreService.class);
    when(context.getNMStateStore()).thenReturn(storeService);

    dispatcher = new InlineDispatcher();
    executor = mock(ContainerExecutor.class);
    when(executor.signalContainer(Mockito.any(
        ContainerSignalContext.class))).thenReturn(true);

    ApplicationId appId = ApplicationId.newInstance(System.currentTimeMillis(),
        1);
    ApplicationAttemptId attemptId = ApplicationAttemptId.newInstance(appId, 1);
    containerId = ContainerId.newContainerId(attemptId, 1);
    container = mock(Container.class);

    when(container.getContainerId()).thenReturn(containerId);

    launch = mock(ContainerLaunch.class);
    launch.containerAlreadyLaunched = new AtomicBoolean(false);
    launch.completed = new AtomicBoolean(false);

    launch.pidFilePath = new Path("target/" + containerId.toString() + ".pid");
    when(launch.getContainerPid()).thenReturn(containerId.toString());

    cleanup = new ContainerCleanup(context, conf, dispatcher, executor,
        container, launch);
  }

  @Test
  public void testNoCleanupWhenContainerNotLaunched() throws IOException {
    cleanup.run();
    verify(launch, Mockito.times(0)).signalContainer(
        Mockito.any(SignalContainerCommand.class));
  }

  @Test
  public void testCleanup() throws Exception {
    launch.containerAlreadyLaunched.set(true);
    cleanup.run();
    ArgumentCaptor<ContainerSignalContext> captor =
        ArgumentCaptor.forClass(ContainerSignalContext.class);

    verify(executor, Mockito.times(1)).signalContainer(captor.capture());
    assertEquals(ContainerExecutor.Signal.TERM,
        captor.getValue().getSignal(), "signal");
  }

  @Test
  public void testFailedExitCleanup() throws Exception {
    launch.completed.set(true);
    cleanup.run();
    ArgumentCaptor<ContainerSignalContext> captor =
        ArgumentCaptor.forClass(ContainerSignalContext.class);

    verify(executor, Mockito.times(1)).signalContainer(captor.capture());
    assertEquals(ContainerExecutor.Signal.TERM,
        captor.getValue().getSignal(), "signal");
  }

  @Test
  public void testDockerCleanupPreservesExitCodeWhileLaunchIsRunning()
      throws Exception {
    DeletionService deletionService = enableDockerCleanup();
    AtomicBoolean dockerRemoved = new AtomicBoolean();
    doAnswer(invocation -> {
      dockerRemoved.set(true);
      return null;
    }).when(deletionService).delete(any(DockerContainerDeletionTask.class));

    CountDownLatch launchStarted = new CountDownLatch(1);
    CountDownLatch finishExitInspection = new CountDownLatch(1);
    CountDownLatch reapStarted = new CountDownLatch(1);
    int expectedExitCode = ContainerExecutor.ExitCode.FORCE_KILLED.getExitCode();
    when(executor.launchContainer(any())).thenAnswer(invocation -> {
      launchStarted.countDown();
      assertTrue(finishExitInspection.await(10, TimeUnit.SECONDS));
      // Model container-executor losing exit metadata after docker rm.
      return dockerRemoved.get() ? 255 : expectedExitCode;
    });
    when(executor.reapContainer(any())).thenReturn(true);

    ContainerLaunch dockerLaunch = spy(new ContainerLaunch(context, conf,
        dispatcher, executor, null, container, null, null));
    dockerLaunch.containerAlreadyLaunched.set(true);
    doReturn(0).when(dockerLaunch).prepareForLaunch(any());
    doReturn(containerId.toString()).when(dockerLaunch).getContainerPid();
    doReturn(new Path("target")).when(dockerLaunch).getContainerWorkDir();
    doNothing().when(dockerLaunch).cleanupContainerFiles(any());
    doAnswer(invocation -> {
      reapStarted.countDown();
      return invocation.callRealMethod();
    }).when(dockerLaunch).reapContainer();
    cleanup = new ContainerCleanup(context, conf, dispatcher, executor,
        container, dockerLaunch);

    ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      Future<Integer> exitCode = threads.submit(() -> dockerLaunch.launchContainer(
          new ContainerStartContext.Builder().setContainer(container).build()));
      assertTrue(launchStarted.await(10, TimeUnit.SECONDS));
      Future<?> cleanupResult = threads.submit(cleanup);
      assertTrue(reapStarted.await(10, TimeUnit.SECONDS));
      finishExitInspection.countDown();

      assertEquals(expectedExitCode, exitCode.get(10, TimeUnit.SECONDS));
      cleanupResult.get(10, TimeUnit.SECONDS);
      verify(deletionService).delete(any(DockerContainerDeletionTask.class));
    } finally {
      finishExitInspection.countDown();
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDockerRemovalStillScheduledWhenReapingFails() throws Exception {
    DeletionService deletionService = enableDockerCleanup();
    doThrow(new IOException("Reaping failed")).when(launch).reapContainer();

    cleanup.run();

    InOrder order = inOrder(launch, deletionService);
    order.verify(launch).reapContainer();
    order.verify(deletionService).delete(any(DockerContainerDeletionTask.class));
  }

  @ParameterizedTest(name = "launchCompleted={0}")
  @ValueSource(booleans = {false, true})
  public void testDockerRemovalWithoutPidDoesNotWaitForLaunchToFinish(
      boolean launchCompleted) throws Exception {
    DeletionService deletionService = enableDockerCleanup();
    when(launch.getContainerPid()).thenReturn(null);
    when(launch.isLaunchCompleted()).thenReturn(launchCompleted);

    cleanup.run();

    InOrder order = inOrder(launch, deletionService);
    order.verify(deletionService).delete(any(DockerContainerDeletionTask.class));
    order.verify(launch).reapContainer();
  }

  private DeletionService enableDockerCleanup() {
    conf.set(YarnConfiguration.LINUX_CONTAINER_RUNTIME_TYPE, "docker");
    conf.setLong(NM_SLEEP_DELAY_BEFORE_SIGKILL_MS, 0);
    when(container.getLaunchContext())
        .thenReturn(mock(ContainerLaunchContext.class));
    DeletionService deletionService = mock(DeletionService.class);
    when(context.getDeletionService()).thenReturn(deletionService);
    cleanup = new ContainerCleanup(context, conf, dispatcher, executor,
        container, launch);
    return deletionService;
  }
}
