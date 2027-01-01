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
package org.apache.hadoop.yarn.server.nodemanager.metrics;

import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.source.JvmMetrics;

import static org.apache.hadoop.metrics2.lib.Interns.info;
import static org.apache.hadoop.test.MetricsAsserts.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.event.AsyncDispatcher;
import org.apache.hadoop.yarn.event.Event;
import org.apache.hadoop.yarn.event.EventHandler;
import org.apache.hadoop.yarn.metrics.GenericEventTypeMetrics;
import org.apache.hadoop.yarn.server.nodemanager.NodeManager;
import org.apache.hadoop.yarn.util.Records;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestNodeManagerMetrics {
  static final int GiB = 1024; // MiB

  private NodeManagerMetrics metrics;

  @BeforeEach
  public void setup() {
    DefaultMetricsSystem.initialize("NodeManager");
    DefaultMetricsSystem.setMiniClusterMode(true);
    metrics = NodeManagerMetrics.create();
  }

  @AfterEach
  public void tearDown() {
    DefaultMetricsSystem.shutdown();
  }

  @Test
  public void testReferenceOfSingletonJvmMetrics()  {
    JvmMetrics jvmMetrics = JvmMetrics.initSingleton("NodeManagerModule", null);
    assertEquals(jvmMetrics, metrics.getJvmMetrics(),
        "NodeManagerMetrics should reference the singleton" +
        " JvmMetrics instance");
  }

  @Test public void testNames() {
    Resource total = Records.newRecord(Resource.class);
    total.setMemorySize(8*GiB);
    total.setVirtualCores(16);
    Resource resource = Records.newRecord(Resource.class);
    resource.setMemorySize(512); //512MiB
    resource.setVirtualCores(2);
    Resource largerResource = Records.newRecord(Resource.class);
    largerResource.setMemorySize(1024);
    largerResource.setVirtualCores(2);
    Resource smallerResource = Records.newRecord(Resource.class);
    smallerResource.setMemorySize(256);
    smallerResource.setVirtualCores(1);

    metrics.addResource(total);

    for (int i = 10; i-- > 0;) {
      // allocate 10 containers(allocatedGB: 5GiB, availableGB: 3GiB)
      metrics.launchedContainer();
      metrics.allocateContainer(resource);
    }

    metrics.initingContainer();
    metrics.endInitingContainer();
    metrics.runningContainer();
    metrics.endRunningContainer();
    // Releasing 3 containers(allocatedGB: 3.5GiB, availableGB: 4.5GiB)
    metrics.completedContainer();
    metrics.releaseContainer(resource);

    metrics.failedContainer();
    metrics.releaseContainer(resource);

    metrics.killedContainer();
    metrics.releaseContainer(resource);

    metrics.initingContainer();
    metrics.runningContainer();

    // Increase resource for a container
    metrics.changeContainer(resource, largerResource);
    // Decrease resource for a container
    metrics.changeContainer(resource, smallerResource);

    assertTrue(!metrics.containerLaunchDuration.changed());
    metrics.addContainerLaunchDuration(1);
    assertTrue(metrics.containerLaunchDuration.changed());

    // Set node gpu utilization
    metrics.setNodeGpuUtilization(35.5F);

    // ApplicationsRunning expected to be 1
    metrics.runningApplication();
    metrics.runningApplication();
    metrics.endRunningApplication();

    // availableGB is expected to be floored,
    // while allocatedGB is expected to be ceiled.
    // allocatedGB: 3.75GB allocated memory is shown as 4GB
    // availableGB: 4.25GB available memory is shown as 4GB
    checkMetrics(10, 1, 1, 1, 1, 1, 4, 7, 4, 13, 3, 35.5F, 1);

    // Update resource and check available resource again
    metrics.addResource(total);
    metrics.addContainerMonitorCostTime(200L);
    metrics.addContainerExecutionDuration(10);
    metrics.addContainerExecutionDuration(30);

    MetricsRecordBuilder rb = getMetrics("NodeManagerMetrics");
    assertGauge("AvailableGB", 12, rb);
    assertGauge("AvailableVCores", 19, rb);
    assertGauge("ContainersMonitorCostTime", 200L, rb);
    assertCounter("ContainerExecutionDurationNumOps", 2L, rb);
    assertGauge("ContainerExecutionDurationAvgTime", 20.0, rb);
  }

  public static void checkMetrics(int launched, int completed, int failed,
      int killed, int initing, int running, int allocatedGB,
      int allocatedContainers, int availableGB, int allocatedVCores,
      int availableVCores, Float nodeGpuUtilization, int applicationsRunning) {
    MetricsRecordBuilder rb = getMetrics("NodeManagerMetrics");
    assertCounter("ContainersLaunched", launched, rb);
    assertCounter("ContainersCompleted", completed, rb);
    assertCounter("ContainersFailed", failed, rb);
    assertCounter("ContainersKilled", killed, rb);
    assertGauge("ContainersIniting", initing, rb);
    assertGauge("ContainersRunning", running, rb);
    assertGauge("AllocatedGB", allocatedGB, rb);
    assertGauge("AllocatedVCores", allocatedVCores, rb);
    assertGauge("AllocatedContainers", allocatedContainers, rb);
    assertGauge("AvailableGB", availableGB, rb);
    assertGauge("AvailableVCores", availableVCores, rb);
    assertGauge("NodeGpuUtilization", nodeGpuUtilization, rb);
    assertGauge("ApplicationsRunning", applicationsRunning, rb);
  }

  private enum TestEnum {
    TestEventType
  }

  private static class TestHandler implements EventHandler<Event> {

    private long sleepTime = 1500;

    TestHandler() {
    }

    TestHandler(long sleepTime) {
      this.sleepTime = sleepTime;
    }

    @Override
    public void handle(Event event) {
      try {
        // As long as 10000 events queued
        Thread.sleep(this.sleepTime);
      } catch (InterruptedException e) {
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testNMDispatcherMetricsHistogram() throws Exception {
    YarnConfiguration conf = new YarnConfiguration();

    NodeManager nm = new NodeManager();
    nm.init(conf);
    AsyncDispatcher dispatcher = nm.getDispatcher();

    MetricsInfo metricsInfo = info(
        "GenericEventTypeMetrics for " + TestEnum.class.getName(),
        "Metrics for " + dispatcher.getName());

    GenericEventTypeMetrics<TestEnum> genericEventTypeMetrics =
        new GenericEventTypeMetrics.EventTypeMetricsBuilder()
        .setMs(DefaultMetricsSystem.instance())
        .setInfo(metricsInfo)
        .setEnumClass(TestEnum.class)
        .setEnums(TestEnum.class.getEnumConstants())
        .build().registerMetrics();

    dispatcher.addMetrics(genericEventTypeMetrics, genericEventTypeMetrics.getEnumClass());
    dispatcher.init(conf);

    // Register handler
    dispatcher.register(TestEnum.class, new TestHandler());
    dispatcher.start();

    for (int i = 0; i < 3; ++i) {
      Event event = mock(Event.class);
      when(event.getType()).thenReturn(TestEnum.TestEventType);
      dispatcher.getEventHandler().handle(event);
    }

    // Check event type count.
    GenericTestUtils.waitFor(() -> genericEventTypeMetrics.
        get(TestEnum.TestEventType) == 3, 1000, 10000);

    String testEventTypeCountExpect =
        Long.toString(genericEventTypeMetrics.get(TestEnum.TestEventType));
    assertNotNull(testEventTypeCountExpect);
    String testEventTypeCountMetric =
        genericEventTypeMetrics.getRegistry().get("TestEventType_event_count").toString();
    assertNotNull(testEventTypeCountMetric);
    assertEquals(testEventTypeCountExpect, testEventTypeCountMetric);

    String testEventTypeProcessingTimeExpect =
        Long.toString(genericEventTypeMetrics.getTotalProcessingTime(TestEnum.TestEventType));
    assertNotNull(testEventTypeProcessingTimeExpect);
    String testEventTypeProcessingTimeMetric =
        genericEventTypeMetrics.getRegistry().get("TestEventType_processing_time").toString();
    assertNotNull(testEventTypeProcessingTimeMetric);
    assertEquals(testEventTypeProcessingTimeExpect, testEventTypeProcessingTimeMetric);
  }
}
