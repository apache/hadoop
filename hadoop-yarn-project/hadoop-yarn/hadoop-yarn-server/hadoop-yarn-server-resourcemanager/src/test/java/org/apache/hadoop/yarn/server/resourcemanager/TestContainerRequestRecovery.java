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

package org.apache.hadoop.yarn.server.resourcemanager;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.Priority;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.api.records.ResourceOption;
import org.apache.hadoop.yarn.api.records.ResourceRequest;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.event.Dispatcher;
import org.apache.hadoop.yarn.event.Event;
import org.apache.hadoop.yarn.event.EventHandler;
import org.apache.hadoop.yarn.nodelabels.NodeAttributeStore;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMApp;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainer;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainerState;
import org.apache.hadoop.yarn.server.resourcemanager.rmnode.RMNode;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.ResourceScheduler;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.AbstractLeafQueue;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.CapacityScheduler;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.CapacitySchedulerConfiguration;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.QueuePath;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.common.fica.FiCaSchedulerApp;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.ContainerExpiredSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.ContainerPreemptEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeUpdateSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.SchedulerEventType;
import org.apache.hadoop.yarn.server.scheduler.SchedulerRequestKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests request recovery for containers completed before AM acquisition. */
@Timeout(60)
public class TestContainerRequestRecovery {
  private static final int GB = 1024;

  private MockRM rm;
  private MockNM nm;
  private MockAM am;
  private CapacityScheduler scheduler;
  private FiCaSchedulerApp attempt;
  private AbstractLeafQueue queue;
  private SchedulerRequestKey requestKey;
  private RMContainer allocated;

  @AfterEach
  public void tearDown() throws Exception {
    if (rm != null) {
      rm.close();
    }
  }

  @Test
  public void testDuplicateOvercommitKillRecoversRequestOnce() throws Exception {
    startRM(false);
    RMNode node = rm.getRMContext().getRMNodes().get(nm.getNodeId());
    RMContextImpl context = (RMContextImpl) rm.getRMContext();
    Dispatcher original = context.getDispatcher();
    List<ContainerPreemptEvent> kills = new ArrayList<>();
    context.setDispatcher(new Dispatcher() {
      @Override
      public EventHandler<Event> getEventHandler() {
        return event -> {
          if (event.getType() == SchedulerEventType.MARK_CONTAINER_FOR_KILLABLE) {
            kills.add((ContainerPreemptEvent) event);
          } else {
            original.getEventHandler().handle(event);
          }
        };
      }

      @Override
      public void register(Class<? extends Enum> type, EventHandler handler) {
        original.register(type, handler);
      }
    });
    try {
      // Delay kill delivery so that the resource update and the next heartbeat
      // both select the same ALLOCATED container, as with a busy dispatcher.
      scheduler.updateNodeResource(node,
          ResourceOption.newInstance(Resource.newInstance(1536, 8), 0));
      scheduler.handle(new NodeUpdateSchedulerEvent(node));
      assertEquals(2, kills.size());
      for (ContainerPreemptEvent kill : kills) {
        assertSame(allocated, kill.getContainer());
        scheduler.handle(kill);
      }
    } finally {
      context.setDispatcher(original);
    }

    assertEquals(RMContainerState.KILLED, allocated.getState());
    assertPending(1);
    scheduler.updateNodeResource(node,
        ResourceOption.newInstance(Resource.newInstance(8 * GB, 8), -1));
    allocateReplacementAndCancel();
  }

  @Test
  public void testSingleKillRecoversRequest() throws Exception {
    // Auto-correction must not suppress recovery of a killed container.
    startRM(true);
    scheduler.killContainer(allocated);
    assertPending(1);
    allocateReplacementAndCancel();
  }

  @Test
  public void testDuplicateKillAfterAcquireDoesNotRecoverRequest()
      throws Exception {
    startRM(false);
    am.schedule();
    assertEquals(RMContainerState.ACQUIRED, allocated.getState());
    assertNull(allocated.getContainerRequest());

    scheduler.killContainer(allocated);
    scheduler.killContainer(allocated);
    assertEquals(1, attempt.getLiveContainers().size());
    assertPending(0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testExpiredRequestRecovery(boolean autoCorrect) throws Exception {
    startRM(autoCorrect);
    scheduler.handle(new ContainerExpiredSchedulerEvent(
        allocated.getContainerId()));
    assertEquals(RMContainerState.EXPIRED, allocated.getState());
    // A late kill must not recover an expired container's request again.
    scheduler.killContainer(allocated);
    assertPending(autoCorrect ? 0 : 1);
    if (!autoCorrect) {
      allocateReplacementAndCancel();
    }
  }

  private void startRM(boolean autoCorrect) throws Exception {
    CapacitySchedulerConfiguration conf =
        new CapacitySchedulerConfiguration(new YarnConfiguration());
    conf.setClass(YarnConfiguration.FS_NODE_ATTRIBUTE_STORE_IMPL_CLASS,
        TestResourceTrackerService.NullNodeAttributeStore.class,
        NodeAttributeStore.class);
    conf.setClass(YarnConfiguration.RM_SCHEDULER,
        CapacityScheduler.class, ResourceScheduler.class);
    conf.setBoolean(YarnConfiguration.RM_SCHEDULER_AUTOCORRECT_CONTAINER_ALLOCATION,
        autoCorrect);
    conf.setBoolean(CapacitySchedulerConfiguration.LAZY_PREEMPTION_ENABLED, false);
    conf.setMaximumApplicationMasterResourcePerQueuePercent(
        new QueuePath("root"), 1.0f);
    conf.setMaximumApplicationMasterResourcePerQueuePercent(
        new QueuePath("root.default"), 1.0f);
    rm = new MockRM(conf);
    rm.start();
    nm = rm.registerNode("127.0.0.1:2345", 8 * GB, 8);
    RMApp app = MockRMAppSubmitter.submit(rm,
        MockRMAppSubmissionData.Builder.createWithMemory(GB, rm)
            .withAppName("container-request-recovery").withUser("user").build());
    am = MockRM.launchAndRegisterAM(app, rm, nm);
    scheduler = (CapacityScheduler) rm.getResourceScheduler();
    attempt = scheduler.getApplicationAttempt(am.getApplicationAttemptId());
    queue = (AbstractLeafQueue) scheduler.getQueue("default");
    ResourceRequest request = newRequest(1);
    requestKey = SchedulerRequestKey.create(request);
    am.allocate(Collections.singletonList(request), Collections.emptyList());
    ContainerId containerId = ContainerId.newContainerId(
        am.getApplicationAttemptId(), 2);
    assertTrue(rm.waitForState(nm, containerId, RMContainerState.ALLOCATED));
    rm.drainEvents();
    allocated = scheduler.getRMContainer(containerId);
    assertNotNull(allocated.getContainerRequest());
    assertPending(0);
  }

  private ResourceRequest newRequest(int count) {
    return ResourceRequest.newInstance(Priority.newInstance(1),
        ResourceRequest.ANY, Resource.newInstance(GB, 1), count);
  }

  private void allocateReplacementAndCancel() throws Exception {
    ContainerId replacementId = ContainerId.newContainerId(
        am.getApplicationAttemptId(), 3);
    assertTrue(rm.waitForState(nm, replacementId, RMContainerState.ALLOCATED));
    assertEquals(2, attempt.getLiveContainers().size());
    assertPending(0);
    // A normal AM cancellation must not make pending metrics negative.
    am.allocate(Collections.singletonList(newRequest(0)),
        Collections.emptyList());
    assertPending(0);
  }

  private void assertPending(int count) {
    assertEquals(count, attempt.getOutstandingAsksCount(requestKey));
    assertEquals(count, queue.getMetrics().getPendingContainers());
    assertEquals(count * GB, queue.getMetrics().getPendingMB());
    assertEquals(count, queue.getMetrics().getPendingVirtualCores());
    assertEquals(count * GB,
        attempt.getAppAttemptResourceUsage().getPending().getMemorySize());
    assertEquals(count,
        attempt.getAppAttemptResourceUsage().getPending().getVirtualCores());
  }
}
