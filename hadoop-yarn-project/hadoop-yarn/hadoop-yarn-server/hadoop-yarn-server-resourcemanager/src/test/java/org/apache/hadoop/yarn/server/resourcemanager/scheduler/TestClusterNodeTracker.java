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
package org.apache.hadoop.yarn.server.resourcemanager.scheduler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.yarn.api.records.NodeId;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.api.records.ResourceRequest;
import org.apache.hadoop.yarn.server.resourcemanager.ClusterMetrics;
import org.apache.hadoop.yarn.server.resourcemanager.MockNodes;
import org.apache.hadoop.yarn.server.resourcemanager.rmnode.RMNode;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.fair.FSSchedulerNode;
import org.apache.hadoop.yarn.util.resource.ResourceUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test class to verify ClusterNodeTracker. Using FSSchedulerNode without
 * loss of generality.
 */
public class TestClusterNodeTracker {
  private ClusterNodeTracker<FSSchedulerNode> nodeTracker;
  private ClusterMetrics metrics;

  @BeforeEach
  public void setup() {
    metrics = ClusterMetrics.getMetrics();
    nodeTracker = new ClusterNodeTracker<>();
  }

  @AfterEach
  public void teardown() {
    ClusterMetrics.destroy();
  }

  private void addEight4x4Nodes() {
    MockNodes.resetHostIds();
    List<RMNode> rmNodes =
        MockNodes.newNodes(2, 4, Resource.newInstance(4096, 4));
    for (RMNode rmNode : rmNodes) {
      nodeTracker.addNode(new FSSchedulerNode(rmNode, false));
    }
  }

  @Test
  public void testGetNodeCount() {
    addEight4x4Nodes();
    assertEquals(8, nodeTracker.nodeCount(),
        "Incorrect number of nodes in the cluster");

    assertEquals(4, nodeTracker.nodeCount("rack0"),
        "Incorrect number of nodes in each rack");
  }

  @Test
  public void testIncrCapability() {
    addEight4x4Nodes();
    assertEquals(metrics.getCapabilityMB(), (4096 * 8),
        "Cluster Capability Memory incorrect");
    assertEquals(metrics.getCapabilityVirtualCores(), 4 * 8,
        "Cluster Capability Vcores incorrect");
  }

  @Test
  public void testGetNodesForResourceName() throws Exception {
    addEight4x4Nodes();
    assertEquals(8, nodeTracker.getNodesByResourceName(ResourceRequest.ANY).size(),
        "Incorrect number of nodes matching ANY");

    assertEquals(4, nodeTracker.getNodesByResourceName("rack0").size(),
        "Incorrect number of nodes matching rack");

    assertEquals(1, nodeTracker.getNodesByResourceName("host0").size(),
        "Incorrect number of nodes matching node");
  }

  @ParameterizedTest
  @CsvSource({"false, host0", "true, host0", "false, rack0", "true, rack0"})
  @Timeout(30)
  public void testResourceNameLookupDuringNodeRemoval(boolean nodeIds,
      String resourceName) throws Exception {
    MockNodes.resetHostIds();
    CountDownLatch removalStarted = new CountDownLatch(1);
    CountDownLatch resumeRemoval = new CountDownLatch(1);
    AtomicBoolean pauseRemoval = new AtomicBoolean();
    RMNode rmNode = MockNodes.newNodes(1, 1,
        Resource.newInstance(4096, 4)).get(0);
    FSSchedulerNode node = new FSSchedulerNode(rmNode, false) {
      @Override
      public String getNodeName() {
        if (pauseRemoval.get()) {
          removalStarted.countDown();
          await(resumeRemoval);
        }
        return super.getNodeName();
      }
    };
    nodeTracker.addNode(node);
    FutureTask<FSSchedulerNode> removal = new FutureTask<>(
        () -> nodeTracker.removeNode(node.getNodeID()));
    FutureTask<List<?>> lookup = new FutureTask<>(() -> nodeIds
        ? nodeTracker.getNodeIdsByResourceName(resourceName)
        : nodeTracker.getNodesByResourceName(resourceName));
    Thread remover = new Thread(removal, "node-remover");
    Thread reader = new Thread(lookup, "node-reader");
    try {
      // Pause removal after the NodeId index changes, before the name and rack
      // indexes change. Lookups must wait for the complete update.
      pauseRemoval.set(true);
      remover.start();
      assertTrue(removalStarted.await(10, TimeUnit.SECONDS));
      reader.start();
      waitForBlockedOrCompleted(reader, lookup);
      resumeRemoval.countDown();

      assertSame(node, removal.get(10, TimeUnit.SECONDS));
      assertEquals(Collections.emptyList(), lookup.get(10, TimeUnit.SECONDS));
    } finally {
      resumeRemoval.countDown();
      removal.cancel(true);
      lookup.cancel(true);
      remover.join(10000);
      reader.join(10000);
    }
  }

  @Test
  @Timeout(30)
  public void testRackNodeIdLookupDuringNodeRemoval() throws Exception {
    MockNodes.resetHostIds();
    CountDownLatch iterationStarted = new CountDownLatch(1);
    CountDownLatch resumeIteration = new CountDownLatch(1);
    List<FSSchedulerNode> nodes = new ArrayList<>();
    for (RMNode rmNode : MockNodes.newNodes(1, 3,
        Resource.newInstance(4096, 4))) {
      FSSchedulerNode node = new FSSchedulerNode(rmNode, false) {
        @Override
        public NodeId getNodeID() {
          if (Thread.currentThread().getName().equals("rack-node-reader")) {
            iterationStarted.countDown();
            await(resumeIteration);
          }
          return super.getNodeID();
        }
      };
      nodes.add(node);
      nodeTracker.addNode(node);
    }
    FutureTask<List<NodeId>> lookup = new FutureTask<>(
        () -> nodeTracker.getNodeIdsByResourceName("rack0"));
    FutureTask<FSSchedulerNode> removal = new FutureTask<>(
        () -> nodeTracker.removeNode(nodes.get(1).getNodeID()));
    Thread reader = new Thread(lookup, "rack-node-reader");
    Thread remover = new Thread(removal, "rack-node-remover");
    try {
      reader.start();
      assertTrue(iterationStarted.await(10, TimeUnit.SECONDS));
      remover.start();
      waitForBlockedOrCompleted(remover, removal);
      resumeIteration.countDown();

      List<NodeId> expected = new ArrayList<>();
      for (FSSchedulerNode node : nodes) {
        expected.add(node.getNodeID());
      }
      assertEquals(expected, lookup.get(10, TimeUnit.SECONDS));
      assertSame(nodes.get(1), removal.get(10, TimeUnit.SECONDS));
      assertEquals(2, nodeTracker.nodeCount("rack0"));
    } finally {
      resumeIteration.countDown();
      lookup.cancel(true);
      removal.cancel(true);
      reader.join(10000);
      remover.join(10000);
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static void waitForBlockedOrCompleted(Thread thread,
      FutureTask<?> task) throws Exception {
    GenericTestUtils.waitFor(() -> task.isDone()
        || thread.getState() == Thread.State.WAITING, 10, 10000);
  }

  @Test
  public void testMaxAllowedAllocation() {
    // Add a third resource
    Configuration conf = new Configuration();

    conf.set(YarnConfiguration.RESOURCE_TYPES, "test1");

    ResourceUtils.resetResourceTypes(conf);
    setup();

    Resource maximum = Resource.newInstance(10240, 10,
        Collections.singletonMap("test1", 10L));

    nodeTracker.setConfiguredMaxAllocation(maximum);
    nodeTracker.setForceConfiguredMaxAllocation(false);

    Resource result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(maximum, result,
        "With no nodes added, the ClusterNodeTracker did not return "
        + "the configured max allocation");

    List<RMNode> smallNodes =
        MockNodes.newNodes(1, 1, Resource.newInstance(1024, 2,
            Collections.singletonMap("test1", 4L)));
    FSSchedulerNode smallNode = new FSSchedulerNode(smallNodes.get(0), false);
    List<RMNode> mediumNodes =
        MockNodes.newNodes(1, 1, Resource.newInstance(4096, 2,
            Collections.singletonMap("test1", 2L)));
    FSSchedulerNode mediumNode = new FSSchedulerNode(mediumNodes.get(0), false);
    List<RMNode> largeNodes =
        MockNodes.newNodes(1, 1, Resource.newInstance(16384, 4,
            Collections.singletonMap("test1", 1L)));
    FSSchedulerNode largeNode = new FSSchedulerNode(largeNodes.get(0), false);

    nodeTracker.addNode(mediumNode);

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(mediumNodes.get(0).getTotalCapability(), result,
        "With a single node added, the ClusterNodeTracker did not "
        + "return that node's resources as the maximum allocation");

    nodeTracker.addNode(smallNode);

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(Resource.newInstance(4096, 2, Collections.singletonMap("test1", 4L)),
        result, "With two nodes added, the ClusterNodeTracker did not "
        + "return a the maximum allocation that was the max of their aggregate "
        + "resources");

    nodeTracker.removeNode(smallNode.getNodeID());

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(mediumNodes.get(0).getTotalCapability(), result,
        "After removing a node, the ClusterNodeTracker did not "
        + "recalculate the adjusted maximum allocation correctly");

    nodeTracker.addNode(largeNode);

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(Resource.newInstance(10240, 4, Collections.singletonMap("test1", 2L)),
        result, "With two nodes added, the ClusterNodeTracker did not "
        + "return a the maximum allocation that was the max of their aggregate "
        + "resources");

    nodeTracker.removeNode(largeNode.getNodeID());

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(mediumNodes.get(0).getTotalCapability(), result,
        "After removing a node, the ClusterNodeTracker did not "
        + "recalculate the adjusted maximum allocation correctly");

    nodeTracker.removeNode(mediumNode.getNodeID());

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(maximum, result,
        "After removing all nodes, the ClusterNodeTracker did not "
        + "return the configured maximum allocation");

    nodeTracker.addNode(smallNode);
    nodeTracker.addNode(mediumNode);
    nodeTracker.addNode(largeNode);

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(Resource.newInstance(10240, 4, Collections.singletonMap("test1", 4L)),
        result, "With three nodes added, the ClusterNodeTracker did not "
        + "return a the maximum allocation that was the max of their aggregate "
        + "resources");

    nodeTracker.removeNode(smallNode.getNodeID());
    nodeTracker.removeNode(mediumNode.getNodeID());
    nodeTracker.removeNode(largeNode.getNodeID());

    result = nodeTracker.getMaxAllowedAllocation();

    assertEquals(maximum, result, "After removing all nodes, the ClusterNodeTracker did not "
        + "return the configured maximum allocation");
  }
}