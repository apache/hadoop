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

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.metrics2.lib.MutableGaugeInt;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;

/**
 * Metrics for {@link RMAppManager}. This should be a singleton.
 */
@InterfaceAudience.Private
@InterfaceStability.Unstable
@Metrics(context = "yarn-resourcemanager")
public final class RMAppManagerMetrics implements MetricsSource {

  private final MetricsRegistry registry;

  private final MutableGaugeInt completedAppsInStateStore;

  private final MutableGaugeInt completedAppsInMemory;

  private static final RMAppManagerMetrics INSTANCE = new RMAppManagerMetrics();

  public static RMAppManagerMetrics getInstance() {
    return INSTANCE;
  }

  private RMAppManagerMetrics() {
    registry = new MetricsRegistry(Interns.info("RMAppManagerMetrics",
        "Metrics for RMAppManager"));

    completedAppsInStateStore = registry.newGauge("CompletedAppsInStateStore",
        "Number of completed applications kept in the RM state store", 0);
    completedAppsInMemory = registry.newGauge("CompletedAppsInMemory",
        "Number of completed applications kept in memory", 0);

    MetricsSystem ms = DefaultMetricsSystem.instance();
    if (ms != null) {
      ms.register("RMAppManagerMetrics", "Metrics for RMAppManager", this);
    }
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    registry.snapshot(collector.addRecord(registry.info()), all);
  }

  public void setCompletedAppsInStateStore(int value) {
    completedAppsInStateStore.set(value);
  }

  public int getCompletedAppsInStateStore() {
    return completedAppsInStateStore.value();
  }

  public void setCompletedAppsInMemory(int value) {
    completedAppsInMemory.set(value);
  }

  public int getCompletedAppsInMemory() {
    return completedAppsInMemory.value();
  }
}
