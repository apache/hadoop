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
package org.apache.hadoop.hdfs.tools;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.ServiceFailedException;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;

/** Bounded advisory yield; it never grants write authority or changes quorum. */
final class DatacenterElectionPreference {
  private final boolean preferred;
  private final long periodMs;
  private final LongSupplier clock;
  private Long standbySince;
  private Long windowStart;
  private long deferrals;

  DatacenterElectionPreference(Configuration conf, String ns, String nn,
      LongSupplier clock) {
    this.clock = clock;
    String enabled = DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_ENABLED_KEY;
    if (!conf.getBoolean(enabled + "." + ns, conf.getBoolean(enabled, false))) {
      preferred = true;
      periodMs = 0;
      return;
    }
    String primaryKey = DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY;
    String primary = conf.getTrimmed(primaryKey + "." + ns,
        conf.getTrimmed(primaryKey, ""));
    if (primary.isEmpty()) {
      throw new IllegalArgumentException("Missing " + primaryKey + "." + ns);
    }
    Collection<String> nodes = DFSUtilClient.getNameNodeIds(conf, ns);
    if (!nodes.contains(nn)) {
      throw new IllegalArgumentException("Local NN is not configured in " + ns);
    }
    boolean foundPrimary = false;
    String localDc = "";
    for (String id : nodes) {
      String key = HdfsClientConfigKeys.DFS_NAMENODE_DATACENTER_KEY + "." + ns + "." + id;
      String dc = conf.getTrimmed(key, "");
      if (dc.isEmpty()) {
        throw new IllegalArgumentException("Missing " + key);
      }
      foundPrimary |= primary.equals(dc);
      if (id.equals(nn)) {
        localDc = dc;
      }
    }
    if (!foundPrimary) {
      throw new IllegalArgumentException("No NameNode in primary datacenter " + primary);
    }
    preferred = primary.equals(localDc);
    String period = DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_KEY;
    periodMs = conf.getTimeDuration(period + "." + ns,
        conf.getTimeDuration(period,
            DFSConfigKeys.DFS_HA_PRIMARY_DC_PREFERENCE_PERIOD_DEFAULT,
            TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS);
    if (periodMs <= 0 || periodMs > 60000) {
      throw new IllegalArgumentException(period + " must be between 1 and 60000 ms");
    }
  }

  synchronized void standbyObserved() {
    standbySince = clock.getAsLong();
  }

  synchronized void neutralObserved() {
    // Disconnection is not evidence of a stable other election owner.
    standbySince = null;
  }

  synchronized void checkPromotion() throws ServiceFailedException {
    if (preferred) {
      return;
    }
    long now = clock.getAsLong();
    if (windowStart == null || (standbySince != null && now - standbySince >= periodMs)) {
      windowStart = now;
    }
    // Consume this observation: repeated failed promotion attempts cannot
    // keep resetting the same preference window and starve this candidate.
    standbySince = null;
    if (now - windowStart < periodMs) {
      deferrals++;
      throw new ServiceFailedException("Deferring non-primary datacenter promotion for "
          + (periodMs - (now - windowStart)) + " ms; quorum and fencing still required");
    }
  }

  synchronized long getDeferrals() {
    return deferrals;
  }
}
