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

package org.apache.hadoop.hdfs.client;

import org.apache.hadoop.classification.InterfaceAudience;

/** Configuration keys shared by the HDFS multi-datacenter feature components. */
@InterfaceAudience.Private
public final class DatacenterConfigKeys {
  private DatacenterConfigKeys() {
  }

  public static final String BALANCER_PROFILE_MOVEMENT_ENABLED =
      "dfs.balancer.datacenter.profile.movement.enabled";
  public static final String BLOCK_PLACEMENT_ENABLED =
      "dfs.block.placement.datacenter.enabled";
  public static final String BLOCK_PLACEMENT_LOCAL_MINIMUM =
      "dfs.block.placement.datacenter.local.minimum";
  public static final String BLOCK_PLACEMENT_RACK_MAP =
      "dfs.block.placement.datacenter.rack-map";
  public static final String BLOCK_PLACEMENT_RECORD_FILE_PROFILE_ENABLED =
      "dfs.block.placement.datacenter.record.file.profile.enabled";
  public static final String BLOCK_PLACEMENT_REMOTE_DATACENTERS =
      "dfs.block.placement.datacenter.remote.datacenters";
  public static final String CLIENT_AUTONOMOUS_READS_ALLOW_STALE_AUTHORIZATION =
      "dfs.client.autonomous.reads.allow.stale.authorization";
  public static final String CLIENT_AUTONOMOUS_READS_ENABLED =
      "dfs.client.autonomous.reads.enabled";
  public static final String CLIENT_AUTONOMOUS_READS_LIFETIME_MS =
      "dfs.client.autonomous.reads.lifetime.ms";
  public static final String CLIENT_AUTONOMOUS_READS_MAX_PROOF_AGE_MS =
      "dfs.client.autonomous.reads.max.proof.age.ms";
  public static final String CLIENT_ASYNC_ENABLED =
      "dfs.client.datacenter.async.enabled";
  public static final String CLIENT_ASYNC_PREFIX_READ_ROUTING_ENABLED =
      "dfs.client.datacenter.async.prefix.read.routing.enabled";
  public static final String DATANODE_AUTONOMOUS_READS_ENABLED =
      "dfs.datanode.autonomous.reads.enabled";
  public static final String DATANODE_ASYNC_BLOCK_RELEASE_ENABLED =
      "dfs.datanode.datacenter.async.block.release.enabled";
  public static final String DATANODE_ASYNC_DELIVERY_BANDWIDTH_BYTES_PER_SECOND =
      "dfs.datanode.datacenter.async.delivery.bandwidth.bytes.per.second";
  public static final String DATANODE_ASYNC_DELIVERY_MAX_CONCURRENT_TRANSFERS =
      "dfs.datanode.datacenter.async.delivery.max.concurrent.transfers";
  public static final String DATANODE_ASYNC_DELIVERY_MAX_PAYLOAD_BYTES_PER_TRANSFER =
      "dfs.datanode.datacenter.async.delivery.max.payload.bytes.per.transfer";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_BANDWIDTH_BYTES_PER_SECOND =
      "dfs.datanode.datacenter.async.delivery.receiver.bandwidth.bytes.per.second";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_CLEANUP_INACTIVE_STAGING =
      "dfs.datanode.datacenter.async.delivery.receiver.cleanup.inactive.staging";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_ACTIVE_RESERVED_BYTES =
      "dfs.datanode.datacenter.async.delivery.receiver.max.active.reserved.bytes";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_CONCURRENT_TRANSFERS =
      "dfs.datanode.datacenter.async.delivery.receiver.max.concurrent.transfers";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_PAYLOAD_BYTES_PER_TRANSFER =
      "dfs.datanode.datacenter.async.delivery.receiver.max.payload.bytes.per.transfer";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_STAGING_BYTES =
      "dfs.datanode.datacenter.async.delivery.receiver.max.staging.bytes";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_MIN_AVAILABLE_BYTES =
      "dfs.datanode.datacenter.async.delivery.receiver.min.available.bytes";
  public static final String DATANODE_ASYNC_DELIVERY_RECEIVER_SCAN_MAX_ENTRIES =
      "dfs.datanode.datacenter.async.delivery.receiver.scan.max.entries";
  public static final String DATANODE_ASYNC_RETIREMENT_MAX_CONCURRENT_RPCS =
      "dfs.datanode.datacenter.async.retirement.max.concurrent.rpcs";
  public static final String DATANODE_ASYNC_RETIREMENT_MAX_READ_BYTES_PER_RPC =
      "dfs.datanode.datacenter.async.retirement.max.read.bytes.per.rpc";
  public static final String DATANODE_ASYNC_RETIREMENT_READ_BYTES_PER_SECOND =
      "dfs.datanode.datacenter.async.retirement.read.bytes.per.second";
  public static final String DATANODE_ASYNC_RETIREMENT_RECLAMATION_ENABLED =
      "dfs.datanode.datacenter.async.retirement.reclamation.enabled";
  public static final String DATANODE_ASYNC_WRITER_FREEZE_ENABLED =
      "dfs.datanode.datacenter.async.writer.freeze.enabled";
  public static final String DATANODE_ASYNC_WRITER_FREEZE_MAX_CONCURRENT =
      "dfs.datanode.datacenter.async.writer.freeze.max.concurrent";
  public static final String DATANODE_ASYNC_WRITER_FREEZE_MAX_FROZEN_BLOCKS =
      "dfs.datanode.datacenter.async.writer.freeze.max.frozen.blocks";
  public static final String DATANODE_ASYNC_WRITER_TRANSITION_ENABLED =
      "dfs.datanode.datacenter.async.writer.transition.enabled";
  public static final String MOVER_PROFILE_MOVEMENT_ENABLED =
      "dfs.mover.datacenter.profile.movement.enabled";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_ALLOW_ISOLATED =
      "dfs.namenode.autonomous.reads.monitor.allow-isolated";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_ENABLED =
      "dfs.namenode.autonomous.reads.monitor.enabled";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_HEALTH_MAX_AGE_MS =
      "dfs.namenode.autonomous.reads.monitor.health-max-age.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_INTERVAL_MS =
      "dfs.namenode.autonomous.reads.monitor.interval.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_JOURNAL_BUDGET_MS =
      "dfs.namenode.autonomous.reads.monitor.journal-budget.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_MINIMUM_FAILED_ROUNDS =
      "dfs.namenode.autonomous.reads.monitor.minimum-failed-rounds";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_MINIMUM_ISOLATION_MS =
      "dfs.namenode.autonomous.reads.monitor.minimum-isolation.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_PROOF_MAX_AGE_MS =
      "dfs.namenode.autonomous.reads.monitor.proof-max-age.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_RECOVERY_BUDGET_MS =
      "dfs.namenode.autonomous.reads.monitor.recovery-budget.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_MONITOR_RPC_TIMEOUT_MS =
      "dfs.namenode.autonomous.reads.monitor.rpc-timeout.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_CLOCK_SKEW_MS =
      "dfs.namenode.autonomous.reads.sessions.clock.skew.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_ENABLED =
      "dfs.namenode.autonomous.reads.sessions.enabled";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_LIFETIME_MS =
      "dfs.namenode.autonomous.reads.sessions.lifetime.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_MAX_PROOF_AGE_MS =
      "dfs.namenode.autonomous.reads.sessions.max.proof.age.ms";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_MAXIMUM =
      "dfs.namenode.autonomous.reads.sessions.maximum";
  public static final String NAMENODE_AUTONOMOUS_READS_SESSIONS_PER_PRINCIPAL =
      "dfs.namenode.autonomous.reads.sessions.per.principal";
  public static final String NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_BYTES =
      "dfs.namenode.autonomous.reads.tailer.maximum.bytes";
  public static final String NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_OPERATION_BYTES =
      "dfs.namenode.autonomous.reads.tailer.maximum.operation.bytes";
  public static final String NAMENODE_AUTONOMOUS_READS_TAILER_MAXIMUM_TRANSACTIONS =
      "dfs.namenode.autonomous.reads.tailer.maximum.transactions";
  public static final String NAMENODE_AUTONOMOUS_READS_TAILER_PREPARATION_BUDGET_MS =
      "dfs.namenode.autonomous.reads.tailer.preparation.budget.ms";
  public static final String NAMENODE_ASYNC_BACKLOG_BLOCKS =
      "dfs.namenode.datacenter.async.backlog.blocks";
  public static final String NAMENODE_ASYNC_BACKLOG_BYTES =
      "dfs.namenode.datacenter.async.backlog.bytes";
  public static final String NAMENODE_ASYNC_BLOCK_RELEASE_ENABLED =
      "dfs.namenode.datacenter.async.block.release.enabled";
  public static final String NAMENODE_ASYNC_DELIVERY_ADMISSION_BYTES_PER_SECOND =
      "dfs.namenode.datacenter.async.delivery.admission.bytes.per.second";
  public static final String NAMENODE_ASYNC_DELIVERY_ENABLED =
      "dfs.namenode.datacenter.async.delivery.enabled";
  public static final String NAMENODE_ASYNC_DELIVERY_INTERVAL_MS =
      "dfs.namenode.datacenter.async.delivery.interval.ms";
  public static final String NAMENODE_ASYNC_DELIVERY_MAX_BLOCK_BYTES =
      "dfs.namenode.datacenter.async.delivery.max.block.bytes";
  public static final String NAMENODE_ASYNC_DELIVERY_MAX_PREPARED_ATTEMPTS =
      "dfs.namenode.datacenter.async.delivery.max.prepared.attempts";
  public static final String NAMENODE_ASYNC_DELIVERY_PREFIX_ENABLED =
      "dfs.namenode.datacenter.async.delivery.prefix.enabled";
  public static final String NAMENODE_ASYNC_DELIVERY_RETRY_ENTRIES =
      "dfs.namenode.datacenter.async.delivery.retry.entries";
  public static final String NAMENODE_ASYNC_DELIVERY_RETRY_MAX_MS =
      "dfs.namenode.datacenter.async.delivery.retry.max.ms";
  public static final String NAMENODE_ASYNC_DELIVERY_RETRY_MS =
      "dfs.namenode.datacenter.async.delivery.retry.ms";
  public static final String NAMENODE_ASYNC_DELIVERY_RPC_TIMEOUT_MS =
      "dfs.namenode.datacenter.async.delivery.rpc.timeout.ms";
  public static final String NAMENODE_ASYNC_DELIVERY_SCAN_LIMIT =
      "dfs.namenode.datacenter.async.delivery.scan.limit";
  public static final String NAMENODE_ASYNC_ENABLED =
      "dfs.namenode.datacenter.async.enabled";
  public static final String NAMENODE_ASYNC_HFLUSH_SYNC =
      "dfs.namenode.datacenter.async.hflush.sync";
  public static final String NAMENODE_ASYNC_PREFIX_READ_ROUTING_ENABLED =
      "dfs.namenode.datacenter.async.prefix.read.routing.enabled";
  public static final String NAMENODE_ASYNC_RETIREMENT_ENABLED =
      "dfs.namenode.datacenter.async.retirement.enabled";
  public static final String NAMENODE_ASYNC_RETIREMENT_INTERVAL_MS =
      "dfs.namenode.datacenter.async.retirement.interval.ms";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_AUTOMATIC_ENABLED =
      "dfs.namenode.datacenter.async.retirement.reclamation.automatic.enabled";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_ENABLED =
      "dfs.namenode.datacenter.async.retirement.reclamation.enabled";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_INTERVAL_MS =
      "dfs.namenode.datacenter.async.retirement.reclamation.interval.ms";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_MAX_BLOCK_BYTES =
      "dfs.namenode.datacenter.async.retirement.reclamation.max.block.bytes";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_ENTRIES =
      "dfs.namenode.datacenter.async.retirement.reclamation.retry.entries";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_MAX_MS =
      "dfs.namenode.datacenter.async.retirement.reclamation.retry.max.ms";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_RETRY_MS =
      "dfs.namenode.datacenter.async.retirement.reclamation.retry.ms";
  public static final String NAMENODE_ASYNC_RETIREMENT_RECLAMATION_SCAN_LIMIT =
      "dfs.namenode.datacenter.async.retirement.reclamation.scan.limit";
  public static final String NAMENODE_ASYNC_RETIREMENT_SCAN_LIMIT =
      "dfs.namenode.datacenter.async.retirement.scan.limit";
  public static final String STORAGE_POLICY_SATISFIER_PROFILE_MOVEMENT_ENABLED =
      "dfs.storage.policy.satisfier.datacenter.profile.movement.enabled";
}
