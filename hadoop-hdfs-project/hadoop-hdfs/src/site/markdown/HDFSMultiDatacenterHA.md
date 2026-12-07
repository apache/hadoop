<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to you under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# HDFS Multi-Datacenter HA Operator Guide

This guide describes the experimental [HDFS-18057 implementation preview](https://github.com/apache/hadoop/pull/9133). The settings below refer to that preview. The [preview configuration reference](https://github.com/iskenderurs/hadoop/blob/760efa4518440fc0c2b3902c266ddb38682b6332/hadoop-hdfs-project/hadoop-hdfs/src/main/resources/hdfs-default.xml) contains the detailed property definitions. Validate changes on a separate test nameservice before deployment.

## Choose the deployment model

Standard [HDFS HA](./HDFSHighAvailabilityWithQJM.html) supports one Active and multiple Standby NameNodes. Putting one NameNode in each datacenter provides distributed HA candidates. In standard HA, a client in a secondary datacenter can read local block replicas after obtaining file metadata from the Active. An [Observer NameNode](./ObserverNameNode.html) can serve consistent reads. An Observer must return to the Standby role to participate in automatic Active election.

Multi-Datacenter HA retains one logical nameservice, one block pool, and one Active writer. It lets clients send eligible reads to a Standby while preserving that NameNode's HA role. Block placement and either optional degraded-read or asynchronous-write behavior are configured separately. [HDFS Federation](./Federation.html) scales by using independent namespaces. [Router-based Federation](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs-rbf/HDFSRouterFederation.html) routes paths to subclusters behind one client entry point. Use Multi-Datacenter HA when applications on several sites need the same files and one namespace with governed replica placement.

## Plan sites, quorum and replicas

Start with a working HA nameservice, for example `hdfs://ns1`, with automatic failover, JournalNodes and fencing. NameNode labels describe where metadata is served. Rack mappings describe where the DataNode replicas are stored. Set both explicitly. A label never creates a replica or changes quorum membership.

| Example | NameNodes | JournalNodes and ZooKeeper | Block replica minimums |
| --- | --- | --- | --- |
| Two sites, primary `dc1` | Two NameNodes in `dc1`, one in `dc2` | In a three-member ensemble for each service, place two members in `dc1` and one in `dc2` if `dc1` must survive separation | RF 3 with two replicas in `dc1` and one in `dc2` |
| Three sites | One electable NameNode in each site | With one of three members per site for each service, any two connected sites can retain quorums, subject to fencing and the availability of the services | RF 3 with one replica per site |

With quorums in only two sites, the minimum example favors the designated primary. The secondary cannot continue writing on its own if it loses the required JournalNode majority or cannot establish Active authority. A three-site layout with spread quorums does not give a single isolated site a write quorum. In both layouts, successful namespace writes and HA promotion also require healthy services and fencing. A block write additionally needs sufficient eligible DataNodes for the selected write policy.

Use a rack mapper to assign DataNode racks, then map racks to sites. The following entries are changes to `hdfs-site.xml` on top of a working HA setup. Run the same compatible NameNode software on all candidates.

| NameNode property | Two sites | Three sites |
| --- | --- | --- |
| `dfs.block.replicator.classname` | `org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter` | Same |
| `dfs.block.placement.datacenter.enabled` | `true` | `true` |
| `dfs.ha.primary.datacenter` | `dc1` | `dc1` |
| `dfs.block.placement.datacenter.rack-map` | `/rack1=dc1,/rack2=dc1,/rack3=dc2` | `/rack1=dc1,/rack2=dc2,/rack3=dc3` |
| `dfs.block.placement.datacenter.local.minimum` | `2` | `1` |
| `dfs.block.placement.datacenter.remote.datacenters` | `dc2` | `dc2,dc3` |
| Requested replication factor | `3` | `3` |

The local minimum is a count of distinct DataNodes in the primary site. Set RF at least as high as the local minimum plus the number of required remote sites. With three sites, increasing the local minimum to two requires RF 4 for `2+1+1`. The system does not raise an existing file's RF on the operator's behalf. Initial synchronous allocation requires the configured site profile and full RF. A secondary partition can therefore block **new synchronous block allocations** in the primary even if the primary still has HA and journal quorums.

Placement defaults to disabled, local minimum to `1`, and the explicit primary, rack map and remote list are empty by default. Per-nameservice overrides apply to the documented placement flags and values. The separate `dfs.ha.primary.datacenter.preference.enabled` flag defaults to `false`. It biases automatic election when enabled with full NameNode labels on the ZKFCs. It cannot grant writer authority or replace fencing. Its default yield period, `dfs.ha.primary.datacenter.preference.period`, is `5000ms`.

If using `dfs.block.placement.datacenter.record.file.profile.enabled` (default `false`), use a compatible finalized NameNode layout, xattr support and sufficient xattr capacity. Enable `dfs.datanode.datacenter.movement.guard.enabled` on every live DataNode before recording the first profile. That guard affects `REPLACE_BLOCK` on the DataNode, including other pools. Recording persists requirements for new files, and existing profiles retain their requirements after recording is disabled. Enable profile-aware Balancer, Mover or SPS only according to the supported combinations for the build. See the implementation preview's [placement and movement documentation](https://github.com/iskenderurs/hadoop/blob/760efa4518440fc0c2b3902c266ddb38682b6332/hadoop-hdfs-project/hadoop-hdfs/src/site/markdown/DatacenterStorageMovement.md).

## Route coordinated reads

To read from eligible Standbys while preserving their election role, configure both ends. Use a logical nameservice URI rather than a physical NameNode address for ordinary application access.

| Setting | Location | Preview default | Interaction |
| --- | --- | --- | --- |
| `dfs.namenode.standby.reads.enabled` | Participating NameNodes | `false` | Requires HA, `dfs.namenode.state.context.enabled=true` and `dfs.ha.allow.stale.reads=false`. Restart after changing startup settings. |
| `dfs.client.failover.proxy.provider.ns1` | Client | No change by this feature | Set `org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider` for the logical URI. |
| `dfs.client.failover.standby.reads.enabled.ns1` | Client | `false` | Both server and client must opt in. Nameservice scope overrides the global setting. |
| `dfs.client.failover.observer.locality.enabled.ns1` | Client | `false` | Order candidates by site. Configure `dfs.client.failover.observer.locality.datacenter.ns1` and `dfs.namenode.datacenter.ns1.<nn-id>`. DNS endpoint expansion is unsupported with locality. |
| `dfs.namenode.standby.reads.catchup.timeout` | NameNode | `1000ms` | Positive time for the NameNode to reach the required state. Expiry permits a retry on another candidate. |
| `dfs.client.failover.standby.reads.timeout.ns1` | Client | `0ms` | Zero disables the logical deadline. A positive value requires Standby reads and covers the read RPC, its synchronization, probes and retries. |

For example, set the server wait to `1000ms` and the client deadline to `3000ms`, then validate that the remaining budget covers your authentication, connection and fallback latency. A client timeout can expire before fallback. It also does not cancel remote work that has already started. This budget applies to one eligible metadata RPC, not to an entire file read or DataNode block transfer.

With Standby reads enabled, the prototype requires `dfs.client.failover.observer.auto-msync-period.ns1=0ms`. The client synchronizes with the Active before each eligible read and the Standby must reach the required transaction state. Healthy local endpoints can serve the metadata work, but strict mode still has an Active synchronization dependency. With `dfs.client.failover.observer.locality.failback.period.ns1` above zero, eligible reads periodically retry the local candidates after falling back to remote ones. The default `0ms` disables this retry preference. The client fetches the actual blocks from eligible DataNodes, preferring nearby replicas through normal HDFS block selection. An unreachable Active or one RPC timeout does not authorize stale reads.

## Opt in to autonomous reads during isolation

Only use this profile when the workload accepts bounded stale data and authorization during a declared isolation. The supported starting profile uses direct Kerberos users, native permissions with explicitly configured static groups, and protected RPC and data transfer. External authorization providers such as Ranger, dynamic groups, proxy-user credentials and token-only clients are outside this autonomous profile. Their strict HDFS path is a separate choice.

| Layer | Required choices for the supported profile |
| --- | --- |
| NameNodes | Enable `dfs.namenode.autonomous.reads.enabled`, `dfs.namenode.autonomous.reads.static.security.enabled`, `dfs.namenode.autonomous.reads.sessions.enabled`, `dfs.namenode.autonomous.reads.monitor.enabled` and `dfs.namenode.autonomous.reads.monitor.allow-isolated` on eligible components. Use in-progress edit tailing on the HA nameservice. Validated isolation and a confirmed transaction boundary are still required. |
| DataNodes | Enable `dfs.datanode.autonomous.reads.enabled` on the DataNodes serving the supported exact-version block reads. Configure protected data transfer and enable block access tokens. |
| Client | Enable both `dfs.client.autonomous.reads.enabled` and `dfs.client.autonomous.reads.allow.stale.authorization`. Ordinary open uses the logical HA URI, causal state context and resolved NameNode endpoints. Set `dfs.client.autonomous.reads.datacenter.ns1` or use the nameservice's Observer locality datacenter fallback. |

The activation flags in this table all default to `false`. Set compatible proof-age and lifetime caps. `dfs.namenode.autonomous.reads.sessions.max.proof.age.ms` and `dfs.client.autonomous.reads.max.proof.age.ms` each default to `30000`. The two session lifetime settings, `dfs.namenode.autonomous.reads.sessions.lifetime.ms` and `dfs.client.autonomous.reads.lifetime.ms`, also default to `30000`. The effective window is capped by the original evidence, credentials, authorization and applicable server and client limits. Requests and new sessions cannot renew the underlying evidence. Permissions changed across a network partition may only be learned after communication resumes.

After expiry the server denies new grants and new block reads. An authorized block operation that already started can finish. Reading later blocks requires valid authorization and eligible copies. Recovery of strict authority takes precedence when the monitor verifies that connectivity and the necessary evidence have returned.

## Opt in to local acknowledgment and asynchronous delivery

This profile is independent of autonomous reads. Leave normal synchronous writes in use unless the workload accepts the durability window for remote copies. A successful local acknowledgment confirms the configured primary pipeline. It makes no promise that a remote DataNode has a copy. If the primary is lost before delivery, the undelivered tail can be lost. `hsync` preserves local durability semantics. The separate `dfs.namenode.datacenter.async.hflush.sync` setting defaults to `false` and can require local disk sync for `hflush` in new async files.

1. Prepare geographic placement, xattr support, the movement guard on participating DataNodes, a persistent native DataNode dataset and `dfs.block.access.token.enable=true`. Qualify the replicated, non-encrypted file profile. Async files in encryption zones or with an erasure-coding policy are refused by this preview. Verify a consistent cold recovery copy before finalization. Use an isolated test nameservice first.
2. Complete and finalize the normal upgrade, then confirm full block reports and finalized native storage on target DataNodes. The normal finalize command can precede DataNode cleanup of previous storage.
3. Set `dfs.datanode.datacenter.async.activate.pool` to the exact block pool ID on the participating DataNodes. Restart them under the same compatible version and verify protected activation on the participating volumes.
4. Set `dfs.namenode.datacenter.async.activate.pool` to the same block pool ID on the NameNode intended for activation. It records the persistent marker when taking the Active HA role with a valid QJM writer epoch. Verify the marker is replayed across failover. Both activation properties are empty by default.
5. Enable `dfs.namenode.datacenter.async.enabled` and `dfs.client.datacenter.async.enabled` on the intended server and writer profiles. Both default to `false`. Confirm eligible local acknowledgments and remote delivery with test files. Stop admission or disable the client option when the workload requires synchronous acknowledgment for newly created files.

The active dispatches completed-block delivery when async support is enabled and `dfs.namenode.datacenter.async.delivery.enabled=true` (default `true`). Delivery of confirmed prefixes of open blocks is separately controlled by `dfs.namenode.datacenter.async.delivery.prefix.enabled` (default `false`). The defaults for `dfs.namenode.datacenter.async.backlog.bytes` and `.blocks` are `1073741824` and `8192`. Exceeding these bounds can refuse new async block allocations while outstanding obligations remain recoverable. Watch the remote delivery queue and age of undelivered data before admitting more async traffic.

Removing the activation properties does not undo protected formats. Disabling client admission does not convert an existing async file to a synchronous file. After activation, recovery to pre-upgrade software requires a verified compatible recovery procedure. The isolated preview rehearsal restored a cold copy and therefore could not retain writes made after that copy was taken. Keep a recovery point with the matching NameNode, JournalNode and DataNode state and retained configuration before crossing the format boundary.

## Verify expected behavior

| Condition | Check |
| --- | --- |
| Normal operation | Open a file from each site. Record which NameNode served the metadata request and which DataNodes served data. Check each test block's replica sites against the policy. |
| Standby is behind | Verify bounded wait and fallback, and confirm the read never silently returns stale metadata. |
| Secondary site is isolated | The primary retains writes only when the necessary authority and eligible pipeline remain available. On the secondary, verify strict failure or explicitly admitted bounded autonomous read, then deny new reads after evidence expiry. |
| Primary site is lost | Verify election and fencing, the remaining journal quorum and replica availability. Check any locally acknowledged async data separately from data already delivered remotely. |
| Connectivity returns | Verify return to strict reads, resumed delivery of outstanding blocks, and restoration of the placement profile. |
| Format activation and rollback | Exercise failover, restart and cold restoration on a copy. Compare data checksums and verify that the restored state matches the chosen recovery point. |
