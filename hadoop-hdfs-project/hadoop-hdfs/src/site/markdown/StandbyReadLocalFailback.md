<!---
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

<!-- SPDX-License-Identifier: Apache-2.0 -->

Returning reads to a recovered local replica
============================================

Motivation and scope
---------------------

The initial datacenter preference sorts read candidates local-first. After a
local failure, ObserverReadProxyProvider can successfully use a remote replica
and keep it as its current candidate. Initial sorting alone does not make an
existing client return when the local endpoint recovers.

The optional client setting below periodically reconsiders the local prefix.
It supports ordinary Observers and, with the separate client/server opt-ins,
the experimental readable Standbys. It never promotes a NameNode, changes the
Active failover provider's order or permits autonomous reads.

Configuration
--------------

```xml
<property>
  <name>dfs.client.failover.observer.locality.enabled.ns</name>
  <value>true</value>
</property>
<property>
  <name>dfs.client.failover.observer.locality.datacenter.ns</name>
  <value>dc2</value>
</property>
<property>
  <name>dfs.client.failover.observer.locality.failback.period.ns</name>
  <value>30s</value>
</property>
```

Configure the normal logical nameservice addresses, ObserverReadProxyProvider
and explicit `dfs.namenode.datacenter.ns.NN_ID` labels as described in
[datacenter-local read candidates](DatacenterLocalReadCandidates.html).
Readable Standbys additionally require the separate capability/consistency
settings in [Standby read replicas](StandbyReadReplicas.html).

| Property | Default | Meaning |
| --- | --- | --- |
| `dfs.client.failover.observer.locality.failback.period` | `0ms` | Global default; zero disables periodic reconsideration |
| `dfs.client.failover.observer.locality.failback.period.NS` | Global value | Nameservice override, including zero to disable |

Negative durations are rejected. A positive duration requires locality enabled
for that nameservice. A valid locality map with no local endpoint has no local
prefix to revisit and keeps the original candidate behavior. Settings are read
when constructing the provider, not hot-reloaded.

Selection behavior
-------------------

The provider remembers the monotonic time of its latest local candidate
selection. When a read enters the existing replica-selection loop, after the
normal required Active msync, it checks whether its current candidate is remote
and the configured period has elapsed. If so, it resets selection to the local
prefix. The existing role/capability probe and coordinated read then run.
A failed or lagging local candidate retains the ordinary remote/Active fallback.
A successful local candidate is retained; local-only operation does not trigger
periodic state probes merely because this setting is enabled.

The timestamp and selection reset share the provider monitor, preventing a
healthy concurrent recovery burst from independently resetting the same
selection repeatedly. This limits selection cycles, not every RPC: concurrent
reads can still attempt the same failing local endpoint, and several local
candidates can be tried within one cycle.

This is request-driven. It creates no background timer, no scheduled socket
activity and no promise of recovery exactly after the configured duration.
The existing no-Observer probe suppression can postpone reconsideration when
there is no working replica. A healthy remote replica normally keeps the
replica loop eligible and is reconsidered on a later read after the period.

Consistency, cost and compatibility
-----------------------------------

Required state IDs are not lowered, the Standby capability check remains
mandatory, and strict Standby mode still msyncs with Active before every read.
The existing logical read deadline is not restarted or extended for local
failback: probes and catch-up consume the same invocation budget. A slow local
endpoint can therefore add latency or exhaust that budget. Select the period
with this cost in mind; 30s above is an example, not a measured recommendation.

Zero is the default and preserves the previous sticky-remote behavior. Writes,
active-only reads, authentication, HA election, JournalNode quorum and DataNode
placement/selection are unchanged. A local metadata read does not guarantee
that the returned data blocks are local.

Validation and limits
----------------------

Client routing tests use a controlled monotonic clock to check the period
boundary, default zero, per-nameservice zero override, repeated local failure,
configuration errors and concurrent recovery. They also check mandatory msync
in strict Standby mode. A real three-NN QJM MiniCluster test first reads from
local Standby NN2, stops it and verifies remote Standby NN1, then restarts NN2
and waits for the same logical client to return locally after catch-up.

This is not WAN, latency/load or disconnected-read certification. Runtime
configuration refresh, dynamic DC discovery, ranking remote sites by cost,
primary-DC election preference and asynchronous block delivery remain separate.
