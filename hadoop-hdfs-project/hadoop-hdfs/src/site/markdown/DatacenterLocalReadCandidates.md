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

Datacenter-local read candidates
================================

Status and scope
----------------

This page describes the initial client-side datacenter preference in
`ObserverReadProxyProvider`. Subsequent server-side work is documented in
[Standby read replicas](StandbyReadReplicas.html), and optional periodic local
reconsideration in [local failback](StandbyReadLocalFailback.html).

The initial component adds optional datacenter preference to `ObserverReadProxyProvider`.
It is the first client-side component of a proposed multi-datacenter read-replica
extension. It is **not** an implementation of readable HA Standbys, disconnected
reads, preferred-active election, or asynchronous block replication. No new
server capability is advertised and no authentication check is bypassed.

The motivation is to avoid choosing a remote Observer first when a local
Observer is already configured. The feature reuses the existing initial
`msync`, state alignment, role checks, retry policy, and active fallback.
It does not eliminate the initial RPC to the active or inter-datacenter traffic
needed by the existing consistency protocol.

Configuration
-------------

The following example has one active endpoint and two Observer endpoints.
HA roles are discovered by the existing provider; the datacenter labels do not
assign roles. Configure the normal HA RPC addresses and proxy provider first.

```xml
<property>
  <name>dfs.client.failover.proxy.provider.ns</name>
  <value>org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider</value>
</property>
<property>
  <name>dfs.client.failover.observer.locality.enabled.ns</name>
  <value>true</value>
</property>
<property>
  <name>dfs.client.failover.observer.locality.datacenter.ns</name>
  <value>dc2</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn0</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn1</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.namenode.datacenter.ns.nn2</name>
  <value>dc2</value>
</property>
```

| Property | Default | Meaning |
|----------|---------|---------|
| `dfs.client.failover.observer.locality.enabled` | `false` | Global client default |
| `dfs.client.failover.observer.locality.enabled.NS` | Global default | Nameservice override |
| `dfs.client.failover.observer.locality.datacenter.NS` | Unset | Required client DC when enabled |
| `dfs.namenode.datacenter.NS.NN_ID` | Unknown | DC label for a configured NN endpoint |

Labels are explicit client configuration. They are not inferred from the active
NameNode, a rack name, a reverse-DNS lookup, or the Kubernetes node hosting a pod.
An operator deploying clients through NAT must supply the intended client DC.
Labels are routing preferences, never authorization claims.

Selection and fallback
----------------------

1. Build the normal configured or randomized list of NN endpoints.
2. If locality is disabled, leave it unchanged and do not require DC labels.
3. When enabled, stably partition it: endpoints matching the client DC first,
   followed by all other endpoints. Preserve relative order within both groups.
4. Continue the existing Observer selection procedure. A local endpoint that is
   Active or Standby is not reclassified as Observer.
5. If a local Observer is unavailable, try the remaining Observer candidates;
   if none can serve the request, retain the normal active fallback.
6. Writes and initial `msync` continue through the separate active failover
   provider. Locality does not reorder that provider.

Unknown or missing NN DC labels are treated as non-local. If the client DC has
no match, the original order is retained. Empty client DC with the feature
enabled is rejected. Conflicting known DC labels for the same socket endpoint
are rejected. Multiple Observers in one DC keep their prior relative order,
including existing randomization when configured.

Compatibility and limits
------------------------

* The default is off; no RPC or protocol change is introduced.
* A locality-enabled client can use existing Observer servers. This patch does
  not promise consistency beyond the existing Observer protocol.
* Locality alone never authorizes reads on ordinary Standbys. The separate
  experimental readable-Standby opt-ins and server capability are required.
  Existing HA election and fencing behavior are unchanged.
* DNS expansion (`dfs.client.failover.resolve-needed[.NS]=true`) is rejected
  when locality is enabled. Expansion needs an explicit mapping design before
  endpoint labels can be applied safely. Ordinary hostname-based addresses
  and the existing lazy-resolution path remain supported.
* Remote candidates are not ranked by WAN cost or hierarchical rack distance.
* Preference applies on candidate selection. After fallback, an existing client
  can remain on a remote Observer with the default zero failback period.
  The separate opt-in [local failback](StandbyReadLocalFailback.html) periodically
  reconsiders local candidates after recovery.
* No DataNode placement, block read order, ACK handling, file durability,
  token validation, or server configuration is changed.

Validation
----------

`TestReadReplicaLocality` checks stable preference and remote order, default-off
behavior, missing labels, nameservice isolation, unsupported DNS expansion,
and conflicting endpoint mappings.

`TestObserverReadLocalityRouting` exercises the real invocation handler with
mocked RPC endpoints: local Observer reads, initial active `msync`, remote and
active fallback, default-off routing, skipping local Standby, and active writes.
These are client routing tests, not multi-datacenter deployment certification.
Separate secure MiniCluster, real RPC alignment and ZK election results are
documented with the server-side readable-Standby prototype; those results do
not turn these mocked routing tests into deployment certification.

Relationship to the broader proposal
------------------------------------

The experimental server extension described in StandbyReadReplicas preserves
candidate eligibility for Active, state alignment and security while accepting
permitted reads on a Standby.
Disconnected reads require explicit semantics for stale namespace state,
permissions, tokens, and locally available blocks. Asynchronous remote block
replication independently changes acknowledgement and durability guarantees.
None of those behaviors is enabled or implied by this patch's locality flag.
