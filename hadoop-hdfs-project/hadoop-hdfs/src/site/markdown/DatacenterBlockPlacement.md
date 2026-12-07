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

Opt-in datacenter placement for replicated blocks
================================================

Implementation and scope
-------------------------

`BlockPlacementPolicyDatacenter` connects the
[replica requirements verifier](DatacenterReplicaRequirements.html) to new-block
target selection, placement verification, reconstruction target selection,
excess-copy deletion and movement checks. It is a cluster/nameservice policy
for ordinary replicated blocks. It does not introduce asynchronous ACKs,
autonomous reads or a persisted per-file async delivery policy.

DataNodes still use the normal HDFS write pipeline and acknowledgement protocol.
New allocations require the configured geographic profile before returning a
pipeline. Later pipeline failure/recovery retains normal HDFS behavior; this
policy does not independently guarantee a remote ACK after every degraded
pipeline event. Byte durability and sync guarantees are those of the actual
participating pipeline and operation. Local metadata reads do not prove local
block availability.

Configuration
--------------

```xml
<property>
  <name>dfs.block.replicator.classname</name>
  <value>org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter</value>
</property>
<property>
  <name>dfs.block.placement.datacenter.enabled</name>
  <value>true</value>
</property>
<property>
  <name>dfs.ha.primary.datacenter</name>
  <value>dc1</value>
</property>
<property>
  <name>dfs.block.placement.datacenter.local.minimum</name>
  <value>1</value>
</property>
<property>
  <name>dfs.block.placement.datacenter.remote.datacenters</name>
  <value>dc2,dc3</value>
</property>
<property>
  <name>dfs.block.placement.datacenter.rack-map</name>
  <value>/rack1=dc1,/rack2=dc1,/rack3=dc2,/rack4=dc3</value>
</property>
```

The example permits RF=3 1+1+1 across three DCs. Setting local.minimum=2
requires RF>=4 for those three required DCs. For two DCs use remotes=dc2 and
map both local racks to dc1; RF=3/local.minimum=2 produces at least 2+1.
The minimum counts different DataNodes; separate primary-rack minima are not
implemented by this setting.

The enabled flag defaults to false and local.minimum to 1. The class must be
selected separately; setting enabled=true while leaving the default class does
not install this policy. With this class selected but enabled=false, its entry
points delegate to BlockPlacementPolicyDefault and do not require DC settings.
The geographic settings and primary support `.NAMESERVICE` overrides. They are
read during policy initialization; this is not a per-request client claim or a
hot-reloaded profile. The rack map is operator configuration describing actual
DataNode topology, not automatically inferred from rack names.

Allocation, reconstruction and cleanup
---------------------------------------

Required slots are selected in rounds: at most one primary copy, then one copy
for each missing remote site, followed by further rounds for outstanding quotas.
This lets native rack checks see the remote rack before filling a multi-copy
primary quota. Exhausting primary first could reject two eligible primary hosts
on one rack even though the final two-site placement is valid. Unconstrained
extra copies are selected only after all required site counts are met. Each selection reuses
native storage eligibility, capacity, decommission/stale handling, exclusion
sets and storage-policy selection. Native pipeline distance sorting is reused;
selection order is not a promise of the wire pipeline's first node. Favored
node hints cannot override explicit geographic requirements.

The new allocation validation hook is a no-op for existing policies. For this
policy it rejects an insufficient RF or incomplete geographic target set before
BlockManager returns the newly allocated pipeline. A one-node routing decision,
such as a WebHDFS redirect, remains distinct from actual RF=1 block allocation:
routing can choose one node, but an actual block with an insufficient RF fails.
An unavailable required site therefore blocks new allocations in this mode.

Placement status combines native rack requirements with datacenter requirements.
Reconstruction can return partial progress toward missing sites without
pretending that a new initial block is complete. Excess deletion filters
candidates against the remaining geographic profile, including delete hints,
then uses native rack/storage-type selection. Multiple deletions re-evaluate
the remaining set and consume excess storage-type slots. Movement checks retain
native rack checks and reject moves that lose a required site.

RF remains the file's explicit target. Existing files whose RF is too small for
the selected profile are reported unsatisfied with an explanatory error; the
policy does not silently raise their target or schedule replicas solely to
invent a larger RF. Operators must reconcile such files before enabling the
profile. Failure of an add-block operation is not an atomic rollback of the
file-creation RPC; an empty/incomplete file may remain, as with other failed
HDFS writes.

Compatibility and remaining limits
-----------------------------------

* This initial policy supports replicated blocks. Selecting it as the EC policy
  or using a node-group-aware topology while enabled is rejected.
* It does not combine the separate UpgradeDomain or other custom placement
  policies. Native storage policy checks are reused; that does not imply every
  third-party placement constraint is preserved.
* Current target selection builds filtered exclusion sets by scanning topology
  leaves. Large-cluster allocation cost and WAN/load performance need measuring.
* Unknown racks do not satisfy the profile. Incorrect operator mappings can
  misdescribe physical failure domains; configuration cannot prove location.
* Changes to this global profile can change desired placement of files without
  a recorded descriptor. Recorded files retain their logical requirements via
  [profile consumers](DatacenterProfileConsumers.html). Neither case implements
  asynchronous ACKs. PROVIDED storage is unsupported for geographic targets.
* Physical DC loss, long/asymmetric partitions, secure multi-DC reconstruction,
  decommission/balancer stress, mixed-version upgrade and rollback remain
  separate qualification. No production deployment is implied by local tests.

Validation
-----------

Unit tests exercise remote writers, RF/local-min conflicts, unavailable sites,
capacity/decommission exclusions, reconstruction targeting, deletion hints,
multiple excess removals, movement, namespace overrides, disabled mode and
WebHDFS single-node routing. Existing Default/UpgradeDomain target-selection
and native placement-status checks are included in the selected regression.

Real MiniDFSCluster cases write and read back deterministic bytes with two DCs
(RF=3/min=2), three DCs (RF=3/min=1) and optional stronger protection
(RF=4/min=2). Another case stops the DN holding the remote-site copy, explicitly
marks it dead for test determinism and drives native reconstruction to a spare
DN in the same site, then checks geography and exact file bytes. This controlled
failure detection does not measure production heartbeat expiry or RTO. A normal
Default policy MiniCluster case verifies ordinary writes without DC config.

[Create-time profile persistence](DatacenterFilePolicyPersistence.html) adds a
separate default-off descriptor recorder. Recorded requirements override global
logical placement requirements for core consumers; physical topology remains
current operator configuration. Recording does not activate async guarantees.
Legacy balancer enumeration skips recorded files by default; the separate
aware option below permits same-DC movement; ordinary unrecorded files remain eligible.

[Same-DC balancing](DatacenterBalancerMovement.html) adds an aware opt-in path.
[Mover/external SPS](DatacenterStorageMovement.html) use separate marker/lookup
paths; their opt-in does not enable full inter-DC or mixed-version support.

Quota interleaving can change the selected nodes and native distance-sort tie
order. It does not add a DC-aware wire-pipeline cost model. WAN latency and
traffic must be measured separately; the policy does not promise a particular
first node or a fixed number of WAN crossings. The primary minimum counts
distinct DataNodes, not a separate minimum number of primary racks.
