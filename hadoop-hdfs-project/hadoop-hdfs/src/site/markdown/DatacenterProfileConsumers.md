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

Applying recorded datacenter placement requirements
====================================================

Scope
------

With the default-off [profile recorder](DatacenterFilePolicyPersistence.html)
enabled, a new replicated file records its logical primary DC, primary minimum
and required remote DC labels. Core block-management operations use that
immutable descriptor instead of the current global logical profile. An
unrecorded file continues to use the configured placement policy. No existing
file is automatically converted.

For example, a file created with primary=dc1, local.minimum=2, remotes=dc2 and
RF=3 retains a desired placement of at least two distinct dc1 DataNodes and one
dc2 DataNode after the global primary changes to dc2. A new file gets the new
profile. Renaming the old file or reusing its previous path does not exchange
their requirements. The physical rack map remains current operator topology;
it is not copied into each file. RF remains the normal inode replication field.

These are placement requirements. DataNodes still use the normal pipeline,
ACK, hflush, hsync and completion mechanisms. A degraded pipeline has normal
HDFS failure/recovery behavior; the descriptor does not require a successful
remote ACK on every operation. No asynchronous write mode, local-only ACK
policy or remote-delivery capability is implemented by this change.

In particular native lease recovery can close an inode using its selected minimum
replicas before the desired geographic placement is restored. The descriptor is
retained and reconstruction must repair that deficit. Closed status alone is not
proof of geographic satisfaction. The missing-remote-spare fixture in the
[partition qualification](DatacenterLiveActivePartition.html) records this window
and its remaining default-timing recovery gate.

Consumers and mutation boundaries
----------------------------------

| Path | Behavior with a descriptor |
| --- | --- |
| Initial/additional new blocks | Validate actual file RF and geographic targets using saved requirements |
| Pipeline replacement target selection | Capture profile under namespace lock; select missing sites from the existing chosen set |
| Placement status and reconstruction | Resolve block owner, validate saved RF requirements, capture policy before unlocked work |
| Excess-copy deletion | Select deletions that retain saved geographic minima and native storage constraints |
| Append and truncate | Reject malformed/unsupported profile or incompatible engine before mutation |
| Completion and lease finalization | Validate known profile, RF and compatible engine; normal replication/ACK rules remain |
| setReplication, including replay | Reject RF below the saved floor before quota/metadata changes |
| concat, including replay | Require equal descriptors, including recorded versus unrecorded distinction, before merging blocks |
| Snapshot-only retained blocks | Resolve the owning inode and retain that file's logical requirements |
| Legacy getBlocks enumeration | Exclude recorded files; ordinary files remain eligible |

Allocation captures the profile with the inode/file ID while namespace state
is locked. It does not resolve a path again during unlocked target selection.
Reconstruction similarly captures a policy before creating the work item, so
an invalid profile cannot leave source scheduling counters incremented by a
work item that will never run. Unknown or incompatible profiles are not
silently replaced by the global profile. Background status reports them as
unsatisfied, and reconstruction/excess deletion skip them with diagnostics.

A bounded cache keeps at most 128 profile-bound placement views. Eviction does
not invalidate an in-flight view. Views share the live network topology,
DataNode host map and cluster statistics. Native runtime controls for minimum
free blocks and exclusion of slow DataNodes delegate to the policy owner, so
already-captured or evicted views observe those controls too. Native storage,
capacity, rack and decommission eligibility checks remain in use. PROVIDED
storage and EC profiles are unsupported; they cannot count as geographic
protection through the ordinary PROVIDED placement shortcut.

Movement restriction
----------------------

Legacy balancer requests do not carry the file descriptor. The NameNode
therefore does not offer recorded files through legacy getBlocks enumeration.
[An aware balancer](DatacenterBalancerMovement.html) can opt into source-bound
same-DC rack constraints to recover a conservative subset of movement.
This is a conservative restriction, not profile-aware movement support. It can
reduce balancing coverage and leave recorded data unevenly distributed.

It does not revoke block lists or tokens already returned to old workers.
Before enabling recording in any qualified deployment, running legacy workers
must be coordinated. Mover uses filesystem listing instead of getBlocks and is not protected by
that exclusion. New [mover/external SPS paths](DatacenterStorageMovement.html) use an explicit
marker and lookup. Full qualification and compatible version guards remain open. This
restriction is not a complete mixed-version protection barrier.

Configuration changes, disable and rollback
--------------------------------------------

Disabling recording affects future creates only. Existing descriptors still
apply while the geographic engine is enabled. Changing global logical primary,
minimum or remote labels does not migrate recorded files to a different profile.
Physical topology changes must still represent the required saved DC labels;
a missing required mapping is an error, not permission to weaken the profile.

Disabling the engine or selecting an incompatible placement class leaves
existing bytes readable, but descriptor-checked mutation paths fail. Background
reconstruction and excess deletion cannot safely reinterpret such files.
Operators must not treat flipping the recording flag as a migration or rollback
procedure. A controlled conversion mechanism, compatible movement and version
qualification remain future work. Restoring an older binary can bypass a new
SYSTEM attribute's meaning, even when it preserves its bytes. Codec validation
on new binaries alone cannot prevent that.

Validation and remaining work
-------------------------------

The consumer fixture uses six real local DataNodes: four mapped to dc1 and two
to dc2. It changes global primary through a NameNode restart and checks old-file
append allocation, same-path new-file allocation, replacement targets through
NameNode RPC, truncate recovery, native reconstruction after primary-copy loss,
RF increase/decrease, snapshot-only lineage, concat guards and exact file bytes.
The stopped DataNode's UUID must disappear before a reconstruction test passes;
checking only a location count could accidentally accept the old lost copy.
A separate namespace fixture injects a malformed internal profile and checks
that mutation is rejected. Public SYSTEM XAttr mutation remains prohibited.

The selected regression also covers codec/persistence, ordinary placement,
Default/UpgradeDomain target selection, ordinary allocation interactions and
secure Standby token/permission behavior. These local Java fixtures do not
measure WAN performance, physical DC partitions, production heartbeat expiry,
load/large-cache behavior or a rolling upgrade. Asynchronous ACK negotiation,
local durability floors, recoverable remote backlog/backpressure, full profile-aware
movement, autonomous reads and deployment/rollback qualification remain open.

[NameNode layout compatibility](DatacenterProfileLayoutCompatibility.html) adds
an effective-layout/segment guard and rejects profiles under old metadata headers.
This is a metadata barrier; old movement workers still require separate protection.
