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

Opt-in same-datacenter balancing of recorded files
===================================================

Scope and configuration
-------------------------

[Recorded file profiles](DatacenterFilePolicyPersistence.html) retain logical
geographic placement requirements. Legacy getBlocks enumeration omits those
files. An aware balancer can opt into a conservative subset of movement:
transfer a replica to another DataNode in the same physical DC as its source,
while retaining normal rack, storage, duplicate-target and moved-block checks.
Inter-DC rebalancing is not implemented here.
[Mover/external SPS](DatacenterStorageMovement.html) use separate opt-in paths.

Set this property in the balancer's configuration:

```xml
<property>
  <name>dfs.balancer.datacenter.profile.movement.enabled</name>
  <value>true</value>
</property>
```

Default is false. The server must already support recorded profiles with an
enabled, compatible datacenter placement engine. This client option does not
install a placement class or enable profile recording. With false, the original
getBlocks call is used and profiled blocks remain excluded. Unrecorded blocks
continue through ordinary enumeration and placement checks.

Wire behavior and checks
--------------------------

The optional getBlocks request flag asks for profile-aware enumeration. The
response explicitly confirms support. If that confirmation is absent or false,
an aware client fails the request rather than accepting an old server's answer
as a compatible result. No new RPC method or per-candidate metadata RPC is
added. Existing startup, superuser, safemode and getBlocks operation checks are
retained for the overload.

For a recorded block, the NameNode resolves its owner/profile, checks current
placement and derives a source-bound rack allowlist from its physical map.
The version-1 response constraint contains the source DataNode UUID and permitted
destination racks; unknown versions/fields are rejected by the decoder. It
does not expose the SYSTEM descriptor through public XAttr APIs or copy the
rack map into the inode. Malformed, unsupported or currently unsatisfied profiles
are omitted. Ordinary blocks carry no additional constraint.

The balancer preserves the constraint when updating its shared DBlock. Candidate
selection checks both source UUID and destination rack, including before any
same-DataNode shortcut. A constraint fetched for one replica cannot authorize a
move from another replica. Native rack/storage checks still apply. When the
client uses BlockPlacementPolicyDatacenter, the constrained path uses its native
rack check without reinterpreting a saved file under the client's current global
DC profile. Otherwise a global primary change could reject valid saved-profile
moves or apply unrelated geographic requirements.

The current shared DBlock keeps the constraint from its latest enumeration.
Fetching that same block from another source can therefore reject an earlier
source's candidate; it cannot broaden the allowlist for that earlier source.
Improved coverage/caching and large-cluster measurements remain future work.
Rack lists are sent per enumerated constrained block, so payload and CPU cost
need measuring on large topologies. These are bounded-iteration placement hints,
not a lease on topology or a new DataNode authorization token. They do not revoke
previous block lists/tokens or make physical topology changes atomic with moves.

Mover, SPS and version boundaries
-----------------------------------

Mover obtains located files through filesystem listing rather than getBlocks,
so the legacy enumeration filter does not protect it. New mover/external SPS
workers instead use a [profile marker and identity lookup](DatacenterStorageMovement.html).
Their separate options default to false; the balancer option does not enable them.
Old workers/binaries and previously issued lists/tokens still require coordination
and an end-to-end mixed-version barrier.

This feature does not implement asynchronous ACKs, autonomous reads or a profile
conversion/rollback procedure. It does not permit replacing a required remote
copy with an extra primary copy: only same-DC movement is offered.

Validation
------------

Protocol tests cover ordinary and constrained protobuf round trips, malformed
source/rack metadata, unsupported striped combinations, explicit confirmation,
old-server rejection and legacy dispatch. Dispatcher tests reject cross-DC and
wrong-source candidates, preserve native rack constraints, and allow movement
under saved requirements after the global primary changes.

A six-DataNode MiniDFSCluster writes a real profiled file, changes global primary
through a NameNode restart, and exercises wire enumeration via NameNodeConnector.
A real Dispatcher transfer moves a primary replica to a spare node in the same
DC under native rack checks. The test waits for the target UUID to appear and source UUID to disappear,
then checks exactly three copies, two in the saved primary DC, moved-byte count
and exact file contents. It separately checks remote-source rack lists and
cross-DC rejection. After disabling the engine, aware enumeration must still
omit recorded blocks while existing bytes remain readable. This is a focused transfer fixture, not a full loaded balancer
campaign, WAN measurement, secure mover/SPS test or rolling-upgrade qualification.
