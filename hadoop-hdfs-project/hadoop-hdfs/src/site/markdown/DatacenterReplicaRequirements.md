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

Datacenter replica requirements: verifier foundation
====================================================

Implementation status
----------------------

`DatacenterReplicaRequirements` is an internal immutable verifier and a
foundation used by the separate opt-in
[datacenter placement policy](DatacenterBlockPlacement.html). The verifier
itself is not a registered BlockPlacementPolicy, does not choose DataNodes
and does not change write ACKs. There is deliberately no async-enable configuration attached to
this foundation. Async writes and autonomous reads remain unimplemented.

The verifier takes a primary DC label, an explicit target RF, a primary-local
minimum, required remote DC labels and an explicit rack-to-DC map. Rack and DC
are distinct: for example `/rack1` and `/rack2` may both map to dc1, while
`/rack3` maps to dc2. It never infers different DCs from different racks.

RF and durability profiles
---------------------------

| Sites | RF | Primary minimum | Required minimum layout |
| --- | --- | --- | --- |
| dc1, dc2 | 3 | 1 | at least 1+1, one additional replica remains unconstrained within mapped DCs |
| dc1, dc2 | 3 | 2 | 2+1 |
| dc1, dc2, dc3 | 3 | 1 | 1+1+1 |
| dc1, dc2, dc3 | 4 | 2 | 2+1+1 |
| dc1, dc2, dc3 | 3 | 2 | rejected: minimum RF is 4 |

A stronger primary minimum is optional. RF is never raised silently. The
minimum counts distinct DataNodes, not storage volumes or independent racks;
requiring distinct primary racks remains a separate placement constraint.
One local copy does not protect undelivered data from losing its only local
host while remote delivery is unavailable.

The constructor rejects nonpositive/oversized RF, nonpositive local minimum,
duplicate required sites (including primary repeated as remote), missing rack
coverage and conflicting normalized rack labels. It supports more than three
DCs subject to a sufficient explicitly configured RF.

Verification and cleanup safety
--------------------------------

The caller must provide eligible live replicas of the same block generation.
The helper itself cannot establish liveness, packet ACK, fsync, checksum
correctness, authorization, finalized state or block-token validity.

Replicas are deduplicated by registered DataNode UUID. Multiple volumes on one
DN do not satisfy independent-copy requirements. Contradictory locations for
one UUID and replicas without UUID are rejected. An unmapped rack does not
satisfy either a required DC or the eligible total RF.

The BlockPlacementStatus result reports required additional replicas as the
maximum of the global RF shortfall and the summed per-site shortfalls. A new
replica can satisfy both, so those values are not added. A misplaced set may
need temporary extra copies before deleting an excess copy. `canRemove` checks
that the remaining set satisfies the profile; it must be combined with existing
storage-policy, generation/state and placement checks when integrated.
`hasPrimaryMinimum` is only a local-copy fact, never write authority or a
substitute for actual DataNode acknowledgements.

Integration decisions and work still required
---------------------------------------------

The planned async profile must be selected by trusted server policy with
explicit client opt-in, negotiated support and fail-closed mixed-version
behavior. A per-file/block policy must survive edit replay, fsimage/restart,
failover and snapshots; a transient client boolean or an in-memory queue is
insufficient. Candidate persistence mechanisms need verification before use.
Changing the primary or disabling the feature must not silently reinterpret
an open block's existing guarantee.

New-block allocation, pipeline replacement/recovery, block completion,
reconstruction, excess deletion, movement/balancer and append/truncate must
honor the same profile. Initial local-only allocation without reconstruction
and deletion safeguards is not an implementation of safe async delivery.
Existing replication work should be reused where it can recover missing
remote copies from durable metadata and block reports; this remains an
integration decision, not a promise of a working backlog mechanism.

Real packet ACK, hflush/hsync/close behavior, primary-local shortage, remote
outage/recovery, source-block loss, delivery concurrency/bandwidth/backpressure,
and replica reads from actual local DataNodes need fault-injected integration
tests. Unsupported EC/append/snapshot/version combinations must be rejected
explicitly until their behavior is implemented and qualified.

Tests
------

`TestDatacenterReplicaRequirements` checks two-site 2+1, three-site RF=3 1+1+1,
optional RF=4 2+1+1, conflict rejection, two racks in one DC, unknown topology,
duplicate volumes, deficit accounting and removal of the final required remote
or primary copy. These are verifier tests, not real block delivery tests.
