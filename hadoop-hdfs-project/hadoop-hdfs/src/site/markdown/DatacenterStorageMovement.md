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

Recorded profiles in mover and external SPS
============================================

Implementation scope
----------------------

New clients can opt into same-DC storage movement of ordinary replicated blocks
with a [recorded profile](DatacenterFilePolicyPersistence.html). Native mover
and external storage policy satisfier (SPS) still perform the actual transfers.
The worker code constrains planning. The receiving DataNode additionally checks
REPLACE_BLOCK admission; native copy and write ACK semantics are retained.
Inter-DC movement and full mixed-version/partition qualification remain unfinished. This feature is experimental and has not been installed on a cluster.

Configuration
--------------

| Client/service property | Default | Scope |
| --- | --- | --- |
| dfs.mover.datacenter.profile.movement.enabled | false | mover process |
| dfs.storage.policy.satisfier.datacenter.profile.movement.enabled | false | external SPS process |

These options are independent of the [aware balancer option](DatacenterBalancerMovement.html).
They do not enable recording or install a server placement policy. The server
must already use a compatible enabled datacenter placement engine and retain
valid profiles/topology. All participating DataNodes must enable
`dfs.datanode.datacenter.movement.guard.enabled` before profiles are created;
see [activation and costs](DatacenterMovementGuard.html). Config-file reload is not implemented; configure a
process before starting it. A test-only in-memory configuration change exercises
SPS retry behavior and is not a production configuration reload interface.

With false, new mover/SPS workers do not move a block marked as requiring a
profile. Mover eventually reports a non-success result if that prevents satisfying
the requested policy. SPS retries within its failure budget and reports exhaustion without claiming
completed migration;
accepting a satisfyStoragePolicy RPC means accepting work, not completing a
migration. It must not remove the hint merely because a constrained target is
unavailable. The worker needs no new profile lookup for unrecorded blocks. A guard-enabled
DataNode still authorizes every REPLACE_BLOCK with active NN, including these blocks.

Marker and authoritative lookup
---------------------------------

LocatedBlock carries an optional default-false profileMovementRequired marker.
The NameNode sets it from the block owner's internal descriptor presence, even
when decoding the descriptor or using the placement engine would fail. Thus a
malformed or unsupported descriptor is not treated as an ordinary file. The
marker is preserved through block-location and located-file/listing protobuf
responses. It reveals no profile contents and grants no permission to modify
SYSTEM XAttrs or file metadata.

An enabled worker resolves constraints using the administrative NamenodeProtocol
getBlockMovementInfo RPC. It addresses a block by pool, ID, generation stamp,
length and source DataNode identity, not by a mutable path. The NameNode retains
startup, superuser and safemode checks and acquires a READ operation/BM lock;
it uses the active's state. Missing/changed/incomplete blocks, wrong pools,
unavailable sources, unsatisfied placement and unsupported profiles fail.
A successful result includes current valid locations and the versioned,
source-bound same-DC rack allowlist. The worker also compares the returned
UUID/storage-ID/type set with its original LocatedBlock snapshot. A changed
location set requires refresh, not silent reuse of an old plan.

A server that lacks the lookup RPC cannot satisfy a marked request. However,
an old NameNode can omit the new marker while preserving an opaque SYSTEM XAttr.
This is not an end-to-end mixed-version barrier; old workers can ignore markers
as well. Those versions must be coordinated until a complete upgrade guard exists.
The response is a planning snapshot, not a topology lease or a new block token.

Mover behavior
----------------

Mover sees the marker through located filesystem metadata, unlike balancer's
getBlocks enumeration. Before scheduling a marked replica, it obtains a fresh
source-bound constraint. Dispatcher applies the source/rack check before its
same-DN shortcut and retains native rack/storage/duplicate/moved-block checks.
A current global primary on the client does not reinterpret a file's saved
logical requirements. Same-DN DISK-to-ARCHIVE movement preserves node identity;
cross-DN movement is restricted to an eligible target in the same DC.

External SPS behavior
-----------------------

The SPS Context interface defaults to rejecting marked-block lookup. An external
context implements it only with the explicit SPS option. Target planning checks
the constraint before reserving storage, both within a DN and across DNs, and
retains native rack diversity checks for cross-DN moves.

At most one cross-DN move per marked block is planned in one analysis pass.
Individually valid simultaneous moves could otherwise eliminate a rack together.
After that task finishes or times out, SPS reanalyses actual locations before
another pass. Same-DN storage changes do not change rack/DC membership.

A failed constraint lookup uses the normal delayed failure/retry path; it must
not enter the immediate IOException requeue loop. For marked files the entire planned set is registered with the attempt monitor
before any task is dispatched, so fast completion cannot race initial registration.
If one block's lookup fails while others have plans, valid plans are still tracked.
A submission failure finishes that attempt in the monitor and triggers reanalysis,
not a claim that storage migration succeeded.

The work item and monitor carry the last observed number of missing storage-type
slots. Only a decrease in this number on a fresh file inventory resets its failure
count. Successful partial passes therefore do not exhaust the budget merely
because another safe pass is needed. No-progress and permanent lookup/submission
failures remain bounded by the configured retry limit. Exhaustion is logged as
failure and native SPS hint cleanup is retained; absence of the hint alone is not
proof of successful migration. The whole file is reanalysed after completion or
timeout; partial submission is not a successful migration. This is not distributed cancellation
or a guarantee against all topology/old-worker races.

Validation and limits
-----------------------

Local six-DataNode fixtures exercise actual DISK-to-ARCHIVE movement by mover
and external SPS, both within a DN and to another DN. They check exact bytes,
RF=3, two copies in the recorded primary DC and expected DataNode identities.
Negative fixtures remove primary ARCHIVE targets: mover must not substitute
remote copies for the primary minimum, and SPS retains pending work and finishes
when primary targets return. Another case rejects SPS without opt-in and then
completes after test-only enabling. A two-block case injects a transient lookup
failure for one block and checks eventual completion of both without losing data.
A persistent-lookup-failure case checks retry exhaustion, no data movement and
preserved contents. Tests also wait for native completion-hint cleanup; actual
storage types and bytes are verified independently. PROVIDED is rejected as a
constrained destination, including before same-DN shortcuts.

Wire tests cover the default-off marker, constraint round trip, lookup dispatch
and failure propagation without legacy fallback. Actual RPC checks include wrong
generation/pool, a live source without that replica and a non-superuser denial.
Existing ordinary mover, external SPS and placement/Standby regressions are
selected separately; they are not full secure movement qualification.

Long/asymmetric partitions, secure movement, large-file/load behavior, physical
rack-map changes during queued transfers, HA races, snapshot/rename movement,
other storage-policy/type combinations, complete inter-DC movement, old-worker
coordination and mixed-version upgrade/rollback remain qualification work.
Async local ACKs, remote delivery backlog and autonomous reads are unaffected.

[NameNode layout compatibility](DatacenterProfileLayoutCompatibility.html) adds
an effective-layout/segment guard and rejects profiles under old metadata headers.
[DataNode movement guard](DatacenterMovementGuard.html) additionally checks native
REPLACE_BLOCK requests independently of worker awareness. Full old-binary, secure
and partition qualification remains open.

Optional old-binary Sender and mover CLI tests are described in
[the guard's test boundary](DatacenterMovementGuard.html). Their baseline
production classes are loaded from a separate checkout, rather than current
classes with an old version label. This does not qualify old external SPS.
