<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

Data movement already admitted before NameNode failover
======================================================

Scope
-----

A positive DataNode movement admission is a check of role, block and placement
state at that time. It is not a reservation, lease, writer epoch or an atomic
transaction covering later data I/O. Fencing an old NameNode does not stop an
already admitted operation running inside a DataNode. A deadline bounds the
permission query; it does not revoke a timely positive answer after failover.

An old permission does not by itself imply an unsafe copy. A block whose identity,
generation and placement constraints remain unchanged can still be moved safely.
The qualification must distinguish this case from stale block state, and verify
bytes and replica geography rather than only RPC success or a local ACTIVE role.
No new epoch or read-authority protocol is introduced by these tests.

Deterministic local qualification
--------------------------------

`TestDatacenterStorageMovement` has same-DataNode DISK-to-ARCHIVE and cross-DataNode
copy cases. A fault-injection hook pauses the receiving DataXceiver immediately
after an actual successful admission, before data I/O. The pause runs outside all
NameNode namespace/block-manager locks. Pausing within a NameNode admission lock
could block role transition and fail to exercise the intended race.

The fixture first writes a profiled RF=3 file with two primary-DC replicas and
one secondary-DC replica. With the operation paused, it catches up standby,
demotes the original active and promotes the other NameNode, then reports DN
state to the successor. These are explicit MiniCluster transitions, not automatic
ZKFC election or physical fencing qualification.

The unchanged-block control requires safe completion after release, the original
file bytes, three replicas and two primary-site replicas. Same-DN movement retains
the replica UUID set; cross-DN completion requires the target and eventual source
removal. A second pair truncates the file to change the generation on the same
block ID before releasing the old operation. The stale transfer must fail with
no target mutation, source retention and unchanged replica locations. A fresh
permission using the current block generation must then move successfully, with
truncated bytes and required replica placement preserved. The old permission is
not reinterpreted as a guarantee that later state remained unchanged.

Guarded source generation check
-------------------------------

Native BlockSender permits a request with an older generation stamp and can
raise that stamp to the local replica generation. COPY_BLOCK does not transmit
that raised generation back as a new block identity to the receiving caller.
The first qualification run reproduced a successful cross-DN response after
truncation where strict rejection was expected. This failed run is retained;
it did not establish user-data loss or a security vulnerability.

With `dfs.datanode.datacenter.movement.guard.enabled=true`, the COPY_BLOCK source
now constructs BlockSender in exact-generation mode: a generation mismatch
throws before a successful response and block-byte streaming. Ordinary reads,
the existing BlockSender constructor and guard-disabled COPY_BLOCK retain native
upgrade behavior. A direct MiniCluster compatibility test exercises both modes.
The same flag already controls receiving-side movement admission; this change
adds the source-side generation check for guarded copies, including ordinary
blocks. It adds no second permission RPC or wire field. A fresh transfer with
the current generation remains supported, including existing old mover clients.

This check protects the observed stale-generation-at-source boundary. It is not
a distributed reservation and does not claim to serialize a generation change
after sender construction with the whole stream. That remaining race, block
identity replacement and copy/deletion after concurrent mutations require their
own qualification. All guarded source DNs must run the matching implementation.

Delayed positive permission result across promotion
--------------------------------------------------

A separate fixture pauses the old NameNode RPC handler after computing an actual
positive result and releasing namespace locks, before returning it to the IPC
serializer. The receiving DataNode still has a pending permission RPC. The test
promotes the other NameNode and verifies old STANDBY/new ACTIVE before releasing
the held positive result. This is a real local RPC with delayed handler return,
not a packet-level WAN response cut or a claim that a new permission was granted
by standby. The decision was computed while the old NN was active.

Four cases allow this result to arrive within a test-only 30000 ms guard budget:
same-DN/cross-DN, unchanged/truncated generation. Unchanged block completion is
checked for bytes and DC placement. Changed generations must fail without target
mutation, then a fresh current-generation permission must work. Two additional
cases use a 500 ms budget: the receiving DN must return ERROR while the old
positive result is still held. After promotion and releasing that result, no
transfer may start; the source, bytes and replica placement remain intact, and
a fresh transfer succeeds. The runtime default timeout is unchanged.

A receiving-side observation hook distinguishes permission still waiting from
permission already admitted. Pending permission workers, actual response status,
replica storage and file bytes are checked; role strings alone are not proof of
correct movement. Native generation checking and receiver deadline cancellation
are both necessary parts of the tested behavior. These are deterministic manual
MiniCluster transitions and do not replace automatic failover/fencing tests.

Delete and recreate after admission
----------------------------------

Two further fixtures pause the receiving DN after positive admission, promote
the other NN, then delete and recreate the same filename. The new inode and
block IDs must differ, and the new file has a deliberately different byte pattern.
The old block must never be adopted by the new inode or cause deletion of its
new block. Both same-DN storage movement and cross-DN copying are covered.

An existing asynchronous-deletion test hook temporarily retains obsolete replicas.
The test requires the old operation to complete successfully, materialize an
actual orphan copy and preserve the old byte pattern on that copy. This avoids
a weaker case where the old source disappears and copying simply fails. The
new namespace still returns only the new block and byte pattern. After releasing
the deletion barrier, the current NN's normal reports/invalidation mechanism must
remove the obsolete block from all DN replica maps and every captured physical
block file, including the moved/copied target. No new garbage collector is added.

The recreated file must keep its current replica UUID set and bytes during this
cleanup. A fresh transfer using its new block identity must then complete with
RF=3 and two primary-DC replicas. A transient orphan is not considered namespace
corruption when its identity is unreachable from the new inode and normal cleanup
removes it. These are single-block, no-snapshot, deterministic manual transitions;
snapshot ownership and concurrent in-flight streams remain separate gates.

Already constructed sender before streaming
------------------------------------------

A guarded COPY_BLOCK source now has a no-op test hook immediately after
BlockSender construction and before its successful response/checksum header.
At this point the exact-generation check has already passed and input streams
have been prepared. No namespace lock is held by the pause. Two fixtures promote
the other NameNode while the sender waits: one leaves the block unchanged, the
other truncates it from 1024 to 512 bytes and changes its generation.

The unchanged control completes normally. In the non-snapshot truncate case,
the sender retains the original read extent but the file has become shorter;
native EOF handling rejects the transfer. The target must have no accepted old
replica and the current source must remain valid with the exact truncated bytes,
verified directly from its dataset as well as through HDFS. A fresh transfer for
the current generation must succeed, and RF=3/two-primary-site placement is
checked after source replacement. The direct source-byte assertion also covers
the earlier truncated-generation and expired-reply fixtures.

This qualifies a prepared sender before payload streaming. The 1024-byte fixture
does not establish behavior after a data packet has already reached the receiver.
The no-op hook adds no new synchronization protocol or runtime permission check;
mid-stream mutation, larger/multi-packet blocks and snapshot-protected input
files remain separate tests.

Partial target data during failover and mutation
------------------------------------------------

Two more fixtures use one 1 MiB block. A no-op packet observer runs only on the
exact-generation sender used by guarded COPY_BLOCK. The source pauses after
writing at least 65536 bytes, without adding a production flush or changing packet
sizes. The test separately waits for a TEMPORARY replica on the receiving DN
with nonzero bytes on disk, verifies its physical block file is nonempty and
confirms the stream has not finished. A source write alone is not accepted as
proof of receiver progress.

The other NN is promoted while this partial target exists. The unchanged control
finishes and becomes a valid replica with normal source replacement. In the
non-snapshot truncate case the current file shrinks from 1 MiB to 512 KiB and
changes generation before the stream resumes. Native EOF handling returns ERROR.
The old target replica entry and both captured temporary data/metadata files must
be removed before a fresh current-generation transfer is attempted. Current
source bytes are read directly, namespace locations retain the three original
replicas before retry, and final file bytes/RF=3/two-primary-site placement are
checked after retry. A successful control finalizes its target; failed-transfer
temporary cleanup applies only to the truncate case.

This qualifies a deterministic local multi-packet stream and one no-snapshot
mutation. It does not create a stream reservation or establish arbitrary concurrent
mutation safety. Snapshot-owned old blocks must be distinguished from orphans;
retaining their bytes and profile until the final snapshot reference is removed
is qualified separately below.

Snapshot-owned old blocks through in-flight failover
---------------------------------------------------

Two fixtures create `first` and `last` snapshots of the original 1 MiB profiled
file. A cross-DN copy pauses after source packet progress and independently
observed partial bytes on the receiving DN. The other NN is promoted. One case
truncates the current file to 512 KiB; the other deletes and recreates the current
path with a new inode and a different byte pattern. Both current blocks must have
a different ID from the snapshot-owned old block. Copy-on-truncate preserves the
current inode; delete/recreate must change it.

Because snapshots still own the old block, its original bytes remain readable
and the old stream must finish successfully. This differs from the no-snapshot
truncate EOF case and from a genuinely unowned orphan. The saved DC profile must
remain visible even for the deleted old inode. Snapshot and current file bytes,
RF=3 and two-primary-DC placement are verified separately. Source replacement for
the snapshot block must not alter current block identity, bytes or replica UUIDs.

A direct attempt to move a primary-site snapshot replica into a secondary-site
ARCHIVE target must return ERROR with no new target replica. A successful
same-site copy alone would not demonstrate that the profile was retained: native
unprofiled copying could also succeed. The negative cross-DC check exercises the
actual snapshot-only block admission path.

Deleting the first snapshot must retain the old block in NN/DN maps, preserve its
target replica and keep the remaining snapshot readable. After deleting the last
snapshot, normal NN invalidation must remove the old block from all DN maps and
all captured physical data/metadata paths. The current file and direct source
bytes must remain intact. A fresh transfer of the current block then succeeds
with the recorded placement. No special snapshot cleanup worker is introduced.

This covers two snapshots of the same original version and deterministic manual
failover. It does not qualify every snapshot history, mixed snapshot/live profile
change, concurrent transfer combination, encryption or physical partition case.

Concurrent positive grants through role change
---------------------------------------------

Two fixtures obtain two actual positive receiving-DN permissions for the same
unchanged block, pause both before data I/O and promote the other NN. The normal
three-rack fixture moves each primary source into a different same-rack ARCHIVE
target. Both operations must return SUCCESS, and the final set must contain the
two targets plus the remote replica. The same-target fixture uses two distinct
primary hosts on one rack and one remote rack, so both source-to-target grants
respect native rack constraints. Duplicate-target requests can return one SUCCESS
and one ERROR, or both ERROR. An error is not treated as a transaction rollback:
the test checks whether a complete target replica was actually accepted. With
one accepted target, one original primary must remain; with no target, both must
remain. After cleanup a no-target outcome must permit a fresh retry, followed by
a transfer into another vacant target. Target bytes and physical source counts
are checked. The duplicate-target case is repeated five times.

A wider regression reproduced a duplicate-target failure in the fifth repeat:
both requests returned ERROR, but a temporary block file remained and prevented
a clean retry. The implementation now excludes overlapping guarded replacements
for the same block identity on one receiving DN. The losing contender fails
before source I/O; the owner releases its local gate only after receiver cleanup.
The gate includes the pool and block ID, across generation stamps. It does not
reserve namespace state or exclude other kinds of block mutation. See
[receiving-DN exclusion](DatacenterMovementGuard.html) for scope and costs.

Automatic reconstruction monitors are stopped in both NNs for these fixtures.
Only invalidation work is explicitly dispatched. An unsafe double deletion must
therefore fail the test rather than being hidden by background repair. Namespace
RF=3/two-primary-site placement, physical retained-source count, the remote
replica, final target bytes and unchanged block identity are required.

The same-target setup exposed a separate allocation-order issue before concurrency
started: exhausting primary quota before selecting a remote could fail native
intermediate rack checks or fall back from DISK to ARCHIVE unnecessarily. Site
quotas are now interleaved one copy per required site per round. Primary remains
the first quota considered; final validation, native pipeline sorting and
feature-disabled behavior are unchanged. A direct single-primary-rack/two-site
RF=3 test accompanies the actual MiniCluster concurrency case.

These cases cover an unchanged block with two queued grants and deterministic
manual transitions. They do not make grants reservations or prove arbitrary
concurrent mutation safety, and do not add new wire fields or per-block epochs.

Concurrent grants with a changed generation
------------------------------------------

Two additional fixtures obtain both positive receiving permissions before the
role transition, then truncate the current block from 1024 to 512 bytes while
both operations remain paused. Both old-generation requests must return ERROR,
for shared and distinct targets. No reconstruction is dispatched, so source
loss cannot be repaired invisibly. All three original replicas must remain valid
with the new generation and exact truncated bytes, read directly from each DN.

Before any fresh retry, both targets must have no replica-map entry and no block
data or metadata files anywhere under their fixture volumes. A fresh request for
the current generation must then succeed with RF=3/two-primary-site placement.
These checks cover old requests queued before I/O; arbitrary concurrent mutation
during every possible stream position is not claimed.

Open release gates
------------------

These cases do not cover packet-level old replies delayed on the wire,
other snapshot histories and concurrent grant/mutation combinations,
other in-flight mutation/source-deletion and snapshot recovery windows,
secure tokens, physical/WAN fencing or process-crash automatic recovery. They do
not show that arbitrary stale permissions are safe. Those LP-10 cases remain
open, along with full inter-DC movement. Native generation/replica handling must
be demonstrated for each supported path; a blanket claim based on role checking
or a fresh permission at transfer start is insufficient.
