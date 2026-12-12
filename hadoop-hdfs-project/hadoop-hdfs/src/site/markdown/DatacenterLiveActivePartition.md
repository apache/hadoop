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

Live active NameNode partition: required qualification plan
============================================================

Status: planned, not qualified. Reviewed 2026-11-02. No infrastructure changes
are authorized by this document. Tests start with isolated local processes;
test AMBA integration follows a separate prepared runbook. Production is excluded.

Why this belongs to the multi-DC work
--------------------------------------

The trigger was the operator-provided [OneUptime article](https://oneuptime.com/blog/post/2026-08-07-hdfs-ha-journalnodes-zkfc-fencing/view).
The primary reference is the [Apache QJM HA guide](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Configuration_details).
QJM protects the committed edit stream with exclusive writer epochs, while
fencing is also needed to neutralize an old active's stale client service.
Logical locality, primary-site preference and a movement timeout do not replace
that authority boundary. Prefer availability only within the chosen consistency
contract; do not silently label an uncertain old active as a valid strict reader.

The pinned checkout's NameNodeRpcServer.msync checks local WRITE operation
eligibility; it does not itself perform a quorum round trip or validate a new
leadership lease. Movement authorization also checks local active eligibility.
Consequently a role string, successful msync, live JVM, responsive RPC, or an
individual TXID cannot alone prove current authority after a partition. This is
a qualification/design gap, not a claim of a newly discovered Hadoop vulnerability.

Existing tests and their limits
--------------------------------

The retained manifests cover controlled ZK session/journal failures, intercepted
and actual child-process exits, automatic takeover under local fixtures, manual
role transitions, old workers and delayed/unavailable RPC. They explicitly mark
physical fencing and real WAN partitions as unqualified. Killing the old NN,
manually demoting it before promotion, or stopping its RPC server does not test
a partitioned process that remains alive and reachable by some clients.

Required invariants
---------------------

* At most one NameNode can commit edits. Site preference and all optional read/
  delivery modes preserve QJM, election, recovery and fencing requirements.
* Before a replacement is promoted, old authority must be safely withdrawn by
  confirmed graceful demotion or effective fencing. Failed real fencing must
  not be treated as success by the qualified strict-read deployment contract.
* QJM writer exclusion alone is not a guarantee that the old active has stopped
  returning stale metadata. A no-op fencer is not proof of that guarantee, even
  though native configuration can prioritize write availability that way.
* A strict read must not report an uncertain old active's state as confirmed
  current state. Cover fresh clients with no prior state ID as well as cached
  sessions and logical providers. A direct diagnostic connection is not a
  replacement for a correctly configured logical client.
* Default behavior never enables autonomous stale reads because one RPC timed
  out. A future isolated-read mode requires explicit server and consumer opt-in,
  a separate documented consistency/ACL contract and an exposed applied boundary.
  It never grants permission to write or to override fencing.
* Movement must preserve the recorded profile and current block identity during
  promotion, including queued work and permissions issued before an epoch change.
  Existing authorization deadlines do not establish distributed reservations.
* Every acknowledged pre-fault write must survive the supported recovery path;
  unacknowledged calls may fail or require native retry. Verify committed ACK
  prefixes, content checksums, generation stamps, placement and post-heal state.

Isolation matrix (each is pending)
------------------------------------

| ID | Selective fault while NN process remains alive | Checks |
| --- | --- | --- |
| LP-01 | Active-side ZKFC loses ZooKeeper; NN retains clients and JN majority | Session expiry, election path, confirmed demotion/fence before replacement service; no assumption that a live process implies authority |
| LP-02 | Active NN loses JN majority; clients/ZKFC remain reachable | No successful new edit ACK without quorum; characterize health and read-only window; loss of JNs alone does not promise automatic promotion |
| LP-03 | Old active loses ZK and JN majority but remains client/DN reachable | Full stale-service case: process alive before neutralization, automatic election, actual fencing and correct client recovery |
| LP-04 | Client network to active fails; independent management path remains | Effective independent fence, bounded client fallback and no data/metadata loss |
| LP-05 | Fence management/SSH path also fails | No false fencing success; qualified replacement promotion remains blocked until authority is withdrawn |
| LP-06 | One-way cuts, delayed replies and an existing TCP session survive | Both directions and asymmetric routing; no reuse of cached ACTIVE state as authority proof |
| LP-07 | ZooKeeper majority unavailable, JN majority intact | No new election without ZK quorum; characterize continued existing-writer service separately |
| LP-08 | New active established, old NN receives no write attempt | Old read-only stale-service window must be tested before a write triggers journal fatal shutdown |
| LP-09 | Packet connectivity returns; old process/supervisor restarts | Old node rejoins safely, tails edits and reports blocks; no conflicting commits or silent state-ID rollback |
| LP-10 | Queue a movement grant/copy across promotion and change block generation/profile ownership | No unsafe copy/deletion or loss of required replicas; evaluate old-term authorization and cancellation/revalidation requirements |
| LP-11 | ACL/token renewal, cancellation and permission changes span the cut | Strict secure reads do not silently use an unconfirmed old authorization view; isolated-read risk explicit |
| LP-12 | Two DCs: both local NN/JN/ZK availability retained in primary, secondary WAN cut | Primary can write only while its real quorums remain available; secondary cannot write independently |
| LP-13 | Three DCs, varying majority placement and local RF minimum | Real reachable majority governs promotion; preference cannot override quorum, placement or fencing |

Execution and evidence
------------------------

Use separately identifiable NN/JN/ZKFC processes and controlled loopback TCP
proxies first. Cut only the selected directed paths. Keep client, journal,
election and independent management paths separately addressable. Do not modify
host firewall rules or production networking. Verify the old PID and a permitted
RPC are alive at fault injection; do not replace isolation with kill or an initial
manual transitionToStandby. A later successful fence may legitimately terminate it.

Run default-off controls and feature-on strict reads, old/new logical clients,
existing/fresh connections, pending movement and role recovery. Future isolated
reads and async delivery require their own full flag matrix after implementation.
Use native coordinated ZKFC failover; a forced manual transition is not substitute
evidence for fencing. Confirm the exact target before an exact-PID test fence.
Test a fence reporting failure, timeout and false success as separate controls.

Record independent timelines for fault injection, ZK disconnect/session expiry,
health changes, fencing request/actual completion, epoch/commit boundary, promotion,
client retries and healing. Capture PID liveness, roles, TXIDs/epochs, ACK prefixes,
read result boundaries, source/target UUIDs, checksums, metrics and exit codes.
Retain failure attempts as well as passing ones in the consolidated test ledger.
On AMBA, actual configured fence completion and supervisor behavior require a
reviewed test-only runbook and rollback; local simulation is not physical proof.

Before implementation sign-off
--------------------------------

Write an authority ADR before claiming strict service for LP-03/LP-08/LP-10:
choose and justify validated demotion/fencing prerequisites or a separately
designed authority/epoch/read barrier where needed. Do not invent a lease from a
role string or add a quorum operation to every read without correctness and cost
analysis. Confirm how in-flight old-term permissions remain safe. The current
code does not solve this whole design by msync or a deadline alone.

The release gate remains open until expected behavior, negative controls,
reproducible cases and measurements are in the ledger. This document schedules
the work and does not mark any LP case passed.

Local control-path evidence added 2026-11-02
---------------------------------------------

Four targeted tests now cut a real loopback TCP path used only by ZKFC health
checks and graceful demotion for an actual child NN process. Client RPC and
journal paths stay reachable. There are feature-on and feature-off cases for
truthful exact-child process fencing and for intentionally false fence success.
The latter is an expected-unsafe negative control, not a supported deployment.
A failed fence blocks replacement promotion; a confirmed process fence allows
native automatic takeover with acknowledged namespace edits retained, followed
by child restart as standby. False fence success leaves old existing and fresh
direct clients receiving stale metadata after msync without any old write attempt.

This is partial local evidence for control-path/fencing/read-only-window aspects
of LP-04/LP-05/LP-08/LP-09. It is not full coverage of those rows and does not test
simultaneous ZK/JN isolation, physical WAN/BMC fencing, secure reads or old-term
in-flight movement. See [the authority contract](DatacenterAuthorityContract.html)
for the chosen present prerequisite and the remaining design work. The complete
LP matrix is still not qualified. Per-run evidence is retained separately; the
consolidated ledger will be refreshed only at the end before community publication.

Active-side ZooKeeper transport isolation added 2026-11-02
-----------------------------------------------------------

Four further cases route only ZKFC0's actual ZooKeeper connection through a
separate loopback proxy. Cutting that path closes established connections and
rejects reconnects. No server-side closeSession, forced expiry, controller stop
or initial manual NN transition is used. A negotiated 4000 ms test session budget
and native election/session recovery drive the outcome. Other ZKFCs retain their
direct ZooKeeper paths; the old NN's journal and client paths remain reachable.

With demotion RPC still reachable, a replacement is elected, old NN becomes
standby without process death or any hard-fence callback, and pre-fault namespace
ACK paths remain visible. Restoring the ZK path produces a different positive
session ID and election participation without failback. With demotion RPC cut
as well, failed fencing blocks promotion, then the exact-process fence is required
before takeover. Healing both paths permits standby/session recovery. Both cases
have feature-off controls. Separate manifests retain the session IDs and timings.

This is local evidence for LP-01's access-loss mechanics and portions of
LP-04/05/09. It uses a single test ZooKeeper server, not a failing production
ensemble majority; journal paths have not been cut. Complete physical, asymmetric,
combined ZK/JN and in-flight movement qualification remains pending. The consolidated
ledger is intentionally not refreshed until final preparation for community publication.

Selective JournalNode RPC access loss added 2026-11-02
--------------------------------------------------------

The child NN alone now uses three proxy endpoints for shared/required edit RPCs;
other NNs retain direct access to the same running JournalNodes. New cases cut
one old-NN path and acknowledge another edit with two paths, then cut a second
path. The old JVM remains alive for a read-only observation before a real write
fails: native required-journal handling terminates that actual child with exit 1.
Both native synchronous and asynchronous edit-log modes have feature-off controls.
The successor writes using its intact quorum without first healing the old paths;
all acknowledged namespace paths are retained. An unacknowledged edit is correctly
recorded as an unknown outcome, not assumed absent. Healing permits child restart
as standby. No JournalNode process is stopped by these cases.

Another feature-on/off pair combines old-NN JN-majority RPC loss, ZKFC0 ZooKeeper
loss and blocked demotion RPC. It performs no old write after cutting the paths,
so a journal-fatal exit cannot hide the live read-only window. Failed fencing
blocks promotion; confirmed exact-process fencing permits takeover and recovery.

These are local RPC-path cases for LP-02/LP-03 mechanics. JN HTTP edit fetching is
not blocked, ZooKeeper has one test server, namespace directory ACKs are checked
rather than DataNode block content, and no physical management/WAN fence is proved.
Asymmetric cuts, secure behavior and in-flight old-term movement remain separate
qualification work. Native async edit logging here is unrelated to the still
unimplemented asynchronous remote block delivery feature.


Asymmetric JournalNode response qualification
--------------------------------------------

The test proxy can hold only backend-to-client bytes on established sessions,
while leaving client-to-backend requests flowing. Each response pump retains at
most one 8192-byte user-space chunk; TCP backpressure bounds additional data.
It does not accumulate an unbounded reply queue. Healing releases buffered bytes;
whole-path shutdown closes sockets, wakes waiting pumps and joins the executor.
This is a byte-stream delay, not an RPC-aware journal interceptor or packet loss
simulation. A chunk already past the gate when enabled is allowed to finish.

The delayed-reply cases require actual bytes waiting on two JN response paths
and an incomplete client write, then release replies before the configured QJM
write timeout. The same NN process must acknowledge and remain active without
fencing. The persistent-hold cases first acknowledge with two available response
paths, then withhold a second path until native required-journal failure exits
the old process. A successor retains all acknowledged paths and writes through
its direct JN connections before the old paths heal. An unacknowledged edit has
unknown outcome and is not assumed absent. Both cases cover native sync/async
edit logging with feature-on/off controls.

This addresses only the response direction of LP-06 on local SIMPLE RPC paths.
Request-direction blackholes, real asymmetric routing, JN HTTP, secure/load/WAN
behavior and in-flight block movement across old writer epochs remain open.
Neither msync nor a local ACTIVE result becomes proof of current quorum authority.


Asymmetric JournalNode request qualification
-------------------------------------------

The same bounded proxy now independently holds client-to-backend bytes. The
backend-to-client pump remains available. This is stream withholding with TCP
backpressure, not a kernel packet blackhole. It can be applied to already-open
journal sessions; healing does not close or recreate those sessions. Tests count
accepted connections before and after a short delay in both directions, requiring
that recovery used the existing sessions instead of a reconnect.

Four request-hold cases require bytes waiting on two old-NN request paths and an
incomplete direct client mutation, then release before native QJM timeout. The
same NN process must finish the write and remain active without fencing. Four
persistent request-hold cases acknowledge a mutation with one path held, withhold
a second path, then require a real old-process required-journal fatal exit on a
write. A successor writes via its intact direct JN paths before healing and all
acknowledged namespace paths remain visible. The failed write has unknown outcome.
Native synchronous/asynchronous edit logging each have feature-off controls.

Together with response holds, these qualify local SIMPLE RPC stream delays in
both directions only. A separate old-epoch case below crosses promotion.
Physical asymmetric routing, JN HTTP, secure/load/WAN tests and in-flight block
movement remain separate gates. A delayed byte stream that has not crossed the gate is
closed when its peer disconnects; these cases do not inject orphaned late packets
from a previous writer term into a new connection.


Delayed old-writer requests across promotion
-------------------------------------------

A separate four-case fixture holds requests on two warmed old-NN-to-JN TCP
sessions while a direct client mutation waits without a journal majority ACK.
It then cuts only the old ZKFC's ZooKeeper and NN-control paths. The old NN
process remains alive and the candidate is blocked while the test fencer fails.
A deliberately false-success test fence permits automatic promotion without
killing that process. This is a negative control, not a supported fencing policy.
The successor accesses the JNs directly, recovers the edit segment and commits a
new mutation. Before releasing the old requests, the test requires that the two
held-path JournalNodes have advanced their writer epochs.

The old bytes are then released on the existing TCP sessions. The old client
must not receive SUCCESS; the real old child must exit with status 1 on a
required-journal flush failure, and its log must contain the native lower-than-
promised-epoch rejection. A mere timeout does not satisfy this check. The
successor must keep its acknowledged prefix and continue writing. The held
mutation has an unknown outcome: recovery may include it even though its original
client received no successful ACK. Its recovered presence must stay unchanged
after the old requests are released.

After healing, the test explicitly restarts the child on its existing storage,
requires a new PID and STANDBY role, and waits for the old ZKFC to replace its
ZooKeeper session. The successor remains active and the namespace checks repeat.
Both native synchronous/asynchronous edit loggers have feature-on/off controls.
These fixtures use a 60-second test-only QJM/client timeout so promotion can occur
before the pending call expires; they do not change any product default.

This demonstrates native QJM write fencing for these local SIMPLE RPC sessions.
It does not make false process fencing safe: an old read-only NN can still return
stale metadata before a write discovers the epoch conflict. ACTIVE/msync alone
is not proof of authority. Effective fencing/demotion remains required for the
strict readable-standby contract. Physical/WAN cuts, secure transport, JN HTTP,
other RPC orderings, sustained load and movement across this window remain
qualification gates. No new authority protocol or product code is introduced by
these tests.


Delayed valid JournalNode responses across promotion
----------------------------------------------------

Four companion cases hold only JN-to-old-NN responses on two existing sessions,
leaving requests flowing. Before isolating the old controller, they require all
three journals' post-flush highest-written TXIDs to advance past the acknowledged
baseline. A test-only accessor reads that boundary without adding a journal RPC
or changing production visibility. The old client is still waiting for its ACK.
As in the request-direction case, a false-success test fence permits promotion
while the old NN remains alive. The successor must recover the held operation,
commit its own mutation and advance the held-path journals' writer epochs.

Releasing those previously generated responses must complete the old operation
successfully on the existing sessions. This is a valid late ACK: the operation
was persisted before the role change and is present in the recovered namespace.
Reply delivery time does not assign it to the new writer epoch. It must not be
confused with a new old-epoch request arriving after the new epoch's promise.
A fresh direct mutation through the old NN must then fail, with native QJM epoch
rejection and required-journal process exit. The rejected operation must be
absent from the successor, which retains the earlier confirmed operations and
continues to write. Healed child rejoin/session replacement checks also repeat.

Native async/sync edit logging each have feature-on/off controls. These are local
SIMPLE-auth RPC fixtures with a synthetic negative-control fence. They do not
make false fencing safe for read-only service, and do not qualify physical/WAN
routing, JN HTTP, secure tokens or sustained load. The durable-boundary read is
specific to the fixture and adds no new product metrics or authority mechanism.


Closed-file bytes with confirmed process fencing
------------------------------------------------

A four-case fixture adds three real DataNodes to the child-NN/QJM/ZKFC topology.
Rack1 and rack2 map to primary DC1; rack3 maps to DC2. Feature-on cases enable
recorded two-local/one-remote placement and the DN movement guard. Default-off
controls use native placement; with these three DNs RF=3 also spans the three
racks. Both native synchronous/asynchronous edit loggers are exercised.

Before injecting faults, the client writes 8703 bytes in three 4096-byte blocks,
hsyncs with UPDATE_LENGTH and closes the file. The fixture waits for registration
and storage capacity on the actual active NN, independently of any readable
standby's inventory. Static rack mappings are carried in child configuration;
parent-JVM static state alone does not configure the child. It then cuts old
ZKFC-to-ZooKeeper/control and two old-NN-to-JN RPC paths. Client and DN paths stay
available. While the fence fails, replacement NNs must remain standby and the
old process must still read the existing file. No old mutation is attempted in
this interval, so a journal fatal exit cannot replace the fencing check.

A truthful exact-child fence permits automatic takeover only after old-process
death. The successor must read the original file and write a new 1537-byte RF=3
file. Before isolation, in the failed-fence interval, after promotion and after
healed child rejoin, checks compare full HDFS bytes, native file checksum,
block-pool/ID/generation/length/offset, replica UUID sets, RF=3 and 2+1 geography.
Every replica is also inspected directly on its DN for stored generation, length,
validity and exact block bytes. Profile movement markers must match feature-on
and default-off cases. The healed child must be standby with a new PID and the
old controller must obtain a new ZooKeeper session.

The fixture uses normal DN reports rather than MiniDFSCluster's synchronous
all-NN report trigger: the latter can wait indefinitely on the already fenced NN.
The readiness and report-helper failures encountered during fixture development
are retained separately from successful results. Product runtime behavior is
unchanged by these test adjustments.

This is closed-file, namespace-failover evidence with live DNs. No DataNode is
isolated, stopped or loses storage; reconstruction monitors are not disabled.
It does not qualify open-file lease/pipeline recovery, DN loss, physical WAN or
independent BMC/SSH fencing, encryption/secure movement or sustained load. Native
async edits remain unrelated to asynchronous remote data-block delivery.


Open-file confirmed prefix and lease recovery
--------------------------------------------

Four additional cases leave the 8703-byte, three-block RF=3 file open after
hsync(UPDATE_LENGTH). The last block is under construction, while the first two
blocks are complete. The old writer's client and all DNs remain reachable during
the same old-controller/ZooKeeper/two-journal-path isolation. A failing fence
must leave replacement NNs standby and the old NN alive; its direct client must
still read the confirmed prefix. Only a truthful exact-child process fence then
permits automatic promotion.

After promotion the writer stream is aborted without completeFile. An independent
client to the actual successor must find an under-construction inode and complete
native recoverLease. The recovered closed file must contain exactly the synced
prefix. Block pools, IDs, offsets and the three replica UUIDs are preserved. The
last block must advance its generation during recovery; the two completed blocks
must retain theirs. Every DN's stored generation, length, finalized validity and
exact bytes are checked, with RF=3/two-primary-one-remote placement and profile
movement markers matching the feature-on/default-off control.

The recovery client then appends 1537 bytes, hsyncs with UPDATE_LENGTH and closes.
The same last block advances its generation again; completed blocks are unchanged.
Full concatenated bytes and every physical replica are verified. After healed
child restart, standby role and replacement ZooKeeper session, bytes and checksum
must remain stable and the successor remains active. Native sync/async edits each
have feature-on/off controls. Product runtime behavior is not changed by these
fixtures.

No unconfirmed tail is injected: this checks an explicitly synchronized prefix,
not rollback or truncation of arbitrary unacknowledged data. It does not exercise
a continuing original writer, a lost pipeline DN, secure token recovery, local
reader routing, physical WAN/BMC fencing or sustained load. DNs remain live and
reconstruction monitors are not disabled. As in the closed-file case, normal
reports are used instead of an all-NN synchronous trigger on a fenced endpoint.


Continuing the original logical HA writer
----------------------------------------

Four further cases retain the original logical HA client and its exact open
output stream during the same old-controller/two-journal-path isolation and
confirmed process fence. The initial 8703-byte prefix is hsynced with UPDATE_LENGTH
and remains readable from the old NN while fencing fails. After automatic
promotion, that stream writes another 4096 bytes. This fills the former partial
third block and allocates a fourth block through the successor, then hsyncs with
UPDATE_LENGTH and closes. The client name stays unchanged and the inode remains
under construction until that close. No lease recovery is invoked.

The resulting 12799-byte file must contain the exact prefix and suffix. Its first
three blocks keep their pools, IDs, generations, offsets and replica UUID sets;
with all pipeline DNs alive no generation bump is expected for those blocks in
this fixture. The fourth block has a new ID, offset 12288 and length 511. RF=3,
2+1 geography, profile marker, stored generation/length/validity and direct bytes
on every DN are checked for every block. After healed child rejoin as standby,
bytes and checksum remain stable and the successor stays active. Native sync/async
edit logging each have feature-on/off controls.

This qualifies client metadata failover and block-boundary continuation with an
intact DN pipeline. It does not demonstrate recovery of a failed pipeline DN or
an in-flight allocation reply lost during promotion. Neither the successful hsync
nor the logical writer creates a new fencing/authority protocol. Physical/WAN,
secure, load and the wider partition matrix remain qualification gates.


Pipeline replacement with a spare DataNode after takeover
--------------------------------------------------------

A four-case fixture first writes and hsyncs a 511-byte prefix using the original
three-DN RF=3 pipeline, including one remote DC2 DN. Only then are three spares
added, one per rack. The child NN and all in-process NNs receive the complete
six-host rack map. The active must see registration and capacity for all six
before isolation. After the same selective paths are cut and a confirmed child
fence permits takeover, the successor must also see the six ready DNs. The test
then stops the original remote pipeline DN and continues the same output stream
with 1537 more bytes.

These cases explicitly set replacement policy ALWAYS and best-effort=false,
with a 10-second client data-socket timeout. These are test-only choices, not new
product defaults. The live client pipeline after hsync must contain three unique
DNs, retain the two surviving originals, exclude the stopped DN and contain
exactly one new DN. This directly observes client pipeline replacement rather
than inferring it from background reconstruction. Closing the file must preserve
the block pool/ID, grow its generation, and retain exact prefix and suffix bytes.
The NameNode's final location set must equal that observed pipeline. Every listed
replica is inspected directly for stored generation, length, validity and bytes;
nonparticipating spares are not counted as pipeline replicas.

With the recorded profile enabled, the replacement must preserve two primary
copies plus one remote copy. Feature-off controls use the native placement policy:
RF=3 and data correctness are required, while actual DC counts are recorded
without imposing the new geographic guarantee. The targeted controls observed
three primary copies and no remote copy after replacement; this is an observed
outcome of this fixture, not a promise that all native replacements choose that
layout. Both native synchronous/asynchronous edit loggers are covered. Healed
child-NN rejoin as standby, ZooKeeper session replacement, bytes and checksum are
checked after pipeline recovery.

The failed DN remains stopped here. Its return with an old generation and stale
replica invalidation, lack of a suitable spare, secure recovery, physical/WAN
routing, JN HTTP and sustained load remain separate qualification gates. This is
NN failover followed by one DN failure, not every overlapping fault ordering or
an asynchronous remote-block delivery mode.


Returning a DataNode with a stale pipeline replica
------------------------------------------------

Four companion cases restart the stopped DN after the recovered pipeline has
closed the 2048-byte file with a newer generation. Before stopping it, the test
captures its old generation, 511-byte prefix and data/metadata paths. Immediately
before restart those files must still exist and contain that prefix. No stale
file is created or restored by the test. The same DN storage is reopened with
its previous UUID and transfer port. Because MiniDFSCluster restart initializes
the registration asynchronously, the fixture explicitly waits for its DN ID
before comparing that identity.

The test waits for native processing of the old replica, dispatching existing
BlockManager invalidation work and using ordinary DN heartbeats/reports. It does
not delete replica files itself or invoke an all-NN synchronous report trigger.
The returned DN must have no replica-map entry for the block and no block data
or metadata files on any of its volumes, including moved paths. The captured old
paths must also be gone. Before and after this cleanup and healed old-NN rejoin,
the three current pipeline UUIDs, newer generation, exact bytes, RF=3, checksum
and applicable recorded geography must remain unchanged. This detects source
loss even if reconstruction could otherwise restore the replica count.

Native sync/async edit logging each have feature-on/off controls. Default-off
replacement geography is recorded rather than required to be 2+1; it may differ
between runs. Profile-on must preserve its 2+1 requirement. These controlled
local restarts do not qualify an arbitrary storage crash, corrupt journal,
secure deployment, all fault orderings, a missing suitable spare or physical/WAN
fencing. DNs are in-process MiniDFSCluster daemons; the isolated old NN is a real
child JVM. No product runtime cleanup mechanism is added by this fixture.


No eligible remote pipeline replacement
-------------------------------------

Four cases add only two primary-site spares after the initial three-DN pipeline
has hsynced a 511-byte prefix. After confirmed NN fencing/takeover, the sole remote
DN is stopped. In the explicit ALWAYS/best-effort=false replacement mode,
profile-on must reject the attempted write/hsync instead of substituting a primary
DN for the required remote. The error must identify replacement/geographic
failure and the confirmed prefix must remain readable. Default-off controls
continue through a primary replacement, acknowledge all 2048 submitted bytes and
close with three primary copies. These are controlled settings, not a claim
about every native replacement policy.

The same remote DN is restarted. In profile-on cases the failed writer is aborted
without completeFile, then a successor client performs native recoverLease.
Native recovery may close on its two selected RBW replicas while excluding the
returned RWR replica. A closed inode does not mean its desired geography has
already been restored. Recovered bytes must contain the confirmed prefix and
be an exact prefix of the submitted bytes, between 511 and 2048 bytes. No result
is assumed for the unacknowledged tail.

The earlier retained fixtures explicitly requested an asynchronous full block report
from the returned DN to the current active only, dispatch native reconstruction
work and set pending-reconstruction timeout to 2 seconds rather than its pinned
source default of 300 seconds. This exposes native cleanup and retry within a
bounded test: the first copy can collide with the obsolete RUR slot before that
slot is removed. RF=3, the recorded 2+1 geography, direct replica bytes/generations,
block identity and checksum must be restored; healed old-NN standby/session checks
repeat. Native sync/async edits each have feature-on/off controls.

The report request and shortened timeout were test controls. The first retained
attempt without the post-recovery report and the next attempt with the default
pending timeout did not restore RF=3 within their test budgets. The current
fixtures have removed both controls to exercise the implementation below. Wider
qualification of delayed updateReplica replies, role transitions, secure and
physical failures remains open; this is not a production availability guarantee.


Automatic cleanup of omitted old-generation recovery slots
----------------------------------------------------------

For a recorded contiguous file, an accepted close-file lease recovery inspects
the original UC reports before replacing them with its selected participants.
Reported RWR replicas with an older generation and an omitted DN are marked
obsolete through native corruption/invalidation handling. Current/newer reported
generations and selected participants are protected. A same-storage UC report
refreshes its replica state as well as its generation, so a returned RWR does
not remain labelled with its initial RBW state. Native best-state selection and
copy-truncate recovery are unchanged.

For these profiled old-generation corrupt replicas, invalidation retains the
corrupt storage reference until the DN's deletion IBR. Target selection therefore
continues to exclude the occupied slot until deletion is acknowledged, rather
than scheduling a transfer that collides with RUR and waits for the pending-work
timeout. Native removal on the deletion IBR releases the target and ordinary
reconstruction repairs placement. A late old-generation deletion acknowledgement
cannot remove a newer healthy location. An already reported current/newer replica
is also excluded from obsolete marking if its recovery reply was lost.

No new RPC, worker queue, filesystem layout or timeout default is introduced.
Ordinary files retain native immediate metadata removal; the new cleanup is
scoped to recorded profiles. The current missing-remote fixture now requires
native pending-reconstruction timeout (300 seconds in the pinned source), sends
no post-recovery forced block report and manually dispatches no reconstruction.
It still has the documented MiniCluster heartbeat/health-check and client
replacement settings, so this is a correctness qualification, not a WAN latency
benchmark or a promise that every test setting equals a production default.

Unit metadata models cover old deletion acknowledgement, current/newer reports,
a current finalized replica whose update reply is lost, and nonprofiled behavior.
The cleanup-failover fixtures also hold the real asynchronous old-replica deletion
before memory/file removal, perform a second ZKFC graceful failover, verify the
confirmed prefix through the logical HA client, and release deletion only after
the new active is serving the closed file. Both synchronous and asynchronous edit
logging must restore RF=3 and the 2+1 profile without a forced block report or
shortened pending timeout; direct replica bytes and the checksum are checked again
after the original NameNode rejoins. This qualifies the graceful transition at
that deletion window, not crash recovery or every possible message ordering.

Additional snapshot/truncate histories, absent deletion acknowledgements,
secure/mixed-version environments, sustained load and physical failures remain
required release qualifications.

Recovery update succeeds but its success reply fails
---------------------------------------------------

The recovery-reply fixtures select a real peer InterDatanodeProtocol RPC handler.
After that DN updates/finalizes the replica and queues its received-block report,
the fault injector waits until the active NN has observed the new generation in
its original UC reports. The handler then throws an IOException instead of
returning the successful storage ID. Thus native recovery omits that DN from its
successful participant list even though its current replica exists and is known
to the NN. Both synchronous and asynchronous edit logging must preserve this
same DN UUID as a healthy current location through close and repair; replacing
it with a spare cannot satisfy this assertion. Direct bytes, RF=3, 2+1 placement,
block identity/generation and checksum after the original NN rejoins are checked.

The injector is a no-op in normal operation and introduces no protocol field or
production timeout. This exercises an actual RPC error after a successful mutation
and an observed IBR; it does not drop TCP packets. Complete packet loss/timeouts,
newer-generation races and crash/replay across these windows remain separate
qualifications. The report-after-commit variants are described below.


Late recovery reports and a second promotion
-------------------------------------------

The late-report fixtures use the existing test-only pauseIBR/resumeIBR controls
to hold received/deleted IBRs on the five DNs before lease recovery. A real peer
RPC updates the replica and returns an injected error while its new-generation
report is still held. Recovery commits and closes on its successful participants.
Before resuming IBRs, the fixture verifies that the failed-reply DN physically
holds a finalized current-generation replica, the confirmed prefix remains
readable, and that unknown location is not advertised by the NN that closed the
file. Both edit-logging modes are exercised. Additional variants perform a
second ZKFC graceful failover while IBRs are still held and verify the closed
file through the logical HA client. A data read at that point must either return
the exact confirmed prefix or explicitly fail with BlockMissingException if the
new active lacks verified current locations; the outcome is recorded. Only then
are reports resumed. A successful exact-prefix data read and placement recovery
are mandatory after reports resume. Withholding every DN's current reports does
not create a data-availability guarantee at a newly promoted NN.

Replay must retain the old-generation RBW/RWR target exclusion when force-completing
a profiled contiguous block. Removing that storage at CLOSE replay would allow
a new active to select the still-occupied RUR slot for reconstruction. The NN
therefore retains a per-block, per-DN copy of the reported obsolete generation.
This is report-derived metadata, distinct from HA decision queues: clearing those
queues does not discard the evidence. The ordinary mis-replication scan rebuilds
native invalidation work, subject to native minimum-good-copy and stale-report
guards. Receiving current reports also retries work that could not safely be
queued at promotion. Stale-report deferrals remain postponed for later scans.
The invalidation uses the observed generation for that DN, never a current block
copied from another report; delayed older evidence cannot downgrade a newer
known obsolete generation. A validated current report clears the old exclusion
also when its storage changed. Location/block removal frees the retained entry.

The late-report tests require the same failed-reply UUID to become healthy after
resume. The convergence wait checks both RF=3 and the recorded 2+1 placement;
three temporary primary copies do not meet that condition. Direct replica bytes, block
identity/generation and checksum after the original NN rejoins. No full block
report or reconstruction work is manually dispatched, and the native pending
reconstruction timeout remains unchanged. MiniCluster timing and replacement
settings remain test controls, not production WAN guarantees.

This metadata is transient and can be rebuilt only from available UC/report
history. The focused process-crash/checkpoint fixtures below cover an additional
window; they do not establish arbitrary crash recovery or loss of every relevant
report. Missing delete acknowledgements, snapshots/copy-truncate, secure/mixed
versions and physical/load failures remain release gates. No new worker, protocol
or layout is introduced by this reconciliation.


Active process death while obsolete deletion is held
---------------------------------------------------

The crash fixtures hold the same real old-generation RUR deletion before memory
and disk removal. The external NameNode is restarted on its existing storage,
made active through ZKFC, and checked for the closed file and confirmed prefix.
The harness then forcibly destroys only its tracked child Java Process, waits
for process death and checks a nonzero exit status. The next active is selected
by ordinary automatic ZKFC election; the harness does not manually promote that
successor. It reads the confirmed prefix while deletion is still held, then
releases deletion and requires RF=3, the recorded 2+1 placement, current block
identity/generation, direct replica bytes and checksum after the dead NN rejoins.
Both synchronous and asynchronous edit logging are exercised.

The checkpoint variants additionally enter native safe mode on that external
active, call saveNamespace, leave safe mode and require a newer positive image
TXID before process death. After automatic takeover, a fresh child JVM must load
that exact checkpoint: its native log must identify the expected image TXID.
The cold NN is promoted while old-RUR deletion remains held. Its inode must be
closed, its recorded file profile must be present and its confirmed data must
be readable. Since the inode was complete in the checkpoint, the previous UC
and obsolete-recovery index cannot survive in that JVM's memory. Ordinary DN
reports must provide the evidence used for reconciliation. Deletion is then
released and placement/data are checked, followed by another role transition
and a checksum check.

Explicit setup promotions wait for healthy ZKFC and allow at most three admin
attempts only when a response contains EOF, recording every such outcome and
independently verifying the requested role and data. This does not qualify
first-attempt administrative response reliability. Crash takeover itself is
never replaced by a manual promotion or an admin retry.

Deletion holds are bounded test controls: 90 seconds for process-crash cases,
120 seconds for checkpoint cases, with release in finally. They do not change
production timeouts. Native pending reconstruction remains unchanged; the
fixture sends no forced full block report and manually dispatches no repair.
These are local SIMPLE fixtures with live JournalNodes, ZooKeeper and DataNodes.
They do not simulate loss of a whole DC, lost/corrupt images, power-loss durability
of all disks, or all possible death points within recovery. Those remain separate
qualifications alongside secure, physical-network and load tests.


Successful recovery reply withheld until a real client timeout
------------------------------------------------------------

The response-timeout fixtures route peer DN IPC endpoints through loopback TCP
proxies while leaving UUIDs and data-transfer endpoints unchanged. Only the
private IPC port is changed by the test, under the NN's global lock; registration
is not replayed. Assertions require guard capability and every storage's block
report counter to remain unchanged. The original ports and proxies are restored
in finally. This avoids changing target eligibility while injecting the fault.

A real peer RPC handler updates/finalizes its replica and queues the received
report. The existing test hook then arms response holding and returns normally;
it does not throw the earlier injected IOException. The proxy holds serialized
reply bytes until the native recovery caller logs SocketTimeoutException for
that proxy port and excludes the peer from its successful participant list.
The fixture requires nonzero held bytes, the matching Failed to updateBlock
warning, and no injected-server-failure marker in the captured recovery log.
After the NN commits and closes the file, the response hold is released. A
successful server mutation can therefore coexist with an abandoned success reply.

Both synchronous/asynchronous edit logging and report-before/report-after-commit
orders are exercised. The late-report cases use the existing IBR pause/resume
control. The same updated peer UUID must become a healthy current location;
RF=3, recorded 2+1 placement, direct replica bytes, block identity/generation and
checksum after the original NN rejoins are required. No full block report or
reconstruction work is manually dispatched. The recovery RPC timeout uses the
fixture's existing 10-second setting; native pending reconstruction is unchanged.
This is correctness testing with an actual TCP-held reply and native client
timeout, not a physical WAN latency measurement.

Complete request loss before mutation, duplicate recovery attempts, simultaneous
role changes during the held response, secure/mixed-version connections and
physical-network/load behavior remain separate qualification cases. The
production recovery code, wire protocol and timeout defaults are unchanged by
these test fixtures.


Role changes while an old recovery reply remains held
----------------------------------------------------

The response-role fixtures first prove that a serialized peer success reply is
held and that its original coordinator thread is still alive. ZKFC transfers
the active role to the other live NN before that caller completes. Recovery
through the logical HA client must close the same file with a generation newer
than the held mutation. The confirmed prefix must already be readable at that
new generation before the old reply is released.

Timeout variants wait for the old caller's real SocketTimeoutException, release
the hold and join that exact coordinator thread. Positive late-success variants
instead promote the original NN again after the newer close, then forward the
old reply while its caller remains pending. A proxy counter requires actual
forwarding of previously held bytes. No SocketTimeoutException may occur in this
positive control, and a fresh FSNamesystem log capture must show the old recovery
commit reaching the re-promoted NN. Joining the old worker must leave the newer
closed block's ID, generation, length and bytes unchanged. This exercises the
late commit against an active NN, beyond a standby-role rejection alone.

The existing recovery-start fault hook identifies the coordinator thread from
its recovery stack, avoiding unrelated BlockReceiver calls. No production hook
or protocol is added. Positive late-success controls use a 30-second test socket
timeout to allow the explicit role transitions; timeout controls retain the
10-second fixture setting. Production defaults and native pending reconstruction
remain unchanged. Setup GRM EOF retries retain the separately documented limits;
requested roles and the original caller's pending state are independently checked.

Both edit-logging modes require RF=3, 2+1 placement, current locations and direct
replica bytes, then a checksum check after the original NN rejoins. An additional
sweep checks every DN's replica map and all of its volumes: old generations and
obsolete data/meta paths must be absent; an absent map entry must not leave old
files, and an existing current entry must have only its registered data/meta
paths. Extra valid current-generation copies are not mistaken for obsolete data.
These tests use the fixed acknowledged-prefix history described above. Other
length histories, request loss before mutation, duplicates, snapshots/truncate,
secure/mixed versions and physical WAN/load remain separate qualifications.


Update request held after successful recovery initialization
----------------------------------------------------------

Four additional fixtures hold an actual updateReplicaUnderRecovery request on a
loopback peer route, after initReplicaRecovery has succeeded and its reply has
reached the coordinator. Initialization has already installed RUR state; the
fault is before UPDATE mutation, not before all server-side changes. While the
request is held, the peer must retain its old generation and report zero applied
updates. Two timeout cases require a native SocketTimeoutException and zero
forwarded held-request bytes. The route then closes both sockets before releasing
the request gate, preventing accidental late delivery by a parked proxy pump.
Two positive controls release the request before the deadline and require one
successful update with actual forwarded bytes. Both edit-logging modes are used.

An omitted old RBW report needs the same profiled recovery exclusion as an old
RWR report. Otherwise a peer initialized into RUR but never updated can retain an
obsolete physical replica after the file closes. Accepted recovery and close
replay recognize both old reported states; current/newer generations and selected
participants remain protected. This does not alter native best-state recovery
participant selection or the unprofiled path. Unit tests cover both old states,
replay/requeue and protection of current/newer reports.

Every fixture checks closed state, confirmed prefix, current generation, RF=3 and
recorded 2+1 placement. It also sweeps all DN replica maps and physical data/meta
paths for obsolete generations. A successful read and correct RF alone are not
proof that obsolete copies have been removed. These tests do not qualify delayed
request execution after later promotions, duplicates, secure RPC or physical WAN
packet loss.

Late UPDATE after a newer recovery
---------------------------------

Two more fixtures preserve the old active's held UPDATE route while promoting
the other NN through ZKFC. Only the old NN's recovery descriptors use test proxy
ports; the new active's independent descriptors use native DN IPC endpoints.
Consequently the newer recovery can finish while the old request is still held.
Before release, the same target DN must hold a FINALIZED replica at the newer
generation, through recovery or ordinary reconstruction. The test does not assume
that every original participant is selected by the newer recovery.

The old caller must remain alive, with zero forwarded bytes and zero applied old
updates. Releasing the request must forward actual bytes and enter the native
dataset UPDATE handler with the old recovery ID and the current replica. The
caller must receive the native non-RUR state rejection, with no socket timeout.
The old worker must terminate; block ID, generation, length, closed state and
confirmed data must remain unchanged. RF=3, recorded 2+1 placement, all-DN map and
physical data/meta sweep, checksum and original NN rejoin are checked afterward.
Both edit-logging modes are covered. These cases use a test-only 30s socket
budget; production defaults are unchanged. This qualifies late execution against
a finalized newer replica, not duplicates or every possible RUR/recovery-ID race.

Late UPDATE while the newer recovery remains uncommitted
-------------------------------------------------------

Two fixtures hold the newer init reply after native initialization has installed
the newer recovery ID on the same peer. The dataset lock has already been
released, allowing the old request to enter independently. The file must still
be open and the replica must be RUR. Delivering the old UPDATE must produce a
native recovery-ID mismatch, with actual forwarded bytes, zero successful old
updates, no socket timeout and completion of the old worker. The replica must
retain its newer recovery ID, original generation and byte length; the file must
remain open while the newer init reply is held. Only then is that reply released.
The newer recovery must close at its expected generation and preserve confirmed
data, RF=3, recorded 2+1 placement, checksum and the all-DN replica/file sweep.
Both edit-logging modes are used. The hook is test-only and imposes no production
pause or timeout. This is separate from the finalized-replica state rejection
and does not qualify duplicate requests or every recovery history.

Repeated UPDATE after loss of the first successful reply
-------------------------------------------------------

Four fixtures repeat the same UPDATE arguments through a new InterDatanodeProtocol
RPC after the actual first successful reply times out at the coordinator. Original
peer block arguments are captured from initialization; new ID, recovery ID and
length are recorded from the actual successful mutation. Both edit-logging modes
and early/late current IBR windows are covered. This is an explicit caller retry
with a new call ID, not packet replay or a claim of automatic coordinator retry.

The same peer must already hold a FINALIZED replica. The repeated operation must
enter the native dataset handler and fail its non-RUR state check without a retry
socket timeout. Exactly one successful update is permitted. Replica state,
generation, length, data/meta paths and both files' full contents must be unchanged.
After reports resume, the failed-reply UUID must be healthy; confirmed data,
RF=3, recorded 2+1 placement, all-DN map/physical-file sweep, checksum and NN
rejoin are required. Same-call-ID caching and concurrent duplicates remain
separate from this fixture. No production retry, timeout or protocol is added.

Physical deletion while the DELETED notice is delayed
-----------------------------------------------------

Four fixtures pause only the obsolete replica DN's IBR delivery before releasing
its physical deletion. They require the old replica to disappear from the map,
its recorded data/meta URIs and all matching volume paths, while exact old-generation
DELETED notices remain queued for at least two NN actors. Test-only observers
read the pending queues under their native monitor and read retained corrupt
storage under the NN GLOBAL read lock; they do not edit those structures.

The NN must still exclude that DN from healthy advertised locations. Confirmed
data must remain readable. Additional variants perform another ZKFC promotion
AFTER physical deletion while notices remain held and require the exclusion to
survive. Both edit-logging modes are used. After resuming IBR delivery, native
processing must clear the exclusion and ordinary reconstruction must restore
RF=3/recorded 2+1 placement, current direct replicas, all-DN map/data/meta sweep,
checksum and original NN rejoin. No full block report or reconstruction is
manually forced and the native pending timeout is unchanged.

This is delayed notice delivery. Permanent loss of the queued notice, followed
by independent reconciliation through re-registration or a full report, is a
separate qualification; the held-notice fixture must not be cited as that proof.

Lost DELETED notice reconciled by a full block report
----------------------------------------------------

Four further fixtures filter only the exact old-generation DELETED entry from
the peer's per-NN client reports, consume it as successfully sent and keep the
filter active. Other notification entries, heartbeats and full reports pass
through unchanged. This is test-side notification loss, not a physical packet
fault. Mockito is isolated in a dedicated test helper; shared DataNodeTestUtils
has no Mockito dependency.

After releasing IBR transmission, both live NN routes must record actual drops
while the active retains obsolete storage exclusion. Any reconnect replacing the
installed filter fails the proof. The fixture explicitly requests a native FULL
report only to the active and requires its storage report count to advance.
The full-report preflush is also filtered, so it cannot deliver the lost DELETED.
Native full-report reconciliation must remove the exclusion; ordinary repair
must recover RF=3/recorded 2+1 placement/current bytes/all-DN map and file sweep,
checksum and NN rejoin. Both edit modes and extra post-delete promotion are used.

This qualifies recovery once the full report is requested. Periodic-report
latency and DN process restart/re-registration are separate gates. The original
external NN is offline during loss injection; the loss assertion covers the two
live NN routes. No production report interval, retry or protocol is changed.

DN restart with the original deletion queue never resumed
--------------------------------------------------------

Four fixtures stop the obsolete replica DN after physical deletion while its
exact old-generation DELETED notices remain queued and IBR delivery is paused.
They never resume that instance's queue. MiniDFSCluster starts a distinct DN on
its existing disks/ports; the UUID must be unchanged and its actors/queues are
new. Native logs must show successful registration of that UUID with the current
active, and a fresh native NN processReport entry must identify the same UUID. The
new DN's full-report metric and active storage report count must be positive;
a reused metrics source name alone is insufficient. Obsolete storage exclusion must clear without requesting a full
report or dispatching reconstruction work manually. Ordinary re-registration
and reporting can include regenerated notices after a repeated invalidation;
this is not a claim that full reporting alone caused every transition.

Confirmed data, RF=3/recorded 2+1 placement, current direct replicas, all-DN map
and physical-file sweep, checksum and NN rejoin are required. Both edit modes
and optional promotion after deletion are covered. This is clean in-process
MiniCluster DN stop/start, not an external JVM kill, disk loss or all-NN outage.
Production report intervals and reconstruction timeouts remain unchanged.

Periodic full-report recovery without restart or administrative trigger
---------------------------------------------------------------------

Four fixtures use a 2000ms native full-report interval only in the test configuration.
Exact obsolete DELETED entries remain filtered. A test-side full-report RPC gate
first suppresses reports before NN while the DN scheduler continues. After actual
DELETED loss, another scheduled report must be suppressed with zero forwarded
reports, unchanged NN counts and retained corrupt-storage exclusion. This is the
negative control. The helper then changes only an atomic filtering flag; it does
not notify the scheduler, request a report, restart the DN or dispatch repair.

The next native scheduled report must be forwarded through a real RPC and advance
the active NN storage-report count. The DELETED filter remains installed. Native
reconciliation and reconstruction must restore exclusion state, RF=3/recorded
2+1 placement, confirmed bytes, all-DN replica/file sweep, checksum and NN rejoin.
Both edit modes and optional post-delete promotion are exercised. Report wait is
measured from opening the test gate, with a 10s local bound. The negative-control
reports are consumed by the test translator; positive reports use the native RPC.
This is not physical packet loss or a production WAN/load benchmark. Runtime
report intervals, reconstruction timeout and retry behavior remain unchanged.

The native full-report preflush is independent of the ordinary test IBR pause.
Consequently an exact DELETED notice may already have been consumed by the loss
filter before the queued-notice snapshot. Periodic fixtures accept that snapshot
only if exact notices are still queued for at least two actors OR exact loss is
proven on both live NN routes. They record the alternatives separately and retain
the independent native-exclusion/report-gate/data checks.

Overlapping original UPDATE and two new-call-ID retries
------------------------------------------------------

Four fixtures hold the original UPDATE before server mutation and launch two
new RPC callers with the same captured per-peer old block, new ID, recovery ID
and confirmed-prefix length. Both edit modes are covered. Free-race cases make
no winner assumption. Retry-first cases keep the original request held until a
retry has performed the mutation, then release the original.

The existing after-update hook holds the successful reply while other calls
must enter native handlers and reject the FINALIZED state. Three exact peer IPC
entries, one replica=ReplicaUnderRecovery and two FINALIZED entries, and at least
two distinct handler threads are required. Coordinator failures are correlated
with the unique block pool because block IDs/generations repeat across fixtures.
Exactly one mutation and two native state rejections are allowed; no socket
timeout substitutes for rejection. The winner reply is then released and all
retry callers and the original worker must terminate. Exactly one of the three
RPCs may succeed. The normal close/data/RF=3/2+1 placement/current-replica sweep,
checksum and NN rejoin checks apply even when the original coordinator's peer
RPC loses the race to a retry.

This exercises overlapping server handlers while the winner reply is held,
not concurrent mutation inside the native dataset lock or same-call-ID packet
replay. Socket30s/winner-hold20s are test controls; runtime defaults are unchanged.

Byte-identical replay with the same call and client ID
----------------------------------------------------

Four fixtures capture the actual UPDATE frame after successful initialization.
The loopback proxy reconstructs one bounded length-prefixed IPC frame, parses the
RPC identity and method headers, then forwards the same byte array once or twice
on the same connection. No header, payload, retry count or client ID is rewritten.
The native successful handler's call/client/retry identity must match the captured
header. Its reply is held while a replayed UPDATE must enter native finalized-state
rejection. That failure may finish the original caller before its first success
reply can be delivered; only one mutation is allowed. Single-delivery controls
must instead wait for their held success. Both edit modes, exact peer entry counts,
hook/worker completion, no timeout and normal data/placement/replica-sweep/checksum/
NN-rejoin guarantees are checked.

Two separate real-socket cases force a two-byte partial length header and a seven-byte
partial frame before sending the rest. Backend bytes must equal exactly one/two
copies of the original frame; parsing must preserve its identity. Actual MiniCluster
UPDATE frames are archived per case. This is application-frame replay over loopback,
not OS packet duplication or a secure SASL replay qualification. Production protocol,
timeouts and retry behavior are unchanged.

Confirmed-prefix and single-block boundary matrix
------------------------------------------------

Eight fixtures vary the acknowledged hsync prefix across1,512,4095,4096 bytes
with block size4096 and an attempted1537-byte unacknowledged tail. Both edit modes
reuse actual fencing/remote loss/return and native lease close. Before recovery,
per-DN state, generation, disk length and visible length are recorded. Varying
prefixes across fixtures does not prove unequal lengths inside one recovery;
the measured distinct-length count is retained as evidence.

Partial original blocks must recover with a newer generation. An already complete
4096-byte confirmed block must preserve its generation and exact data at lease
close. One final located block, confirmed data/RF=3/2+1 placement/direct copies,
all-DN replica sweep, checksum and NN rejoin are required. A further whole-volume
blk_* namespace sweep rejects unexpected block IDs/metadata left by failed next-
block allocation. This whole-volume assertion is only for the one-file isolated
fixture, not a general shared-cluster rule. Unacknowledged heterogeneous-tail and
snapshot/copy-truncate histories remain separate qualifications. Production code,
reporting and pending-reconstruction timeout are unchanged.

Actual unequal unacknowledged replica tails
-----------------------------------------

Four fixtures create differing lengths through an ordinary client write at
prefix512/4095, not by editing replica files. The existing middle-to-last mirror
hook holds a real pipeline edge. Require first-DN disk length>prefix, actual data
file size>=that length, last-DN disk length==prefix and the writer still pending.
Abort the client before ACK/pipeline repair, join its failed write, then lose the
sole remote DN and release the interruptible mirror gate as a failed path.
After remote return, actual lease-recovery inputs must still have unequal lengths.
The accepted recovery generation must exceed every observed input generation.

Confirmed bytes must survive. An unacknowledged operation is not an atomic rollback
promise: recovered data may include a known part of the submitted tail. Require
current data/RF=3/2+1 placement/direct replicas/all-DN and whole-volume sweeps,
checksum and NN rejoin. On every finalized current replica, read the native meta
header, assert exact metadata length and independently verify all checksum chunks
against that replica's data, including partial last chunks. No disk/checksum bytes
are fabricated or rewritten by the test. Both edit modes are used; production
code/defaults/pending timeout are unchanged. Other states/length conflicts and
snapshot/copy-truncate histories remain separate qualifications.
