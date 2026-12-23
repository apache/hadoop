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

DataNode guard for recorded datacenter profiles
===============================================

Purpose and activation
----------------------

An old mover or SPS need not understand the new LocatedBlock marker. The
receiving DataNode must therefore enforce movement constraints itself. Set
`dfs.datanode.datacenter.movement.guard.enabled=true` on every participating
DataNode and restart them before enabling recorded file profiles. Default is
false. Upgraded guarded DataNodes advertise enforcement in registration. An
absent capability is false, including registrations from old binaries.

Before the first profile create, the NameNode checks every live registered
DataNode, then persists SYSTEM root attribute
`system.hdfs.multidc.movement.barrier` with version 1. An unprepared live DN
rejects activation before overwrite or ancestor creation. The seal is monotonic:
turning off recording or removing every profiled file does not remove it. Future
unguarded registrations and communications are rejected. The seal is hidden
from normal XAttr APIs and cannot be removed through those APIs.

The activation check and root mutation use NameNode locks, excluding a concurrent
registration gap. The root SET_XATTR is synchronized before the file AddOp. A
failed file creation can leave the namespace permanently guarded. Checkpoint,
edit replay, and restart retain the seal. An unsealed earlier prototype namespace
with profiles requires controlled migration; no automatic conversion exists.
The seal introduces provisional NameNode layout -69. See
[layout compatibility](DatacenterProfileLayoutCompatibility.html).

Transfer behavior
------------------

A guarded DataNode checks every REPLACE_BLOCK with its current active NameNode
after native block-token validation and before copying data or moving between
local volumes. Missing active, unsupported RPC, rejection or RPC failure prevents
the operation. No worker capability flag can bypass this check. The callback
uses the existing DataNode protocol service authentication and registration
validation. The native transfer token checks still apply.

For a recorded complete replicated block the NameNode checks the exact block
pool, identity, generation, length, current healthy placement, actual source
replica, admitted target, available requested storage type, and saved placement
requirements. Only same-DC moves preserving native rack diversity are allowed.
Same-DN storage moves are checked too. PROVIDED is excluded. Unsafe inter-DC
replacement is rejected; this change does not implement inter-DC movement plans.
Normal reconstruction and excess-replica deletion remain separate native paths
with profile-aware placement constraints.

Receiving-DN exclusion
-----------------------

After a positive permission, guarded REPLACE_BLOCK acquires a DN-local gate for
its block pool and block ID. A concurrent replacement for the same identity on
that receiving DN is rejected with ERROR, without opening a source copy or
creating another receiver. Different generations share the gate, as do different
target volumes and TCP/domain-socket handlers on that DN. Different blocks,
pools and receiving DNs remain independent. There is no waiting queue; callers
must retry through their normal movement scheduling.

The owner holds the gate through receiver/stream cleanup, releasing it before
sending its final status. Entries exist only for active operations bounded by
the balancing permits. Closing an old owner twice cannot release a newer owner.
This prevents overlapping guarded receivers from racing their temporary-file
and replica-map lifecycles. A local regression exposed that race as two ERROR
responses followed by a leftover temporary block file blocking a fresh retry.

This is not a distributed reservation or a block-generation lease. It does not
exclude ordinary writes, recovery, reconstruction, deletion or an unguarded
transfer on another DN. The authorization query still runs before gate
acquisition and its result can become stale. Existing stream validation and
profile-aware invalidation remain necessary. With the guard disabled this gate
and the guarded cleanup ordering are not used.

Operational cost and limits
----------------------------

This is an explicit **DataNode-wide** opt-in across all served block pools. Even
ordinary-block REPLACE_BLOCK requests require an upgraded reachable active NN
when the guard is enabled. Consequently Federation pools with old NameNodes
cannot use guarded replacement without upgrading them too. With all feature
flags false, native replacement behavior is unchanged. A DataNode restart is
required to change its configured guard.

`dfs.datanode.datacenter.movement.guard.timeout.ms` is the separate authorization
wait budget, in milliseconds (default 5000, positive when the guard is enabled).
Configure it before restarting the DataNode. It bounds the caller's wait for the
whole authorization query, including connection setup and RPC retries, using
monotonic time. It does not change the timeout of a pooled heartbeat connection
or the native byte-transfer timeout. OS scheduling and delivery of the ERROR
response add overhead; this is not a hard real-time guarantee.

Only the read-only authorization query runs in a deadline worker. Copying or
moving data runs on the receiving transfer thread after a timely positive result.
A late grant after this deadline cannot start the rejected transfer. Timeout,
interruption, missing active, RPC failure or exhausted deadline worker capacity
fails closed. A nested logical deadline scope is rejected rather than allowing
a different outer budget to override the guard limit. Heartbeats and other calls
can continue on the same pooled connection after a pending query is cancelled.

This reuses the bounded per-process logical-deadline executor: at most 64 workers,
no unbounded task queue, and per-call IPC cancellation. The IPC RpcCallDeadlines
JMX bean reports aggregate logical-deadline activity, not guard-only counters.
Shared transport connection setup can outlive its caller under native transport
policies; it is not forcibly interrupted because other RPCs may use it. The NN
handler itself is not cancelled. These limits prevent an unbounded per-timeout
thread/queue leak but do not promise immediate release of every transport resource.
A worker's own socket timeout before the DN deadline still does not prove
cancellation on the DN. WAN partitions and all connection/failover races require
separate qualification.

Authorization is a placement check, not a distributed topology reservation or a
new quorum protocol. Topology changes, concurrent operations, secure deployment,
HA transitions, partitions, and mixed-version operation still require end-to-end
qualification. Existing tokens are not globally revoked by activation. Trusted
cluster administrators and DataNodes remain within Hadoop's trust model.
No async ACK, autonomous reads, deployment approval, or production readiness is
implied by this guard.

Old-binary test boundary
-------------------------

Optional cross-version tests use a separately compiled pre-feature checkout,
selected by `-Dhdfs.multidc.compat.baseline.dir=/absolute/baseline/path`.
The pinned baseline has NameNode layout -67; it is not a qualification of every
released Hadoop version. Build its reactor test classes before running probes.
Without that property the old-binary cases are explicitly skipped.

A child JVM receives only one injected test driver class. Hadoop classpath entries
are redirected to the baseline; Sender, mover and protobuf-helper code sources
are checked against that directory. Direct old-Sender requests carry no profile
awareness: unsafe cross-DC replacement must fail, and a same-DC move must succeed.
A separate case runs the actual old mover CLI against guarded DataNodes and
checks resulting storage types, replication, geography and exact bytes.
The isolated CLI process enables the native MiniCluster metrics naming mode,
matching the parent test environment; baseline production classes are unmodified.

These are SIMPLE-authentication local fixtures. They do not qualify old external
SPS, secure/other-release DataNode admission, secure transfers, WAN partitions, asynchronous
ACKs or all cached/concurrent movement plans. A manual role-loss/retry fixture
adds two electable NameNodes; it is not an automatic failover or fencing test.

Delayed-authorization tests
----------------------------

The receiving DataNode is also tested while an actual NN RPC handler is held
outside namespace locks. With a 500 ms authorization budget, both cross-DN copy
and same-DN DISK-to-ARCHIVE move return ERROR before the handler is released.
Replica locations, storage types and bytes stay unchanged; no new replica exists
on the rejected cross-DN target. Heartbeats and block reports succeed while the
handler is still blocked. After releasing its late response, the rejected
transfer still does not occur; a fresh request succeeds without restarting DN/NN.
The unit and IPC fixtures cover caller interruption, cancellation registration
cleanup, executor capacity, retry budgets and stalled shared connection setup.
These are controlled local fixtures, not performance benchmarks or physical WAN
partition tests. Every retained run is recorded in the separate project test ledger.

Actual old DataNode admission tests
-------------------------------------

A separate pre-feature DataNode daemon is also launched with its own process,
loopback service ports and private test storage. Its DataNode and registration
classes must come from the pinned baseline. As a positive control it joins an
ordinary current-layout namespace, writes and hsyncs 4096 bytes with RF=1, then
reads and verifies those bytes. Against a sealed namespace the actual daemon is
rejected by the movement-guard admission check, even if its configuration contains
the new guard=true key which the old binary cannot implement. The rejection is
repeated after checkpoint/restart with new profile recording disabled. No old DN
is admitted as live in those negative cases. These are SIMPLE-authentication,
one-baseline tests, not all-release or secure enrollment qualification.

A separate receiving-DN fixture shuts down its local MiniCluster NN and repeats
REPLACE_BLOCK three times. Each must fail within the authorization wait bound;
the target has no new replica and source bytes remain intact. After restarting
NN, locations/bytes are verified before a fresh permitted retry. This models a
stopped endpoint/connection failure, not a live old active isolated by a network.
The latter has its own required [partition qualification plan](DatacenterLiveActivePartition.html).


The guarded COPY_BLOCK source also requires an exact generation stamp instead of
native BlockSender's permitted upgrade to a newer local replica. Ordinary reads
and guard-disabled copies retain native behavior. See [in-flight movement across
failover](DatacenterInFlightMovement.html) for the reproduced generation-change
case, compatibility controls and the remaining limits after admission.
