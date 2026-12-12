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

Coordinated reads from electable Standby NameNodes
=================================================

Status
------

This is an experimental extension under development. It retains the HA
`STANDBY` role while enabling coordinated client reads. It does not implement
multi-master, disconnected stale reads, preferred-datacenter election or
asynchronous DataNode replication. Do not infer production readiness from a
client flag or from the availability of an unmodified HA standby.

Motivation and architecture
---------------------------

A remote datacenter may contain DataNode replicas and a Standby NameNode, yet
ordinary HA clients must contact the active for namespace operations. Observer
already supports coordinated reads, but has a separate HA role. This extension
reuses its state-alignment machinery while retaining normal Standby promotion.

The client uses `ObserverReadProxyProvider`. Optional datacenter preference is
described in [Datacenter-local read candidates](./DatacenterLocalReadCandidates.html).
NameNode state reporting remains truthful: clients and ZKFC see `STANDBY`, not a
synthetic Observer role. Writes, `msync`, leases and journal ownership continue
to use the active; the extension does not create a second writer.

Enabling the feature
--------------------

On each participating NameNode, configure:

```xml
<property>
  <name>dfs.namenode.state.context.enabled</name><value>true</value>
</property>
<property>
  <name>dfs.namenode.standby.reads.enabled</name><value>true</value>
</property>
<property>
  <name>dfs.namenode.standby.reads.catchup.timeout</name><value>1000ms</value>
</property>
```

HA must be configured. The legacy test option `dfs.ha.allow.stale.reads` must
remain false; combining stale mode with the new coordinated mode is rejected.
The catch-up timeout must be positive. These are startup settings, not a
runtime transition to Observer and not a change to the HA topology.

On clients configure the existing `ObserverReadProxyProvider` for the logical
nameservice and enable:

```xml
<property>
  <name>dfs.client.failover.standby.reads.enabled.ns</name><value>true</value>
</property>
```

The unsuffixed key is a global default; a nameservice-specific key overrides it.
Both client and server enable flags default to false. In the first version,
`dfs.client.failover.observer.auto-msync-period.ns` defaults to `0ms` when Standby
reads are enabled, and nonzero values are rejected in this mode. Each permitted
read therefore synchronizes with the active before it can use a replica.
This deliberately retains a lightweight WAN RPC and prevents cached state from
silently becoming an unrestricted disconnected-read mode. Existing Observer
clients with the new Standby flag disabled retain their previous behavior.

Capability negotiation and mixed deployments
-------------------------------------------

The existing ClientProtocol HA-state response carries an optional boolean
`standbyReadsEnabled` with protobuf default false. It does not change the HA
state enum or ZKFC protocol. Older clients ignore the optional field; older
servers omit it. The client translator caches the capability from its most
recent successful state probe. The Java accessor is local, not a new RPC.

A client considers a Standby endpoint only when it has opted in and the server
advertised support. A server with the feature disabled still rejects namespace
reads. That rejection happens before queue alignment, so a stale endpoint
cannot indefinitely retain a request it is not allowed to execute.

Consistency, waiting and fallback
---------------------------------

1. Synchronize client state with the active through `msync`.
2. Choose a configured Observer or advertised readable Standby, optionally
   preferring the client's DC.
3. A coordinated namespace read carries its required state ID. A read replica
   rejects coordinated requests without a state ID rather than serving stale
   namespace results to legacy clients. The namespace read gate also requires
   a coordinated RPC call context; enabling this feature does not grant stale
   reads to direct Java/HTTP callers. When a separate service RPC listener is
   configured, this opt-in installs the same alignment context on that listener.
4. If applied state is behind, the RPC handler requeues the call using existing
   state alignment. The new deadline bounds this queue wait on readable
   Standbys. It does not sleep inside the socket reader or hold the namespace
   lock while waiting.
5. At deadline, return `RetriableException`; the client can try another read
   replica or the active. A further-behind replica can reject earlier under
   the existing state-distance heuristic.
6. Reuse Observer checks for unavailable block locations. A read that requires
   a metadata write (for example access-time update) cannot perform that write
   on a Standby and must retry through the active path.

The timeout bounds state-alignment queue wait, not TCP connection establishment,
all RPC execution, or the aggregate time across multiple replicas. Existing
transport and failover settings still apply. The new AlignmentContext timeout
hook defaults to zero, preserving existing users of that interface, including
ordinary Observer operation.

Promotion, authentication and data paths
---------------------------------------

The NameNode remains Standby until the standard HA transition occurs. Existing
namespace locks protect transition and execution; active services, checkpoint
behavior, recovery, fencing and ZKFC election eligibility are not replaced.
After promotion, Standby-specific queue deadlines no longer apply.

The secret manager continues validating delegation tokens and their passwords;
allowing token lookup is not token authentication success. Token lookup has a
separate role gate because SASL authentication occurs before coordinated RPC
processing; it does not authorize direct namespace reads.
Permissions and block-location validation are still performed. If token state
has not yet reached the replica, a read can fail or use the existing retry
paths; this stage does not promise transparent recovery for every token-lag
case. A secure Kerberos deployment needs separate qualification.

Token cancellation and expiry are checked when authenticating a new RPC
connection. This feature does not add per-call reauthentication to connections
that are already established. A replica's token cache follows the edit log, so
revocation is not instantaneous at all replicas. Mandatory active `msync` is a
consistency requirement of this client provider, not a cluster-wide token
revocation mechanism. Disconnected reads would require a separate policy for
stale credentials and permissions; they are not enabled by this patch.

File bytes are read directly from DataNodes. This feature does not change RF,
block placement, the write pipeline, ACKs, `hflush`/`hsync`, or remote durability.
A local metadata answer alone does not guarantee that all file blocks are local.

Isolation and disabling
-----------------------

The coordinated provider does not switch to autonomous reads. If the active cannot be reached,
a required `msync` fails through the usual transport/failover policy. The client
must not silently return an old result simply because a local copy exists.
Clients do not take over journal ownership to satisfy a read request.

A separate experimental [bounded autonomous-read API](./AutonomousReadSessions.html)
requires independent server, client and DataNode opt-ins. Its stale-authorization
contract does not change the coordinated provider described on this page.

Disable the client opt-in first to route reads through the normal provider
behavior. Server settings take effect on restart. Complete any upgrade/rollback
using a version-consistent build of common, HDFS client and HDFS server: this
patch changes an internal common RPC interface and generated protobuf code.
Replacing individual JARs in an unrelated Hadoop version is not supported.

Validation requirements
-----------------------

Client tests cover locality, capability absence/refresh, disabled servers and
fallback. MiniQJMHACluster tests use three real NameNodes, three JournalNodes
and a DataNode: actual metadata/data reads, bounded lag fallback, queued
catch-up, rejection of unaligned clients, permissions, delegation-token reads,
invalid token rejection, manual promotion, and client/server opt-out.
A variant of the upstream ZKFC shutdown/restart scenario runs with readable
Standbys enabled. Existing Observer tests must continue to pass.

`TestSecureStandbyReadReplica` uses a real MiniKDC and Kerberos-secured
MiniQJMHACluster, with no insecure-mode token shortcut. It covers file bytes
and permission denial for a Kerberos user, token-only RPC, missing-token lag
fallback and a fresh client's local read after tailing, renewal, cancellation,
tampered passwords, expiry, and replication of a rotated master key. The
rotation test uses the manager's timer, then stops further rotation before
manually tailing and checking tokens issued before and after the rotation.
Cancellation assertions use fresh RPC identities/connections; they do not
claim termination of existing authenticated connections.

These tests are not an actual WAN partition, a secure production deployment,
or multi-DC certification. Benchmarking, workload stress, production Kerberos
qualification, concurrent token lifecycle/HA transition cases, supported-operation
auditing, logical-deadline stress qualification and AMBA compatibility/backport remain required
before rollout.

Operation eligibility
---------------------

Only explicitly listed, coordinated operations can acquire the new Standby
READ permission. See the [operation audit](StandbyReadOperations.html) for the
annotated-method inventory, atime behavior, excluded operations, qualification
gaps and timeout boundaries.

Logical read deadlines
-----------------------

A separate opt-in [logical read deadline](StandbyReadDeadlines.html) can bound
one synchronous ReadOnly RPC across msync, probes and retries. It defaults to
off and does not cover DataNode bytes or remotely cancel server work.

Automatic failover qualification
--------------------------------

Additional [ZKFC integration scenarios](StandbyReadAutomaticFailover.html)
exercise all three election candidates, concurrent reads, denied external
fencing and graceful demotion of a live old NN, each with a feature-off baseline.
The fixture's boundaries are explicit; real DC partition/fencing remains open.

Session and quorum boundaries
------------------------------

[Session/quorum tests](StandbyReadQuorumBoundaries.html) distinguish an expired
elector session, loss of coordination, and loss of journal majority. They also
qualify recovery of an acknowledged prefix and journal-level epoch fencing.

NameNode fatal journal failure
--------------------------------

A [fatal/restart matrix](StandbyReadNameNodeJournalFailure.html) exercises actual
NameNode RPC failure, intercepted process exit and recovery of acknowledged
namespace with both edit-log implementations and a feature-off baseline.

See [separate-JVM process recovery](StandbyReadProcessRecovery.html) for the
local fatal-exit and automatic-takeover fixture and its limits.

See [abrupt process loss](StandbyReadAbruptProcessLoss.html) for externally
forced child-JVM death and the strict-read behavior during the no-Active gap.

[Optional local failback](StandbyReadLocalFailback.html) lets an existing client
reconsider recovered local replicas after serving reads remotely. The default
period is zero; no HA role or consistency setting is changed by that option.

[Primary datacenter preference](StandbyReadPrimaryDatacenter.html) describes
the separate advisory promotion flag. It never substitutes for quorum
placement and does not force a healthy Active to move when primary returns.

[Datacenter block placement](DatacenterBlockPlacement.html) documents a separate
opt-in replicated-block policy. Its normal pipelines are not asynchronous
remote delivery, and replica metadata locality does not prove block locality.

[File profile persistence](DatacenterFilePolicyPersistence.html) documents the
optional SYSTEM descriptor, namespace recovery tests and the remaining gap
between recording a profile and enforcing an asynchronous per-file contract.

[File profile consumers](DatacenterProfileConsumers.html) apply recorded logical
placement requirements to core block-management paths. Legacy movement is
conservatively excluded for recorded files; asynchronous ACKs remain unimplemented.

[Same-DC balancing](DatacenterBalancerMovement.html) documents the separate
default-off balancer option and its mover/SPS and version boundaries.

[Mover/external SPS profiles](DatacenterStorageMovement.html) document separate
default-off same-DC movement, identity lookup, retry behavior and remaining limits.

[NameNode layout compatibility](DatacenterProfileLayoutCompatibility.html) adds
an effective-layout/segment guard and rejects profiles under old metadata headers.
This is a metadata barrier; old movement workers still require separate protection.
