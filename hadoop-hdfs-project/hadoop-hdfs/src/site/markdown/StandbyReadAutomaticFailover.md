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

Readable Standby automatic failover qualification
================================================

This documents the local `TestReadableStandbyZKFailover` fixture for the
experimental [Standby read replica](StandbyReadReplicas.html) implementation.
It supplements the earlier manual-transition and deadline tests; it does not
claim multi-DC partition or physical fencing certification.

Fixture and baseline
---------------------

The fixture runs three NameNodes, three real JournalNodes with QJM, three
DFSZKFailoverControllers and one embedded ZooKeeper server. There are zero
DataNodes: assertions concern namespace metadata, committed directory writes
and client routing, not file bytes or block durability. All components run in
one test JVM; network connections use local interfaces. The new ZooKeeper
listener and ZKFC port reservations bind explicitly to 127.0.0.1.

All three NameNodes start as Standby. ZKFC0 elects the initial Active; all three
healthy controllers are then checked for election participation. With the
feature enabled, NN2 serves an aligned local metadata read while still
participating as an electable Standby. DC labels are client-routing inputs;
this fixture does not model DC placement of ZK/JN quorums or choose a primary DC.

Each of the five scenarios below has a baseline with readable Standby and
locality disabled, a zero logical deadline, and the standard configured HA
client provider. Feature-enabled cases use ObserverReadProxyProvider, explicit
Standby capability, a 10 second read budget and dc2-local NN2 preference.
Existing state-context support stays enabled in both configurations.

| Scenario | Feature-enabled case | Baseline |
| --- | --- | --- |
| Two automatic failovers with shared-client reads | `testAllThreeElectableWithConcurrentReadsAcrossTwoAutomaticFailovers` | `testConcurrentAutomaticFailoverBaseline` |
| Unreachable old NN and denied external fencing | `testRejectedFencingBlocksPromotionReadsAndWritesUntilRecovery` | `testRejectedFencingBaseline` |
| Live old NN after its controller stops | `testGracefulFencingWhenOnlyControllerStops` | `testGracefulFencingBaseline` |
| Forced Active session expiry | `testExpiredActiveSessionForcesOtherCandidateAndRejoins` | `testExpiredSessionBaseline` |
| Coordinator outage and recovery | `testCoordinatorOutageKeepsWriterButBlocksReplacementUntilRecovery` | `testCoordinatorOutageBaseline` |

Two automatic successors
-------------------------

Four callers continuously read through one shared filesystem client while the
initial Active NN0 is shut down. The next Active is selected by the actual
ZKFC election, not a test call to transitionToActive. A new namespace directory
is written and verified on that successor.

NN0 is restarted and checked to remain Standby. Its controller is deliberately
withdrawn so that the remaining third NameNode wins the second failover
deterministically when the first successor is stopped. The third node accepts
another directory write; every reader subsequently sees both new directories.
The recovered NN0 rejects a direct namespace write while Standby.

Thus every NameNode is observed Active through ZKFC over the sequence, while
NN2 was initially a readable election participant. Withdrawing a candidate is
fixture control, not an implemented primary-DC preference or proof that a
particular DC always wins. Only stable checkpoints check one live Active; a
sequence of sampled role values is not a continuous proof of no split brain.

Denied external fencing
------------------------

The test fencing method records its target and returns a controllable decision.
After NN0 is stopped, graceful HA fencing cannot reach it, so the configured
method is invoked. While it returns false, remaining nodes must not promote.
A fresh bounded client cannot write a directory or successfully read known
namespace metadata. Failed reads and non-Active roles are checked repeatedly
for at least 3 seconds, longer than the enabled case's 500 ms logical budget.
Read failures may be earlier HA/connection errors, not necessarily timeout.

Once fencing is allowed, an actual election succeeds. Known namespace is
readable, the denied directory is absent, and a new write is verified on the
successor. The test method does not kill processes, SSH to hosts, isolate a
network or prove that a returned true is a valid physical fence. The old NN
was already stopped. This checks that readable Standby does not bypass the
existing fencing decision and that failure/recovery behavior stays consistent
with the feature-off baseline.

Graceful fencing of a live NameNode
-----------------------------------

Only ZKFC0's test thread is interrupted and joined; NN0 itself is neither
stopped nor restarted. Four shared-client readers run across this controller
shutdown. The external test fence method is configured to reject operations.

A successor must be elected, the exact same old NameNode instance must be
Standby, and it must reject writes. A directory is then written on the new
Active and observed by the readers. The external fence method must not have
been invoked: acknowledged graceful demotion through the normal HA protocol
is sufficient, so its unavailable external fallback is irrelevant.

This is a cooperative controller shutdown with normal election cleanup. It is
not kill -9, forced session expiration, an old writer isolated from only some
peers, or a live node that refuses graceful demotion. Forced expiry and total coordinator outage are covered in the subsequent
[session/quorum tests](StandbyReadQuorumBoundaries.html). Real STONITH/SSH
fencing, real process-level recovery and prolonged/asymmetric partitions
still require additional qualification. A later
[local fatal/restart matrix](StandbyReadNameNodeJournalFailure.html) covers the
intercepted NameNode exit boundary in sync/async edit-log modes.

Running and interpreting the tests
----------------------------------

Run from a compatible source checkout with JDK17 and the reactor dependencies:

```sh
mvn -B -ntp -pl hadoop-hdfs-project/hadoop-hdfs -am test \
  -Dtest=TestReadableStandbyZKFailover \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false \
  -Dmaven.test.failure.ignore=false
```

Read Surefire reports as well as the Maven result. The fencing switch and
recorded attempts are fixture-global; run these methods sequentially. There
is no production fencing configuration or new production code in this stage.
The test config uses a 2 second health-monitor RPC timeout, 5 second graceful
fence timeout and short health/retry intervals for local qualification. These
are not recommended production timings or measured WAN RTO values.

Earlier Kerberos, callback/capacity and manual HA tests remain separate evidence.
These tests are simple-auth metadata checks; passing them does not certify
Kerberos during automatic election, DataNode placement/RF, KMS/Ranger, block
availability, autonomous stale reads or asynchronous remote replication.

Subsequent [session and quorum boundary tests](StandbyReadQuorumBoundaries.html)
add forced expiry, coordinator restart, direct QJM majority loss/recovery and
journal epoch fencing. Their component and fault scopes are documented separately.

The [separate-JVM recovery fixture](StandbyReadProcessRecovery.html) additionally
checks actual required-journal fatal process exit and automatic ZKFC takeover
after journal restoration. Process restart is performed explicitly by the test
harness; distributed fencing and production process supervision remain open.
