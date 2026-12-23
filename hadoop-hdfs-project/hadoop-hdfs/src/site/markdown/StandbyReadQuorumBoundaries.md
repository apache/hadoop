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

Session expiry and quorum boundaries for readable Standby
=========================================================

This supplements [automatic failover qualification](StandbyReadAutomaticFailover.html).
The tests exercise different failure boundaries separately. They do not add
new production behavior or relax any ZooKeeper/JournalNode quorum rule.

Three distinct boundaries
--------------------------

| Fault | What these tests check | What they do not imply |
| --- | --- | --- |
| Active elector's session expires | Another NN takes over, the live old NN is gracefully demoted, old controller rejoins with a different session | Physical host fencing or an asymmetric network partition |
| All configured ZooKeeper endpoints unavailable | Existing healthy Active can write via healthy journals; after its loss no replacement is elected until coordination recovers | Resilience of a real multi-server ZooKeeper ensemble |
| JournalNode majority unavailable | A QJM stream cannot acknowledge new edits or select a durable tail from one of three journals | That all already-applied metadata reads must immediately stop |

These are namespace metadata tests. DataNode byte reads, RF, remote placement,
ACK/hsync durability and asynchronous block delivery remain separate concerns.

Forced elector session expiry
------------------------------

The embedded ZooKeeper server closes the current Active controller's session.
The old controller's session reestablishment is temporarily paused using the
existing ActiveStandbyElector test hook, exposed through ZKFCTestUtil. This
makes a different candidate win deterministically. No controller or NameNode
is stopped and no manual transitionToActive is issued.

The old NN remains the same live instance, acknowledges graceful demotion,
rejects writes while Standby, and a successor accepts a namespace write. The
external test fence method is configured to reject actions and must not be
invoked. After releasing the pause, the old controller gets a positive session
ID different from the expired one, rejoins election and remains Standby while
the successor stays Active. Known and new namespace are readable afterwards.

The pause is test scheduling control, not a production reconnect policy. Its
handle must be closed on the same test thread, including failure cleanup.
This scenario and its feature-off baseline use the existing three-NN/QJM
fixture; it is not an OS process crash or delayed WAN reconnection workload.

Complete coordinator outage and recovery
----------------------------------------

The sole embedded ZooKeeper endpoint is shut down. The existing Active and
all three JournalNodes remain available. A new directory write succeeds and
is verified on the existing Active, as does a strict read. ZooKeeper is not
in the per-edit commit path: losing it alone is not an unconditional command
to stop a healthy existing writer.

The Active NN is then stopped while ZooKeeper remains unavailable. A fresh
bounded client cannot write, and repeated strict reads fail for at least
three seconds while remaining nodes are not Active. This must not silently
become autonomous stale reading.

ZooKeeper is restarted on the same loopback port and persisted database.
An actual election chooses a successor. Namespace committed both before and
during the coordinator outage survives; the denied write is absent and a new
write succeeds. The scenario is repeated with the feature off.

This is total endpoint outage of one embedded server. It does not implement
or qualify loss of a majority in a geographically distributed ZooKeeper
ensemble, mixed reachability of peers, DNS faults or prolonged partition.

Real journal majority and epoch fencing
---------------------------------------

`TestReadableStandbyJournalQuorum` operates directly on real QJM clients and
three JournalNode servers. It deliberately does not run a NameNode or suppress
NameNode fatal-exit behavior, because FSEditLog can terminate a NameNode after
journal sync/recovery failure. The subsequent [NameNode fatal/restart tests](StandbyReadNameNodeJournalFailure.html)
cover the actual NN write/exit boundary with a protected test JVM. Real process
termination and distributed fault qualification remain separate requirements.

The majority/recovery case stops one JN and successfully flushes edit 1 to the
remaining two. It then stops another JN: flushing edit 2 fails, as does a
durable-only input-stream selection. After restarting the journals, a new
writer recovers a prefix containing acknowledged edit 1 and successfully
appends/finalizes another edit. The resulting stream contents are verified.

The failed acknowledgement of edit 2 does not establish that edit 2 is absent:
it can have reached a surviving journal and may be retained during recovery.
The test accepts either valid recovered prefix, but never loss of acknowledged
edit 1. Consumers must handle unknown outcomes rather than infer absence from
an IO error or timeout.

The epoch case keeps the old QJM writer alive, recovers a new writer with a
higher epoch, commits through the new writer, and verifies that the old writer's
next flush fails while the new journal contents remain readable. This is actual
journal-protocol epoch fencing, distinct from SSH/STONITH host fencing and
from the test-only controlled FenceMethod in the election fixture.

Durable tailing and strict reads
--------------------------------

In this source revision EditLogTailer selects streams with onlyDurableTxns=true.
For in-progress RPC reads QJM requires a majority response and bounds the
returned tail by the durable prefix. The standalone majority test checks that
a single surviving journal does not become a source for new durable edits.

The msync handler itself checks the Active role; it does not independently
constitute a journal commit certificate or contact ZooKeeper per request.
Required state alignment, durable tail selection and standard NameNode write
failure handling remain distinct parts of the contract. The tests do not
promise that all reads stop as soon as journals become unavailable: a replica
can already hold applied metadata, and an existing Active can still be
reachable. Disconnected stale reads remain disabled in the prototype.

Running
--------

From the compatible reactor with JDK17:

```sh
mvn -B -ntp -pl hadoop-hdfs-project/hadoop-hdfs -am test \
  '-Dtest=TestReadableStandbyZKFailover,TestReadableStandbyJournalQuorum' \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false \
  -Dmaven.test.failure.ignore=false
```

The first suite now contains five fault scenarios with feature-on/off pairs;
the second contains two QJM boundary tests, without a replica feature toggle.
Check Surefire reports, not just Maven's exit status. Existing production
sources, primary-DC election policy, autonomous reads and block pipeline are
unchanged by these test additions.

The later [NameNode journal-failure matrix](StandbyReadNameNodeJournalFailure.html)
extends these direct-QJM tests to real namespace ACKs, captured fatal exit,
manual recovery and re-instantiation in sync/async edit-log modes.
