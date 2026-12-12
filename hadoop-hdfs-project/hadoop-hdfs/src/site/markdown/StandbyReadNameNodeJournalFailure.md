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

NameNode fatal journal failure and restart
=========================================

This extends the [QJM boundary tests](StandbyReadQuorumBoundaries.html) to a
real NameNode RPC/write path. It is a local MiniCluster qualification, not an
OS process crash, physical host fence or production multi-DC certification.

Matrix and fixture
-------------------

`TestReadableStandbyNameNodeJournalFailure` runs four combinations:

| Readable Standby | Edit-log mode |
| --- | --- |
| enabled | async (the upstream default) |
| disabled baseline | async |
| enabled | sync |
| disabled baseline | sync |

Async here means the existing NameNode edit-log implementation. It is not the
planned asynchronous remote DataNode block-delivery feature.

The fixture has three NameNodes, three JournalNodes with QJM-only required
edits, and zero DataNodes. Existing state context is enabled in both modes.
The enabled client uses a 3 second logical read budget and dc2-local NN2;
the baseline uses the ordinary configured HA provider with deadline zero.
There is no ZKFC in this fixture; recovery role changes are manual. Election
behavior is covered by the separate automatic-failover suite.

Fault and observed fatal-exit boundary
--------------------------------------

NN0 first commits a directory with all journals available. An aligned read
is checked on local NN2 when the feature is enabled. Replica tailer threads
are controlled explicitly to make later state progression deterministic.

JN0 is stopped. A second directory is successfully acknowledged by the real
NameNode using the remaining two journals, with no termination marker.
JN1 is then stopped. The next mkdir RPC must return a RemoteException naming
ExitException, not a successful boolean. The test independently checks that
ExitUtil recorded status 1 and a journal-related fatal message.

No journal method, NameNode write method or exception is mocked. MiniDFSCluster
blocks System.exit so that one NameNode's exit cannot kill the test JVM and
its other components. The normal required-journal failure path still runs,
including async RPC error notification in async mode.

Because the intercepted JVM is still alive, the fixture must not treat the
poisoned NameNode as a surviving service. After the failure response it uses
the existing NameNodeAdapter.abortEditLogs test utility, avoids appending an
artificial END transaction, and explicitly disposes NN0. It then checks that
a logical read fails without an Active even though a replica holds known
metadata. The termination marker is reset only after this expected exit was
validated and the old NN was stopped.

Recovery and acknowledged prefix
---------------------------------

Both stopped journals are restarted and NN1 is promoted with the normal HA
transition. All directories that had successful acknowledgements, including
the write made with only two journals, must be present. NN1 accepts another
write and the logical reader observes it after tailing.

The failed write is an unknown outcome: recovery may retain it or omit it.
The test records its presence on NN1 rather than asserting absence. NN0 is
then instantiated again from storage, checked to be a different object and
initially Standby, and promoted after NN1 demotion. It must contain both
acknowledged directories and NN1's subsequent write, agree on the recovered
unknown outcome, and accept its own new write. The logical client must see
that final write; healthy recovery must not record another fatal exit.

Cleanup is crash-style log abort and service shutdown on owned test objects.
It does not demonstrate kill -9, kernel crash, fsync durability on real disks,
automatic process supervision/restart or a distributed fencing agent.

Running and remaining qualification
------------------------------------

```sh
mvn -B -ntp -pl hadoop-hdfs-project/hadoop-hdfs -am test \
  '-Dtest=TestReadableStandbyNameNodeJournalFailure,TestReadableStandbyZKFailover,TestReadableStandbyJournalQuorum' \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false \
  -Dmaven.test.failure.ignore=false
```

Check Surefire XML, not only Maven's exit status. The fixture intentionally
disables MiniDFSCluster's generic unexpected-exit-at-shutdown checker and
instead asserts the expected failure explicitly. ExitUtil state is cleared
between parameterized cases. No real cluster is contacted.

This checks metadata and required-journal behavior in controlled local faults.
Kerberos during the fatal failure, arbitrary concurrent write/read/exit races,
old-writer network asymmetry, disks, RF and DataNode ACKs,
regional quorum placement and latency/load qualification remain separate work.
No primary-DC preference, autonomous reading or remote block pipeline change
is implemented by these tests.

A subsequent [separate-JVM qualification](StandbyReadProcessRecovery.html)
checks actual fatal process exit, automatic ZKFC takeover after journal
restoration and explicit harness restart. It does not replace the remaining
production qualification.
