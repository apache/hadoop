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

NameNode process death and automatic takeover
=============================================

This local qualification extends the intercepted-exit
[NameNode journal failure tests](StandbyReadNameNodeJournalFailure.html).
It is implemented in the four `testFatalJournal*Process*` methods in
`TestReadableStandbyZKFailover`.

Process boundary
----------------

Three JournalNodes, two NameNodes, three ZKFCs and one embedded ZooKeeper
run in the test JVM. NN0 runs in a separate JVM on the same host, using its
own existing formatted storage and the same configured loopback RPC address.
The helper entry point calls `NameNode.createNameNode` and `join`; it never
constructs a MiniDFSCluster or disables System.exit in the child.
Only Java module-access options are inherited from the parent JVM. The child
has a bounded heap and writes logs into `target/readable-standby-process`.
All processes are owned by the fixture and stopped during cleanup.

The matrix is readable Standby on/off crossed with the standard async/sync
NameNode edit log. No asynchronous remote DataNode block delivery is involved;
there are no DataNodes and no actual datacenter network links in this fixture.

Fault and recovery sequence
----------------------------

1. ZKFC elects NN0 Active. A real mkdir is acknowledged with all three JNs,
   and the logical reader sees it. With the feature enabled, the read is
   asserted to reach dc2-local NN2.
2. Stop JN0. Another mkdir receives a successful ACK from NN0 with 2/3 JNs.
3. Deny external fencing, then stop JN1. The next physical-address mkdir
   fails. The parent waits for the actual child process to exit and asserts
   exit status 1 and the required-journal sync failure message in its log.
4. The two remaining NameNodes must not be Active while fencing is denied.
   Restore both JNs, then permit the local fence only when the tracked old
   process is already dead and the requested target is its exact RPC address.
   No host-fencing command or unconditional success is used for this case.
5. ZKFC automatically promotes another NN. The test does not call a manual
   Active transition. All acknowledged directories survive and a new write
   and logical read succeed. A failed ACK remains an unknown write outcome.
6. The test harness explicitly launches a fresh NN0 process on the same storage
   and checks a different PID, Standby state and rejoining the ZKFC election.
   The successor remains Active and logical reads still work.

The test does not assert that a deployment supervisor automatically restarts
the process: restart is an explicit fixture action. Automatic takeover is
provided by real ZKFCs. This local process-aware fence is not an implementation
of physical datacenter fencing and proves nothing about a partitioned remote
host's liveness. Journal availability is restored before promotion is allowed;
the test does not qualify contenders repeatedly attempting promotion without
a journal majority.

Limits and invocation
----------------------

Use the same Maven reactor command as in the other HA tests, selecting
`-Dtest=TestReadableStandbyZKFailover` and
`-Dmaven.test.failure.ignore=false`. Check the actual Surefire XML results.

This covers real process exit through the required-journal fatal path. It
does not cover kill -9, kernel/host loss, asynchronous WAN partitions,
distributed ZooKeeper majority loss, real storage fsync guarantees, DataNode
ACKs, Kerberos during process failure, a process supervisor or production
fencing. The feature remains experimental and disabled by default.

The [abrupt process-loss fixture](StandbyReadAbruptProcessLoss.html) separately
checks an externally killed child JVM with healthy journals, strict-read
rejection during a controlled no-Active interval and automatic takeover.
Host/kernel loss and production supervision remain outside both fixtures.
