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

Abrupt loss of the Active NameNode process
=========================================

This extends [separate-JVM journal failure and recovery](StandbyReadProcessRecovery.html)
with a process killed externally while all three JournalNodes remain healthy.
It uses four `testAbrupt*Process*` cases in `TestReadableStandbyZKFailover`:
readable Standby enabled/disabled crossed with existing async/sync edit logging.

Fault boundary
---------------

NN0 is an actual child JVM. Five mkdir operations receive successful ACKs
and are read back through the logical client before the fault. With readable
Standbys enabled, the last read is asserted to reach dc2-local NN2. The fixture
then calls `destroyForcibly()` on its own tracked child Process, waits for its
exit and verifies a nonzero exit code. It does not invoke NameNode.stop or a
manual HA transition. On the Unix local test host this is an abrupt process
kill; the test uses the Java Process API rather than requiring a portable
numeric signal exit status. PID and observed exit code are recorded in
`target/readable-standby-process/<method>/abrupt-exit.properties`.

The fixture does not stop JournalNodes, ZooKeeper or the old NN's ZKFC. The
existing health monitor must detect NN0's loss. Its local test fencing method
is temporarily denied so the no-Active interval can be checked deterministically.
After an actual failed fencing attempt, neither other NameNode may be Active.

Already-applied metadata is not permission for autonomous reads
--------------------------------------------------------------

A fresh logical client, with bounded retries and a 500 ms read budget when
the feature is enabled, requests an acknowledged directory already present
on NN2. The request must fail without an Active; it must not silently return
cached replica metadata. A write during the same gap must also fail. The
feature-off baseline uses the normal configured HA provider and deadline zero.
The test rechecks that both remaining NameNodes are not Active while fencing
is denied. This is a controlled no-Active checkpoint, not a measured WAN SLA.

Takeover and restart
----------------------

The fence is then allowed only for the exact tracked NN0 address and only
when its original child process is dead. ZKFC automatically promotes another
NameNode using the continuously available journal majority. All five ACKed
directories must survive; the denied write must be absent. The successor must
accept a new write and the logical reader must observe it.

The test harness explicitly launches a new NN0 JVM on the same formatted
storage and address. It checks a different PID, Standby state and rejoining
the ZKFC election while the successor remains Active. All acknowledged paths
and the successor's write remain readable. The parent test JVM must not have
recorded a fatal ExitUtil termination. Cleanup stops every owned process.

Limits
------

This proves local process-loss behavior with healthy local journals and one
embedded ZooKeeper. It does not simulate host power loss, loss of the host's
DataNodes or disk cache, a partitioned live old Active, distributed ZooKeeper
majority loss, actual datacenter fencing, Kerberos failure or WAN latency.
There are zero DataNodes; only namespace metadata ACKs are covered.

Process restart is explicit fixture orchestration. A production supervisor's
automatic restart policy is not implemented or validated by this test. The
fixture's local dead-process fence must not be used as a distributed fencing
implementation. No primary-DC preference, autonomous read mode or asynchronous
remote block pipeline is added here.

Run with the existing HA Maven reactor command selecting
`-Dtest=TestReadableStandbyZKFailover` and
`-Dmaven.test.failure.ignore=false`; inspect Surefire XML for actual results.
