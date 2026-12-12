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

Authority contract for strict multi-DC reads and movement
==========================================================

Status: current qualification contract and open design boundaries, 2026-11-02.
This is not a new authority/lease protocol or production qualification.

Decision for the present implementation
-----------------------------------------

Strict service requires correctly configured native QJM/ZKFC HA plus confirmed
withdrawal of old authority through graceful demotion or effective fencing.
Primary-site preference, readable standby selection, state IDs, msync and movement
authorization deadlines do not replace those prerequisites. This preserves the
native single-writer recovery/election design rather than inventing a lease from
a local ACTIVE role or an operator-provided fencing-confirmed flag.

The current code accepts native HA configuration; it does not prove that an
arbitrary fencing script told the truth. A no-op/false-success fencer can therefore
produce the native stale-service behavior. Such a setup is not qualified for the
strict consistency claim. Enabling a feature is not evidence that the deployment's
fence neutralizes every old client-facing interface or a restarted supervisor.
The release/test runbook must demonstrate that behavior before installation.
Feature-off operation retains native behavior and its existing configuration risks.

Local role and synchronization boundary
-----------------------------------------

In the pinned source, NameNodeRpcServer.msync checks local WRITE eligibility.
It is not a round trip proving a current quorum epoch or a leadership lease.
The movement callback also requires local active eligibility but does not create
a new external authority proof. QJM exclusive writer epochs protect commits;
they do not independently terminate every old read-only service.

Controlled negative tests retain a live old NN behind a cut ZKFC health/demotion
RPC path while client and journal paths stay reachable. If a fencer falsely
reports success, a replacement can become active and create new metadata while
old existing and fresh direct clients still receive old metadata after msync.
The tests deliberately issue no old-NN write after promotion: journal fatal
shutdown must not hide this read-only interval. They do not demonstrate two
successful journal writers or metadata corruption.

With a truthful exact-child process fence, candidate promotion is blocked while
fencing fails. The existing writer may still acknowledge edits while its journal
majority is intact and no replacement has taken authority. After the test fence
confirms old-process death, automatic promotion recovers those acknowledged edits.
That is the supported authority path being exercised by these local fixtures.

Remaining boundaries
-----------------------

A deployment that requires strict service without a demonstrably effective fence
needs a separately designed authority/read barrier. Costs, quorum interaction,
linearization points, role transitions and failure assumptions must be justified
before changing protocol or adding journal operations to every read. The current
prototype does not implement such a protocol. Fresh clients with state ID zero
and cached sessions must both be covered by the final partition matrix.

A movement granted before a role change can remain in flight. Such work is not
automatically unsafe, and a deadline does not revoke it. LP-10 must verify current
block identity, saved placement and deletion safety across old-term queued work;
any required cancellation/epoch-bound revalidation remains a design task. Do not
claim that process fencing cancels work already running on a DataNode.

Optional autonomous reads are still unimplemented. They will require explicit
server and consumer opt-in, a separate stale-data/ACL/token contract and visible
applied boundary. They never create a second writer or bypass quorum/fencing.
Async ACK/remote delivery remains separate and unimplemented as well.

The local fixtures use process fencing, loopback proxy disconnects and namespace
ACK paths. They are not physical WAN, independent management-network, SSH/BMC,
secure movement, load or file-byte recovery qualification. The full
[LP-01 through LP-13 plan](DatacenterLiveActivePartition.html) remains open.

ZooKeeper-path isolation distinction
--------------------------------------

A live process need not be killed in every partition scenario. New local tests
cut ZKFC0's ZooKeeper path while preserving service RPC and JNs: native coordinated
graceful demotion withdraws old authority and avoids the hard fence. If the service
RPC path is also cut, the independently controlled exact-process fence is needed.
These local access-loss cases preserve the same authority contract and do not
establish a new lease, a ZK-majority-loss guarantee or journal-partition coverage.

Journal-path isolation distinction
------------------------------------

New local cases confirm native writer authority separately from read-only JVM
liveness: an old NN with only one of three JN RPC paths can still answer local
role/msync/metadata calls before a write exposes the required-journal failure.
A real failed write then terminates that child; no acknowledged minority-only
write is claimed. Other NNs can still recover and commit through their direct
paths to the same healthy journals. Combined ZK/control/JN cuts test the live
read-only interval without triggering that old write, keeping effective fencing
a distinct prerequisite. This remains local namespace-level evidence, not a new
read lease, physical partition qualification or asynchronous block ACK protocol.
