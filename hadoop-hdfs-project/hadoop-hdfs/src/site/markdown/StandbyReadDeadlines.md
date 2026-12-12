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

Experimental logical read deadlines
===================================

This extends [coordinated Standby reads](StandbyReadReplicas.html).
It is a client-side prototype, disabled by default, not a production SLA or a
server-side cancellation protocol. Native/library and full deployment
qualification are still required before rollout.

Configuration and scope
-----------------------

| Setting | Default | Scope |
| --- | --- | --- |
| `dfs.client.failover.standby.reads.timeout` | `0ms` (off) | ObserverReadProxyProvider logical ReadOnly RPC deadline |
| `dfs.client.failover.standby.reads.timeout.NAMESERVICE` | global value | Per-nameservice override |

A positive duration requires `dfs.client.failover.standby.reads.enabled=true`
for that nameservice. Values below zero or above 2147483647 ms are rejected.
Zero keeps the original caller-thread execution path. No server restart is
needed for this client setting; existing filesystem/proxy instances retain
their original configuration. Create a new client to change it.

The budget applies to one annotated ClientProtocol ReadOnly invocation, except
an explicit standalone `msync`. The required internal `msync` of a budgeted
read is included in its parent's budget. Namespace writes, token lifecycle
writes, DataNode transfers, NameNode startup/proxy construction and the entire
multi-RPC FileSystem operation are outside this setting. Async IPC mode is
explicitly rejected when starting a budgeted logical invocation.

Example (nameservice `ns1`, 3 second client budget):

```xml
<property>
  <name>dfs.client.failover.standby.reads.enabled.ns1</name>
  <value>true</value>
</property>
<property>
  <name>dfs.client.failover.standby.reads.timeout.ns1</name>
  <value>3s</value>
</property>
```

The server's Standby catch-up timeout should leave time for another candidate
and Active fallback. A catch-up timeout greater than the whole read budget can
cause the caller to time out before fallback. Operators must choose a budget
that also permits their actual Kerberos, connect and WAN latencies. The client
does not shorten shared ConnectionId settings or silently weaken consistency.

Lifecycle and retry semantics
-----------------------------

The outer RetryInvocationHandler obtains the provider's optional timeout and
creates one monotonic deadline for the logical call. All retry attempts,
backoff, Active msync, HA probes and physical RPCs inherit it. Failover does
not restart the budget. The new FailoverProxyProvider hook defaults to zero,
so unrelated providers keep their prior behavior.

A bounded worker executes that synchronous retry loop under the caller's UGI,
CallerContext and authorization header. Probe tasks explicitly inherit the
same context. Thread locals are restored; worker call IDs, retry counts and
external-call handler references are cleared after use. The deadline does not
turn a token-only user into the login user.

The original caller waits only for the remaining budget. Expiry returns
SocketTimeoutException. Caller interruption preserves the interrupted flag and
returns InterruptedIOException. Expiry is not another retryable attempt: the
retry loop checks the same deadline before attempts and during backoff. It
must not bypass required msync or fall back to stale data.

Each deadline-scoped IPC registers cancellation of its own pending call. On
expiry that call is removed from its connection's pending map and its future
is failed. The connection and unrelated pending calls remain open. Late
success/error frames whose pending call was removed are consumed without
updating that call's alignment or delivering its response to another request.
A response already claimed by the receiver concurrently with cancellation can
still advance the client's monotonic state; it does not extend the caller's budget. Request send paths
check cancellation before dispatching further work.

This is more than cancelling the outer Future: the pending IPC and retry
lifecycle participate in cancellation. No per-request mutation of the shared
connection's socket timeout is used, and no new wire field is required.

Resource bounds and residual work
---------------------------------

The prototype has a JVM-wide pool of at most **64 daemon workers**, no task
queue, and a 60 second idle worker lifetime. Saturation fails fast with
IOException (`Logical RPC deadline worker capacity exhausted`). This is an
explicit capacity limit, not a throughput claim; concurrency and performance
must be qualified before enabling it for a workload. Probe executors retain
their existing independent bounds.

The caller returning on time does not mean every underlying operation stopped:

* A shared socket/connection/SASL setup may be blocked in non-interruptible
  code or a shared monitor. It is deliberately not interrupted on deadline,
  because doing so can close the connection for another caller. It finishes
  under existing transport policies; cancelled calls do not dispatch a new RPC
  after that setup completes. Repeated stalled setup can occupy all 64 workers.
* An already transmitted server request is not remotely cancelled. A queued
  Standby call remains subject to the existing server catch-up timeout and
  handler scheduling. Server execution, including an Active-side atime update,
  can finish after the caller timed out.
* Client-side socket writes already in progress are not aborted by closing the
  connection. A blocked shared sender remains subject to transport behavior.
* JVM pauses and OS scheduling prevent a hard real-time wall-clock guarantee.

These boundaries still require workload and partition qualification. Basic
read-only JMX diagnostics and controlled saturation/cancellation checks are
implemented below. Configurable capacity, exhaustive cancellation stress, RBF
and async integration, actual WAN/KDC faults and native I/O remain unqualified. To disable this prototype, set the timeout to zero and
recreate the client. Deploy common, HDFS client and server as a compatible
build; do not replace isolated JARs in a different Hadoop version.

Validation
-----------

Common tests exercise retry/backoff budget retention, nested budgets, identity
and request-context propagation, registration cleanup and async rejection.
Real IPC tests keep a server handler blocked past expiry, perform a concurrent
request on the same TCP connection, then consume a late success or error and
verify that the socket was not recreated. A deliberately stalled socket factory
checks that the caller times out during connection setup, that the connector
is not interrupted, and that the expired RPC is never sent after setup resumes.
Mock routing tests include blocked
mandatory msync and an HA probe whose independent timeout is disabled.

MiniQJMHACluster checks both a logical timeout shorter than the server catch-up
wait and a fallback that completes within budget. Existing readable Standby
and secure MiniKDC suites run with a positive 10 second budget; default-off
Observer and retry regressions remain separate checks. These fixtures do not
constitute production security, performance or multi-DC certification.

Read-only client diagnostics
----------------------------

On the first positive logical deadline (or explicit diagnostic access), the
client JVM registers `Hadoop:service=IPC,name=RpcCallDeadlines` with its local
platform MBean server. Registration does not open a network listener. Where
the application already exposes JMX or a JMX servlet, the bean can be collected
through that existing facility. No JMX remote port or exporter is enabled by
this patch. This is a client-JVM aggregate, not a cluster-wide NameNode metric.

| Attribute | Meaning |
| --- | --- |
| `MaxWorkers` | Fixed maximum deadline worker count, currently 64 |
| `ActiveWorkers` | Approximate number of workers still executing |
| `PoolSize` | Current worker threads, including idle reusable threads |
| `OutstandingCalls` | Root logical invocations not yet in final cleanup |
| `Timeouts` | Root logical deadlines exhausted; excludes earlier transport timeouts |
| `CapacityRejections` | Submissions rejected because all workers are occupied |
| `CallerInterruptions` | Root callers leaving through the interrupted-wait path |
| `CancelledPendingRpcs` | Pending client RPC map entries actually removed on cancellation |
| `PendingCancellationRegistrations` | Live cancellation hooks, including probes |
| `CancellationCallbackFailures` | Runtime failures caught while cancelling hooks |

Counters are process-lifetime values, gauges are transient and multiple JMX
attribute reads are not an atomic snapshot. PoolSize can remain nonzero for
60 seconds after use. A sustained ActiveWorkers count with no OutstandingCalls
can indicate background setup that outlived cancelled callers; an increasing
CapacityRejections counter shows that this residual work or concurrency is
exhausting capacity. The attributes have no setters or reset operations.
Export rules, alerts and configurable worker capacity are separate work.

Cancellation hardening and HA coverage
--------------------------------------

One cancellation hook throwing RuntimeException is logged and counted, without
replacing the original result or preventing the other hooks from running.
Fatal VM errors are not swallowed. Async mode is also rejected for nested
budgeted invocations and physical IPC inside a deadline. Reusable workers clear
async mode/response thread locals in addition to call ID and retry context.

A controlled test occupies all 64 workers, interrupts all 64 waiting callers,
checks preserved caller interruption and zero outstanding calls, verifies that
an additional submission fails fast without growing the pool, then releases
the blocked workers and successfully invokes a new call. This is a bounded
resource/recovery test, not a throughput benchmark or exhaustive stress run.

MiniQJMHACluster also covers a queued local read while its Standby becomes
Active, followed by a write through the logical client. Four readers sharing
one client continue across a manual Active switch with an intentional 200 ms
no-Active interval; they subsequently observe namespace written by the new
Active. These scenarios do not exercise ZKFC election, real fencing, asymmetric
WAN partitions, prolonged network loss or every role/lock interleaving.

The later [automatic failover qualification](StandbyReadAutomaticFailover.html)
adds actual ZKFC election scenarios with feature-off baselines. It supplements
the manual-switch coverage above and retains separate fencing/partition limits.
