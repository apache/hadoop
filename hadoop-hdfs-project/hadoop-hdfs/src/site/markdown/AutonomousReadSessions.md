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

Bounded autonomous reads from an isolated Standby
================================================

Status and intended use
-----------------------

This is an experimental API under development, not a qualified deployment recipe.
It is separate from ordinary `FileSystem.open` and coordinated Standby reads.
Setting an autonomous flag does not silently reroute ordinary clients or turn one
RPC timeout into stale fallback. The server must establish isolation using its
node-owned active/JournalNode observation state and an unexpired quorum-confirmed
active proof. It never creates another namespace writer or bypasses QJM fencing.

The initial client is `AutonomousReadSessionClient` (`InterfaceAudience.Private`).
It connects to a resolved physical NameNode endpoint selected by its caller; it
does not yet automatically discover the client's datacenter or reconnect a file
stream to another NameNode. This distinction matters for applications using
logical nameservice failover or shared client pools.

Contract and deadlines
----------------------

Strict consistency remains the default. Both server and client explicitly accept
bounded stale authorization. Namespace permissions are checked with the native
permission checker at a confirmed transaction cut C, with captured native static
groups/configuration. Later permission changes and remote credential revocations
may remain unknown until connectivity returns. C is not a global version of KDC,
external directory or Ranger policy.

Session open, retries, file open, seek and repeated block requests do not refresh
the original proof or authorization age. The effective deadline is the minimum of
original proof/authorization bounds, credential expiry and requested/server session
caps. Clock rollback fails closed. Operators must bound clock skew; the configured
margin is additionally subtracted when translating remaining budget into a
DataNode permit expiry. Too little remaining budget refuses a new permit.

After expiry no new block grants or DataNode block operations are admitted. An
already started **single block operation** may finish. This is not permission to
open subsequent blocks or finish an entire file after expiry. Session close and
rejoin revoke new NN grants, but do not instantly revoke previously issued bearer
capabilities at DataNodes; those remain bounded by their original expiry. Hard
byte cutoff or immediate cross-DC revocation is not provided.

Every file stream preserves pool, NN boot, cookie, writer epoch, C, inode ID and
file length. A session reconnect/reopen cannot silently change an existing stream.
Client minimum TXID survives logical session reconnect; a request above C refuses.
Restart, role/lifecycle changes and changed isolation evidence invalidate the
server context. Returning journal quorum denies new stale grants while recovery
and strict synchronization are pending.

Initial support and explicit refusal
-----------------------------------

The initial profile supports direct Kerberos with protected RPC, native static
group/permission configuration, and closed, complete, replicated, unencrypted
regular files. Native permission checks apply before grants. Raw paths, snapshots,
EC, encryption zones, open/recovering files and unsupported external authorization
providers are refused. Dynamic groups, service-level authorization attestation,
Ranger, proxy/doAs and token-only delegation sessions require separate integration;
do not disable an existing security policy merely to fit this experimental profile.

A one-block request includes path, offset, minimum TXID and requested datacenter.
`dfs.block.placement.datacenter.rack-map` maps rack paths to datacenters, with the
existing nameservice override. Returned candidates are restricted to the requested
DC and retain their native order/storage pairing. Missing mapping or candidates
refuses. This is candidate selection, not a physical replica availability promise.
The DataNode checks exact block pool/ID/generation/length and a FINALIZED data/meta
pair atomically before capture. Native mutation/deletion can therefore cause a
safe refusal rather than an answer from another version.

The exclusive capability is signed over a bounded, versioned envelope. It is not
an ordinary READ token and cannot authenticate DataNode IPC. The new data operation
uses a fresh owned native SASL peer, mandatory checksums, and a captured data/meta
version. It does not use the ordinary peer cache, short circuit or READ fallback.
Only standard SASL/trust resolvers with protected QOP are supported initially.
Privacy-only must not downgrade to integrity. Privileged-port SASL bypass,
authentication-only QOP and the separate encrypted-data-transfer key path are
refused until supported and qualified; encrypted transfer must not silently fetch
a key from an unreachable active or fall back to plaintext.

Configuration and explicit API
------------------------------

NN opt-ins are `dfs.namenode.autonomous.reads.enabled`,
`dfs.namenode.autonomous.reads.static.security.enabled`,
`dfs.namenode.autonomous.reads.monitor.enabled`,
`dfs.namenode.autonomous.reads.monitor.allow-isolated`, and
`dfs.namenode.autonomous.reads.sessions.enabled`; their defaults are false.
The DN separately requires `dfs.datanode.autonomous.reads.enabled=true` and block
tokens. The client requires both `dfs.client.autonomous.reads.enabled=true` and
`dfs.client.autonomous.reads.allow.stale.authorization=true`. These switches alone
are insufficient without the supported security/topology/proof context. See
`hdfs-default.xml` for session quotas, original-age caps, monitor and tailer bounds.

Illustrative application-owned flow (already authenticated direct Kerberos UGI,
resolved physical endpoint and accepted finite bounds are prerequisites):

```java
try (AutonomousReadSessionClient session =
    AutonomousReadSessionClient.connect(conf, physicalNameNode, kerberosUser, 1000)) {
  session.open(applicationMinimumTxId, applicationEpochFloor);
  try (FSDataInputStream input = new FSDataInputStream(
      session.openFile("/data/closed-file", "dc2", 3000))) {
    // Sequential, seek and positioned reads preserve the same file/session/cut.
    consume(input);
  }
}
```

The caller owns the session; closing a stream closes its block reader, not the
logical client. Seeking closes the current block operation. Its replacement must
pass live admission. Positioned reads preserve the sequential position and do not
hide premature block EOF as an ordinary end of file. EOF from the confirmed cached
file length requires no new data operation. No automatic session renewal or
cross-cut resume is attempted after failure.

Qualification and remaining work
--------------------------------

Local Java MiniDFS/MiniKDC qualification covers real NN/JN isolation, protected
RPC, exact-version token issuance, native POSIX allow/deny, requested-DC candidates,
empty/EOF/unsupported-UC/minimum controls, non-renewing TTL, native SASL bytes,
multiple blocks, seek/positioned reads, expiry between block operations, session
replacement refusal, privacy-only mismatch and journal-quorum rejoin. An affected
ordinary Kerberos file-read/permission control is retained separately. These tests
do not establish production readiness, WAN performance, arbitrary clock bounds,
mixed binaries or the unsupported authorization/file integrations listed above.

Automatic FileSystem routing, broader authorization/file integrations, observability,
load/physical failure qualification and test-cluster installation remain release
work. Async local ACK and remote block delivery are separate, still unimplemented;
autonomous reads do not create missing remote copies or strengthen remote durability.
