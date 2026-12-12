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

Coordinated Standby read operation audit
=======================================

Experimental implementation, based on Hadoop commit
`e66f40daf3cc4ebbb5164cec1ce54b71eddec8a4`. See
[Standby read replicas](StandbyReadReplicas.html) for configuration and limits.
An eligible entry below is not a claim of complete qualification.

Eligibility and role checks
---------------------------

`StandbyReadPolicy` requires an explicit operation-name entry and
`@ReadOnly(isCoordinated = true)` without `activeOnly`. New RPC operation names
are excluded until reviewed. Protocol overloads and annotation changes also
require policy review. The client applies this policy to advertised Standby
candidates. Ordinary Observer selection is unchanged: in a mixed cluster an
excluded Standby operation can still reach an Observer under its existing policy.

The server retains the existing annotated coordinated-method set, preserving
Observer alignment. With the feature enabled, NameNode's HA context checks the
explicit policy at the READ permission gate in its current Standby role. It
requires both a coordinated ClientProtocol call and the operation name parsed
from the protobuf request header. The operation name is separate from the
mutable detailed-metrics name. An excluded method cannot obtain the new READ
permission merely by sending a state ID, including across a role transition.
Existing UNCHECKED or role-independent endpoints retain their original checks,
notably HA probes, topology queries and the data-transfer key endpoint. This
policy is not a replacement for ClientProtocol authorization.

Eligible calls still pass alignment, the coordinated RPC-context READ gate,
normal permissions and method-specific checks. Direct Java/HTTP calls do not
acquire the new READ permission. TXID alignment does not synchronize node-local
configuration, block reports or external KMS/Ranger state.

An overdue atime update converts a block-location read into a write. The new
Standby path sends `ObserverRetryOnActiveException`; the client skips remaining
replicas and retries on Active. No WRITE permission is granted on Standby and
atime updates are not silently dropped. Some opens must therefore use Active.

Writer journal APIs require an active writer FSEditLog; an applied namespace
TXID does not supply that writer state. They are excluded. Under-construction
status can be read from replicated inode state; lease renewal, recovery and
file completion remain Active operations. A replica's block-location view
can lag separately, so the no-block-location fallback remains necessary.

Annotated ClientProtocol inventory
---------------------------------

All 46 ReadOnly signatures (45 operation names, including two listOpenFiles
overloads) are listed below. Thirty operation names are eligible candidates.
Methods without ReadOnly do not become replica reads.

| Signature | ReadOnly attributes | New Standby policy |
| --- | --- | --- |
| `LocatedBlocks getBlockLocations(String src, long offset, long length)` | `atimeAffected = true, isCoordinated = true` | Candidate; Active retry if atime update needed |
| `FsServerDefaults getServerDefaults()` | `isCoordinated = true` | Coordinated candidate |
| `BlockStoragePolicy[] getStoragePolicies()` | `isCoordinated = true` | Coordinated candidate |
| `BlockStoragePolicy getStoragePolicy(String path)` | `isCoordinated = true` | Coordinated candidate |
| `DirectoryListing getListing(String src, byte[] startAfter, boolean needLocation)` | `isCoordinated = true` | Coordinated candidate |
| `BatchedDirectoryListing getBatchedListing( String[] srcs, byte[] startAfter, boolean needLocation)` | `isCoordinated = true` | Coordinated candidate |
| `SnapshottableDirectoryStatus[] getSnapshottableDirListing()` | `isCoordinated = true` | Coordinated candidate |
| `SnapshotStatus[] getSnapshotListing(String snapshotRoot)` | `isCoordinated = true` | Coordinated candidate |
| `long[] getStats()` | `defaults` | Uncoordinated; no new Standby read permission |
| `ReplicatedBlockStats getReplicatedBlockStats()` | `defaults` | Uncoordinated; no new Standby read permission |
| `ECBlockGroupStats getECBlockGroupStats()` | `defaults` | Uncoordinated; no new Standby read permission |
| `DatanodeInfo[] getDatanodeReport(HdfsConstants.DatanodeReportType type)` | `defaults` | Uncoordinated; no new Standby read permission |
| `DatanodeStorageReport[] getDatanodeStorageReport( HdfsConstants.DatanodeReportType type)` | `defaults` | Uncoordinated; no new Standby read permission |
| `long getPreferredBlockSize(String filename)` | `isCoordinated = true` | Coordinated candidate |
| `CorruptFileBlocks listCorruptFileBlocks(String path, String cookie)` | `isCoordinated = true` | Block-report/runtime qualification pending |
| `HdfsFileStatus getFileInfo(String src)` | `isCoordinated = true` | Coordinated candidate |
| `boolean isFileClosed(String src)` | `isCoordinated = true` | Coordinated candidate |
| `HdfsFileStatus getFileLinkInfo(String src)` | `isCoordinated = true` | Coordinated candidate |
| `HdfsLocatedFileStatus getLocatedFileInfo(String src, boolean needBlockToken)` | `isCoordinated = true` | Coordinated candidate |
| `ContentSummary getContentSummary(String path)` | `isCoordinated = true` | Coordinated candidate |
| `String getLinkTarget(String path)` | `isCoordinated = true` | Coordinated candidate |
| `DataEncryptionKey getDataEncryptionKey()` | `isCoordinated = true` | Encrypted-transfer qualification pending |
| `SnapshotDiffReport getSnapshotDiffReport(String snapshotRoot, String fromSnapshot, String toSnapshot)` | `isCoordinated = true` | Coordinated candidate |
| `SnapshotDiffReportListing getSnapshotDiffReportListing(String snapshotRoot, String fromSnapshot, String toSnapshot, byte[] startPath, int index)` | `isCoordinated = true` | Coordinated candidate |
| `BatchedEntries<CacheDirectiveEntry> listCacheDirectives( long prevId, CacheDirectiveInfo filter)` | `isCoordinated = true` | Coordinated candidate |
| `BatchedEntries<CachePoolEntry> listCachePools(String prevPool)` | `isCoordinated = true` | Coordinated candidate |
| `AclStatus getAclStatus(String src)` | `isCoordinated = true` | Coordinated candidate |
| `EncryptionZone getEZForPath(String src)` | `isCoordinated = true` | Coordinated candidate |
| `BatchedEntries<EncryptionZone> listEncryptionZones( long prevId)` | `isCoordinated = true` | Coordinated candidate |
| `BatchedEntries<ZoneReencryptionStatus> listReencryptionStatus(long prevId)` | `isCoordinated = true` | Coordinated candidate |
| `List<XAttr> getXAttrs(String src, List<XAttr> xAttrs)` | `isCoordinated = true` | Coordinated candidate |
| `List<XAttr> listXAttrs(String src)` | `isCoordinated = true` | Coordinated candidate |
| `void checkAccess(String path, FsAction mode)` | `isCoordinated = true` | Coordinated candidate |
| `long getCurrentEditLogTxid()` | `isCoordinated = true` | Writer journal state |
| `EventBatchList getEditsFromTxid(long txid)` | `isCoordinated = true` | Writer journal state |
| `ErasureCodingPolicyInfo[] getErasureCodingPolicies()` | `isCoordinated = true` | Coordinated candidate |
| `Map<String, String> getErasureCodingCodecs()` | `isCoordinated = true` | Coordinated candidate |
| `ErasureCodingPolicy getErasureCodingPolicy(String src)` | `isCoordinated = true` | Coordinated candidate |
| `ECTopologyVerifierResult getECTopologyResultForPolicies(String... policyNames)` | `defaults` | Uncoordinated; no new Standby read permission |
| `QuotaUsage getQuotaUsage(String path)` | `activeOnly = true` | Active only (existing annotation) |
| `BatchedEntries<OpenFileEntry> listOpenFiles(long prevId)` | `isCoordinated = true` | Lease/decommission report qualification pending |
| `BatchedEntries<OpenFileEntry> listOpenFiles(long prevId, EnumSet<OpenFilesType> openFilesTypes, String path)` | `isCoordinated = true` | Lease/decommission report qualification pending |
| `HAServiceProtocol.HAServiceState getHAServiceState()` | `defaults` | Direct HA probe retained; not a namespace read |
| `void msync()` | `activeOnly = true` | Active only (existing annotation) |
| `DatanodeInfo[] getSlowDatanodeReport()` | `defaults` | Uncoordinated; no new Standby read permission |
| `Path getEnclosingRoot(String src)` | `isCoordinated = true` | Coordinated candidate |

Qualification boundaries
------------------------

MiniCluster checks cover file metadata/bytes, catch-up/fallback, atime retry
without Standby mutation, snapshot/live xattrs, ACL metadata, content summary,
listing, snapshot diff, inotify routing and open/completed status. MiniKDC checks
cover Kerberos, permissions and token lifecycle. These are local fixtures.

Eligibility for EZ or EC metadata is not proof of encrypted or erasure-coded
file reads, KMS availability or Ranger integration. Cache directives/pools,
storage policies, all pagination/argument combinations and concurrent HA
transitions need more coverage. Multiple calls in one FileSystem operation are
not an atomic snapshot. Disconnected reads and async remote block writes are
not implemented.

Timeout audit and next implementation boundary
----------------------------------------------

The server catch-up timeout is checked by an IPC handler while a coordinated
call is being requeued for alignment. It is not a hard wall-clock deadline for
queue scheduling, execution, connection establishment, SASL, msync or a logical
read across retries. It takes effect when handlers can run the check.

`dfs.client.failover.namenode.ha-state.probe.timeout` bounds each probe Future
wait; its existing default zero disables that separate Future limit. Underlying
RPC/connection policies still apply. `ipc.client.rpc-timeout.ms` defaults to
120000 ms in this tree and reaches physical NN proxies via `Client.getTimeout`.
It is not a shared budget. Nonpositive RPC configurations may remove the finite
response limit with client pings enabled. `dfs.client.socket-timeout` governs
the DataNode path and cannot replace a NameNode RPC deadline.

A whole-call deadline must begin at the outer logical call, survive retries
without resetting, include mandatory Active msync, probes and fallback, and
pass only the remaining budget to network waits. Deadline exhaustion must
return a timeout rather than skip msync or return stale data. A cancelled
Future alone is not proof that pending RPC or server work stopped.

A separate per-call context is needed through retry and IPC pending-call
lifecycle. Changing the shared ConnectionId timeout per request would interfere
with concurrent callers. Cancellation must not close shared connections or
cancel other calls. If a server hint is introduced, transmit a remaining
duration rather than a process-local monotonic timestamp. Older servers still
need client-side enforcement. Writes and default-off Observer operation need
separate regression checks. A subsequent experimental client implementation
now provides this caller-side budget; see [logical read deadlines](StandbyReadDeadlines.html)
for its opt-in parameter, worker limits and residual background work. The timeout
analysis above describes the independent transport/server limits that still apply.
