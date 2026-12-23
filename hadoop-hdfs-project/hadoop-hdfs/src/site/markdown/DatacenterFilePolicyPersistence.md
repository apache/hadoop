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

Create-time datacenter profile persistence
==========================================

Status: synchronous placement profile, not async activation
------------------------------------------------------------

The optional descriptor records the server-selected synchronous geographic
requirements at file creation. It survives normal metadata persistence and
namespace lifecycle operations. The [profile consumers](DatacenterProfileConsumers.html) bind core replicated-block
placement to these saved logical requirements, even after the global primary
changes. This does not introduce a per-file asynchronous ACK contract.

| Capability | Current state |
| --- | --- |
| Versioned create-time descriptor | implemented |
| Same create AddOp, edit replay and fsimage | implemented |
| SYSTEM xattr visibility/mutation restrictions | existing protections retained and exercised |
| Core allocation, reconstruction and excess deletion use saved requirements | implemented |
| Same-DC aware balancer | [optional](DatacenterBalancerMovement.html) |
| Mover/SPS same-DC movement | [separate opt-in](DatacenterStorageMovement.html); full inter-DC movement pending |
| Client/server async capability negotiation | not implemented |
| Local-only ACK or async remote delivery | not implemented |

Configuration
--------------

```xml
<property>
  <name>dfs.block.placement.datacenter.record.file.profile.enabled</name>
  <value>true</value>
</property>
```

Default is false. An optional `.NAMESERVICE` suffix overrides the global flag.
Select and enable [BlockPlacementPolicyDatacenter](DatacenterBlockPlacement.html)
first. Recording=true with that class's geographic placement disabled is
rejected. These properties are consumed by that policy class; merely setting
its flag while selecting another class does not install it.

XAttr support and sufficient configured XAttr size are required for recording.
The profile, replication compatibility, effective EC policy and XAttr limits
are checked before an overwrite can remove an existing inode. Unsupported EC
recording, invalid RF or disabled/undersized XAttr support fail file creation.
With recording disabled, ordinary creation does not newly require XAttrs.
Disabling recording does not remove existing descriptors or retrofit old files.

Format and topology separation
--------------------------------

The internal attribute name is `system.hdfs.multidc.file.policy`. Its bytes are
`FsImageProto.DatacenterFilePolicyProto`:

| Field | Version 1 |
| --- | --- |
| formatVersion | required, 1 |
| mode | required, SYNCHRONOUS only |
| primaryDatacenter | required logical DC label |
| localMinimum | required positive number of distinct primary DataNodes |
| remoteDatacenters | nonempty distinct remote labels; excludes primary |

The shared requirements validator checks logical minima. File RF remains the
normal inode replication field and is not duplicated in this descriptor.
Physical rack-to-DC membership is not serialized per file. It is current trusted
operator topology configuration; copying the full cluster rack map into every
inode would amplify metadata cost and confuse changing physical membership
with stable logical requirements. Consumers combine persisted requirements with the current validated topology.
Missing required sites cause an error rather than substitution of global settings.

For ordinary short labels the tested descriptor is under 128 bytes. This is
not a universal size promise. The decoder has a 64 KiB hard ceiling and creation
also enforces the configured combined XAttr name/value limit. The codec uses
protobuf, not Java serialization. Missing/truncated/oversized data, unknown
versions/modes/fields, malformed UTF-8, empty/duplicate remote targets and invalid
minima are rejected by the codec. There is no encoded asynchronous mode.

Atomic metadata record and permissions
---------------------------------------

The server attaches the SYSTEM attribute to the new inode before the existing
`logOpenFile`. Hadoop's existing AddOp already includes inode XAttrs. The
attribute and file-create metadata therefore share that operation and its normal
logSync; no independent delivery journal, extra metadata RPC or second create
transaction is added. Standard XAttr fsimage/snapshot handling is reused.

Existing SYSTEM namespace filters reject direct get/set/remove API calls,
including from the superuser and through `/.reserved/raw`. Generic XAttr listing
also hides it. A similarly named USER attribute is a different namespace and
cannot shadow this internal value. This does not change file ownership, ACLs,
Kerberos or delegation-token validation. The recorded requirements are server
configuration, not an untrusted client's durability claim.

Validation
-----------

Codec tests exercise round-trip, compact topology-free shape, defensive copies,
unsupported modes/versions, invalid requirements and malformed payloads.
Namespace tests use empty replicated files and zero DataNodes to isolate edit
replay, checkpoint/fsimage, rename, snapshot/overwrite lineage, size failure before
overwrite, disabled XAttrs, invalid RF and default-off behavior. A real three-NN
QJM fixture applies the create AddOp on both Standbys and checks the descriptor
after manual promotion and restart. It does not simulate an automatic process
crash or a datacenter partition.

A separate nonempty three-DC/RF=3 MiniCluster case enables recording, checks the
internal profile, verifies geographic block replicas and compares actual bytes.
The selected run also includes ordinary placement/reconstruction cases and the
existing secure Standby regression. The new public-XAttr restriction test itself
uses the simple local fixture; these results are not full secure multi-DC async
qualification.

Remaining integration and compatibility
----------------------------------------

Core placement consumers now capture the immutable profile with inode/block
identity, rather than resolving a possibly renamed path during unlocked target
selection. See [consumer behavior and limits](DatacenterProfileConsumers.html)
for allocation, pipeline replacement, completion validation, reconstruction,
excess deletion, snapshots and mutation guards. Completion still uses normal
HDFS replication/ACK rules; it does not require every remote site to ACK.
Legacy balancer enumeration omits profiled files. Full profile-aware movement,
coordination with already-running old movers, and rolling-version barriers
remain unfinished.

Unknown-mode rejection by this codec is not an end-to-end rolling-version
barrier: old binaries can treat an unknown SYSTEM attribute as opaque metadata.
The NameNode format boundary is now enforced by the layout feature; this does
not protect old workers. Async must not be enabled until client/server capability negotiation and all
required consumers/version guards are implemented. Reusing native XAttr storage
also does not make a new trunk fsimage universally readable by an older Hadoop
release; deployment version/rollback qualification remains mandatory.

[NameNode layout compatibility](DatacenterProfileLayoutCompatibility.html) adds
an effective-layout/segment guard and rejects profiles under old metadata headers.
This is a metadata barrier; old movement workers still require separate protection.
