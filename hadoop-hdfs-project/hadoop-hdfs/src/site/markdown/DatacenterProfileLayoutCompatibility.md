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

NameNode layout barrier for recorded datacenter profiles
========================================================

Scope and compatibility impact
--------------------------------

The recorded SYSTEM attribute is a semantic placement contract. An older
NameNode could preserve its opaque bytes while ignoring its requirements.
Codec rejection in a new binary alone cannot prevent that. This change assigns
NameNode layout features DATACENTER_FILE_POLICY (-68) and
DATACENTER_MOVEMENT_GUARD (-69), provisionally on the pinned pre-feature -67
tree. The numbers must be reconciled with upstream when rebasing.

The current prototype additionally requires guarded DataNode admission and a
persistent namespace seal before creating profiles; see
[DataNode movement guard](DatacenterMovementGuard.html). This is not full
mixed-version or partition qualification. No asynchronous mode is implemented.

A normal namespace format/upgrade uses the software's new layout even when
recording=false. That flag controls new profile creation; it is not a switch to
revert metadata format. After finalization, replacing the binary with -67 is not
a supported downgrade. Use qualified native upgrade/rollback procedures and a
separately reviewed migration plan. This document does not authorize deployment.

Rolling compatibility and activation
-------------------------------------

The feature retains the existing -61 minimum-compatible floor. While a rolling
upgrade retains an older effective layout, ordinary operations remain compatible
and the new profile feature is unavailable. Profile creation checks the effective
layout before overwrite or ancestor creation. Operators must finalize the
upgrade before enabling create-time profiles on that namespace.

| State | Profile creation | Compatibility boundary |
| --- | --- | --- |
| Older retained effective layout during rolling upgrade | rejected | ordinary metadata remains at retained layout |
| Finalized current layout with an already current edit segment | allowed if configuration and live DN guard admission are valid | create AddOp uses the current header |
| Finalized layout but an older non-HA segment is still open | roll segment before first profile create | no profile AddOp is hidden under an old header |
| Older image/edit header already containing the SYSTEM profile | rejected while loading | no silent acceptance of an unprotected prototype format |

Non-HA finalize can leave an existing segment open at its earlier header.
Effective-layout checking alone is therefore insufficient. FSEditLog records the
layout of its current writable segment. After validating the descriptor, EC and
XAttr prerequisites, profile creation ensures a supported segment, rolling once
if necessary, before destructive namespace changes. Existing native journal,
sync and segment-failure behavior is reused. Ordinary recording-off creation
does not perform this profile-triggered roll.

The profile still shares the normal create AddOp; there is no independent
per-file delivery journal or second create transaction. Before the first such
file, a separate root-seal SET_XATTR transaction is durably synchronized. The
seal can therefore persist even if the subsequent file creation fails. A first activation at a
segment boundary can add normal END/BEGIN segment transactions and I/O. The
segment roll itself is not evidence that a file was created successfully.

Loading images and edits
--------------------------

The protobuf image loader retains the actual FileSummary layout in its loader
context. Inode and snapshot attribute decoding uses that source layout. A profile
attribute under an older header fails rather than being treated as an ordinary
XAttr. Edit replay validates the layout before applying profile-bearing ADD,
SET_XATTR or REMOVE_XATTR operations. User namespace attributes with the same
unprefixed name are not internal profiles and retain ordinary compatibility.

Earlier unpublished prototype images/journals containing profiles without a
root movement seal (including the -68 prototype) are intentionally rejected.
Profile attributes under -67 headers also fail layout checks. Changing a VERSION
file or header manually is not migration. These prototypes have not been installed
on a cluster; test data should be recreated or handled by a separately designed,
qualified conversion. No automatic conversion tool is provided here.

An actual pre-feature -67 NameNode rejects a -69 storage directory through its
native version checks. Its verified edit reader rejects a -69 journal header.
JournalNode framing/scanning is a different path and can tolerate future framing;
that does not grant an older NameNode permission to replay the operations.
This is not by itself a proof of every mixed-version HA/fencing/partition scenario.

Validation
------------

The cross-version fixture uses a separately built checkout of the pre-feature
revision, not a mocked version constant or an old label on current classes.
A child JVM prints its actual layout and NameNode code source. Format and startup
run in separate JVMs, as with the normal CLI, to avoid repeated metrics registration.
Only the small test probe is injected; Hadoop production classes and test resources
are resolved from the baseline checkout.

Checks cover:

* normal old-binary format/start and its own edit header as positive controls;
* actual old NameNode rejection of a new namespace and verified new journal header;
* actual new NameNode offline upgrade of an ordinary namespace made by the old binary;
* old binary preparation, new binary compatible rolling writes, and old binary
  recovery of those ordinary writes before finalize;
* actual rolling finalize, first profile activation, required segment roll and restart;
* retained-old-layout rejection before overwrite/mkdir, plus recording-off ordinary creation;
* rejection of profile-bearing old-header images and edits by the new loaders.

To reproduce old-binary probes, build the pinned pre-feature tree separately with
`mvn -pl hadoop-hdfs-project/hadoop-hdfs -am test-compile -DskipTests` and pass
`-Dhdfs.multidc.compat.baseline.dir=/absolute/path/to/baseline` to the new tree's
TestDatacenterLayoutCompatibility run. Use matching build dependencies/JDK.
The five old-binary tests are explicitly skipped if this property is absent;
normal source-layout boundary tests still run. Report that distinction. The
local qualified run supplies it and audits Surefire cases and skips. For a
required compatibility run, also pass `-Dhdfs.multidc.compat.required=true`.
This fails the old-binary cases if the baseline path is missing. Use
`TestDatacenterMixedRollingUpgrade` for the two rolling handoffs and their
old-only controls, and
`TestFileTruncate#testCopyCheckpointActualOldReaderRejectsNamespace` for the
old-reader checkpoint test.

The baseline is the pre-feature 3.6.0-SNAPSHOT tree, not a qualification of all
released Hadoop versions or the target test cluster's backport. The full selected
regression also includes ordinary rolling upgrade/QJM, same-version secure
Standby, placement, profiles, balancer and mover/SPS. It does not qualify old
movement workers, secure mixed-version movement, physical DC failure, full
concurrent HA interoperability, conversion/backport or production rollback.
