/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;

import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.fs.XAttrSetFlag;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.util.RwLockMode;

/** Monotonic namespace admission requirement, independent of current recording configuration. */
final class DatacenterMovementBarrier {
  static final String XATTR_NAME = "system.hdfs.multidc.movement.barrier";
  private static final byte[] VERSION = {1};

  private DatacenterMovementBarrier() {
  }

  static void validate(XAttr attribute) throws IOException {
    if (!Arrays.equals(VERSION, attribute.getValue())) {
      throw new IOException("Unsupported datacenter namespace movement barrier");
    }
  }

  static void requireSealedProfileAttributes(FSNamesystem ns, java.util.List<XAttr> attributes)
      throws IOException {
    if (attributes != null && !ns.getBlockManager().isDatacenterMovementGuardActive()) {
      for (XAttr attribute : attributes) {
        if (org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy.XATTR_NAME
            .equals(XAttrHelper.getPrefixedName(attribute))) {
          throw new IOException("Unsealed datacenter prototype profiles require controlled "
              + "migration");
        }
      }
    }
  }

  static void initialize(FSNamesystem ns) throws IOException {
    FSDirectory fsd = ns.getFSDirectory();
    fsd.readLock();
    try {
      XAttrFeature attributes = fsd.rootDir.getXAttrFeature();
      XAttr seal = attributes == null ? null : attributes.getXAttr(XATTR_NAME);
      if (seal != null) {
        validate(seal);
        ns.getBlockManager().activateDatacenterMovementGuard();
      }
    } finally {
      fsd.readUnlock();
    }
  }

  static void ensureActivated(FSNamesystem ns) throws IOException {
    ns.requireEffectiveLayoutVersionForFeature(
        NameNodeLayoutVersion.Feature.DATACENTER_MOVEMENT_GUARD);
    ns.writeLock(RwLockMode.BM);
    try {
      ns.getBlockManager().requireGuardedLiveDatanodes();
      ns.getEditLog().ensureDatacenterProfileSegment(ns.getEffectiveLayoutVersion());
      if (ns.getBlockManager().isDatacenterMovementGuardActive()) {
        return;
      }
      FSDirectory fsd = ns.getFSDirectory();
      XAttr seal = XAttrHelper.buildXAttr(XATTR_NAME, VERSION.clone());
      FSDirXAttrOp.checkXAttrSize(fsd, seal);
      fsd.writeLock();
      try {
        FSDirXAttrOp.unprotectedSetXAttrs(fsd, fsd.getINodesInPath("/", FSDirectory.DirOp.WRITE),
            Collections.singletonList(seal), EnumSet.of(XAttrSetFlag.CREATE));
      } finally {
        fsd.writeUnlock();
      }
      ns.getEditLog().logSetXAttrs("/", Collections.singletonList(seal), false);
      ns.getEditLog().logSyncAll();
    } finally {
      ns.writeUnlock(RwLockMode.BM, "activateDatacenterMovementBarrier");
    }
  }
}
