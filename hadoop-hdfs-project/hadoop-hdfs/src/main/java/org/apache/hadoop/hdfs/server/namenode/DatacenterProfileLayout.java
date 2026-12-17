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
import java.util.List;

import org.apache.hadoop.fs.XAttr;
import org.apache.hadoop.hdfs.XAttrHelper;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterFilePolicy;

/** Reject semantic profiles hidden in metadata that predates their layout. */
final class DatacenterProfileLayout {
  private DatacenterProfileLayout() {
  }

  static void requireSupported(List<XAttr> attributes, int sourceLayout) throws IOException {
    requireSupported(attributes, sourceLayout, false, false);
  }

  /** REMOVE_XATTR carries names, not a persisted profile value. */
  static void requireSupportedRemovals(List<XAttr> attributes, int sourceLayout)
      throws IOException {
    requireSupported(attributes, sourceLayout, true, false);
  }

  static void requireSupportedNative(List<XAttr> attributes, int sourceLayout) throws IOException {
    requireSupported(attributes, sourceLayout, false, true);
  }

  private static void requireSupported(List<XAttr> attributes, int sourceLayout,
      boolean removals, boolean allowAsync) throws IOException {
    if (attributes == null) {
      return;
    }
    for (XAttr attribute : attributes) {
      String name = XAttrHelper.getPrefixedName(attribute);
      NameNodeLayoutVersion.Feature required = null;
      if (DatacenterFilePolicy.XATTR_NAME.equals(name)) {
        required = NameNodeLayoutVersion.Feature.DATACENTER_FILE_POLICY;
      } else if (DatacenterMovementBarrier.XATTR_NAME.equals(name)) {
        required = NameNodeLayoutVersion.Feature.DATACENTER_MOVEMENT_GUARD;
      } else if (DatacenterAsyncNamespace.SEAL_XATTR.equals(name)) {
        required = NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE;
        if (!removals) {
          DatacenterAsyncNamespace.validateSeal(attribute);
        }
      }
      if (required != null && !NameNodeLayoutVersion.supports(required, sourceLayout)) {
        throw new IOException("Datacenter metadata requires NameNode layout "
            + required.getInfo().getLayoutVersion() + "; metadata source uses " + sourceLayout);
      }
      if (!removals && DatacenterFilePolicy.XATTR_NAME.equals(name)) {
        // Format knowledge is separate from header compatibility. Until the
        // async graph/recovery/layout/capabilities are ready, v2 must never be
        // attached by image or replay and interpreted later as native v1.
        if (allowAsync && DatacenterAsyncNamespace.asyncProfile(
            java.util.Collections.singletonList(attribute)) != null) {
          DatacenterAsyncEditLogOp.requireLayout(sourceLayout);
        } else {
          DatacenterFilePolicy.fromBytes(attribute.getValue());
        }
      }
    }
  }
}
