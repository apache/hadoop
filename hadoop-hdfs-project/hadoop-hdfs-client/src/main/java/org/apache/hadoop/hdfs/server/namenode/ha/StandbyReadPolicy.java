/*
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
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.lang.reflect.Method;
import java.util.Set;

import org.apache.hadoop.classification.InterfaceAudience;

/**
 * Shared, fail-closed eligibility policy for coordinated Standby reads.
 * Adding a ClientProtocol ReadOnly annotation alone must not enable a new
 * operation on an electable Standby. Observer eligibility is unchanged.
 */
@InterfaceAudience.Private
public final class StandbyReadPolicy {
  private static final Set<String> METHODS = Set.of(
      "getBlockLocations", "getServerDefaults", "getStoragePolicies",
      "getStoragePolicy", "getListing", "getBatchedListing",
      "getSnapshottableDirListing", "getSnapshotListing", "getPreferredBlockSize",
      "getFileInfo", "isFileClosed", "getFileLinkInfo", "getLocatedFileInfo",
      "getContentSummary", "getLinkTarget", "getSnapshotDiffReport",
      "getSnapshotDiffReportListing", "listCacheDirectives", "listCachePools",
      "getAclStatus", "getEZForPath", "listEncryptionZones",
      "listReencryptionStatus", "getXAttrs", "listXAttrs", "checkAccess",
      "getErasureCodingPolicies", "getErasureCodingCodecs", "getErasureCodingPolicy",
      "getEnclosingRoot");

  private StandbyReadPolicy() {
  }

  /**
   * Requires an explicit operation entry as well as coordinated read metadata.
   * atimeAffected reads may still require retry on Active at execution time.
   * Writer journal APIs and unqualified runtime/key/lease reports are excluded.
   *
   * @param method ClientProtocol method to classify
   * @return whether the method may attempt a coordinated Standby read
   */
  public static boolean isEligible(Method method) {
    ReadOnly read = method.getAnnotation(ReadOnly.class);
    return read != null && read.isCoordinated() && !read.activeOnly()
        && isEligible(method.getName());
  }

  /**
   * Checks the explicit operation-name allowlist. Server callers must also
   * require a coordinated ClientProtocol call, which validates its annotation.
   *
   * @param methodName parsed protobuf operation name, or null
   * @return whether the operation name has been reviewed for Standby reads
   */
  public static boolean isEligible(String methodName) {
    return methodName != null && METHODS.contains(methodName);
  }

}
