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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;

/** Direct native DN service identity; an end-user/proxy/delegation token is insufficient. */
final class DatacenterAsyncDatanodeAuth {
  static void require(Configuration conf, DatanodeDescriptor registered,
      UserGroupInformation caller, boolean secure) throws IOException {
    if (registered == null) {
      throw new AccessControlException("Unknown async authority receiver");
    }
    if (!secure) {
      return; // Same explicitly insecure standalone model as the surrounding native protocol.
    }
    String pattern = conf.getTrimmed(DFSConfigKeys.DFS_DATANODE_KERBEROS_PRINCIPAL_KEY, "");
    if (caller == null || caller.getRealUser() != null
        || caller.getAuthenticationMethod() != UserGroupInformation.AuthenticationMethod.KERBEROS
        || pattern.isEmpty()) {
      throw new AccessControlException("Async bootstrap requires direct DN Kerberos identity");
    }
    String expected = SecurityUtil.getServerPrincipal(pattern, registered.getHostName());
    if (!expected.equals(caller.getUserName())) {
      throw new AccessControlException("Async caller does not own the registered DN host");
    }
  }
  private DatacenterAsyncDatanodeAuth() {
  }
}
