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
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Identity policy unit test, not a substitute for real Kerberos/SASL wire qualification. */
public class TestDatacenterAsyncDatanodeAuth {
  @AfterEach
  public void resetSecurityConfiguration() {
    UserGroupInformation.reset();
  }

  private UserGroupInformation user(String principal, AuthenticationMethod method) {
    UserGroupInformation user = UserGroupInformation.createRemoteUser(principal);
    user.setAuthenticationMethod(method);
    return user;
  }
  @Test
  public void testOnlyDirectRegisteredDatanodeKerberosPrincipal() throws Exception {
    Configuration c = new Configuration(false);
    c.set("hadoop.security.auth_to_local", "RULE:[1:$1] RULE:[2:$1]");
    UserGroupInformation.setConfiguration(c);
    c.set(DFSConfigKeys.DFS_DATANODE_KERBEROS_PRINCIPAL_KEY, "dn/_HOST@EXAMPLE.COM");
    DatanodeDescriptor dn = new DatanodeDescriptor(new DatanodeID("127.0.0.1", "dn1.example",
        "dn-one", 1, 2, 3, 4));
    UserGroupInformation service =
        user("dn/dn1.example@EXAMPLE.COM", AuthenticationMethod.KERBEROS);
    DatacenterAsyncDatanodeAuth.require(c, dn, service, true);
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn,
        user("user@EXAMPLE.COM", AuthenticationMethod.KERBEROS), true));
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn,
        user("dn/dn2.example@EXAMPLE.COM", AuthenticationMethod.KERBEROS), true));
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn,
        user("dn/dn1.example@EXAMPLE.COM", AuthenticationMethod.TOKEN), true));
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn,
        user("dn/dn1.example@EXAMPLE.COM", AuthenticationMethod.SIMPLE), true));
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn,
        UserGroupInformation.createProxyUser(service.getUserName(), service), true));
    assertThrows(IOException.class,
        () -> DatacenterAsyncDatanodeAuth.require(c, null, service, true));
    assertThrows(IOException.class, () -> DatacenterAsyncDatanodeAuth.require(c, dn, null, true));
    c.unset(DFSConfigKeys.DFS_DATANODE_KERBEROS_PRINCIPAL_KEY);
    assertThrows(IOException.class,
        () -> DatacenterAsyncDatanodeAuth.require(c, dn, service, true));
    DatacenterAsyncDatanodeAuth.require(c, dn,
        user("standalone", AuthenticationMethod.SIMPLE), false);
  }
}
