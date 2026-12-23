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
package org.apache.hadoop.ipc;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.security.AccessController;
import java.security.PrivilegedExceptionAction;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosTicket;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ipc.protobuf.TestProtos;
import org.apache.hadoop.ipc.protobuf.TestRpcServiceProtos;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authorize.ProxyUsers;
import org.apache.hadoop.thirdparty.protobuf.RpcController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Native connection evidence, not autonomous authorization or a session API. */
@Timeout(90)
public class TestKerberosTicketExpiryRpc extends TestRpcBase {
  @TempDir
  private Path directory;

  private static final class EvidenceServer extends PBServerImpl {
    @Override
    public TestProtos.EchoResponseProto echo(RpcController ignored,
        TestProtos.EchoRequestProto request) {
      return TestProtos.EchoResponseProto.newBuilder().setMessage(
          Server.getRemoteKerberosTicketExpiryTime() + ":" + Server.getRemoteEstablishedQOP())
          .build();
    }
  }

  private RPC.Server start(Configuration config) throws Exception {
    RPC.setProtocolEngine(config, TestRpcService.class, ProtobufRpcEngine2.class);
    RPC.Server server = new RPC.Builder(config).setProtocol(TestRpcService.class)
        .setInstance(TestRpcServiceProtos.TestProtobufRpcProto.newReflectiveBlockingService(
            new EvidenceServer())).setBindAddress("127.0.0.1").setPort(0).setNumHandlers(1).build();
    server.start();
    return server;
  }

  private String evidence(UserGroupInformation client, Configuration config,
      InetSocketAddress address)
      throws Exception {
    return client.doAs((PrivilegedExceptionAction<String>) () -> {
      TestRpcService proxy = getClient(address, config);
      try {
        return proxy.echo(null,
            TestProtos.EchoRequestProto.newBuilder().setMessage("bound").build())
            .getMessage();
      } finally {
        RPC.stopProxy(proxy);
      }
    });
  }

  @Test
  public void testNativeKerberosOptInQopAndProxyRejection() throws Exception {
    MiniKdc kdc = new MiniKdc(MiniKdc.createConf(), directory.resolve("kdc").toFile());
    kdc.start();
    try {
      Path keytab = directory.resolve("identities.keytab");
      kdc.createPrincipal(keytab.toFile(), "alice", "nn/localhost");
      String target = "nn/localhost@" + kdc.getRealm();
      Configuration config = new Configuration();
      config.set("hadoop.security.authentication", "kerberos");
      config.set("hadoop.rpc.protection", "integrity");
      config.set(SERVER_PRINCIPAL_KEY, target);
      config.set(CLIENT_PRINCIPAL_KEY, "alice@" + kdc.getRealm());
      config.set("hadoop.proxyuser.alice.hosts", "*");
      config.set("hadoop.proxyuser.alice.groups", "*");
      UserGroupInformation.setConfiguration(config);
      ProxyUsers.refreshSuperUserGroupsConfiguration(config);
      UserGroupInformation service = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
          target, keytab.toString());
      UserGroupInformation alice = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
          "alice@" + kdc.getRealm(), keytab.toString());
      try {
        for (boolean enabled : new boolean[]{false, true}) {
          config.setBoolean(Server.KERBEROS_TICKET_EXPIRY_ENABLED_KEY, enabled);
          RPC.Server server = service.doAs(
              (PrivilegedExceptionAction<RPC.Server>) () -> start(config));
          try {
            InetSocketAddress address = NetUtils.getConnectAddress(server);
            String result = evidence(alice, config, address);
            long expiry = Long.parseLong(result.split(":")[0]);
            assertTrue(result.endsWith(":auth-int"), result);
            if (enabled) {
              long ticketEnd = alice.doAs((PrivilegedExceptionAction<Long>) () ->
                  Subject.getSubject(AccessController.getContext())
                      .getPrivateCredentials(KerberosTicket.class).stream()
                      .filter(t -> t.getServer().getName().equals(target))
                      .findFirst().orElseThrow().getEndTime().getTime());
              assertEquals(ticketEnd, expiry);
              assertTrue(expiry > System.currentTimeMillis());
              UserGroupInformation proxy = UserGroupInformation.createProxyUser("bob", alice);
              assertEquals("-1:auth-int", evidence(proxy, config, address));
            } else {
              assertEquals(-1, expiry);
            }
          } finally {
            server.stop();
          }
        }
      } finally {
        alice.logoutUserFromKeytab();
        service.logoutUserFromKeytab();
      }
    } finally {
      UserGroupInformation.reset();
      ProxyUsers.refreshSuperUserGroupsConfiguration(new Configuration());
      kdc.stop();
    }
  }

  @Test
  public void testSimpleAndOutsideRpcHaveNoCredentialBound() throws Exception {
    assertEquals(-1, Server.getRemoteKerberosTicketExpiryTime());
    assertNull(Server.getRemoteEstablishedQOP());
    Configuration config = new Configuration();
    config.set("hadoop.security.authentication", "simple");
    config.setBoolean(Server.KERBEROS_TICKET_EXPIRY_ENABLED_KEY, true);
    UserGroupInformation.setConfiguration(config);
    RPC.Server server = start(config);
    try {
      assertEquals("-1:null", evidence(UserGroupInformation.getCurrentUser(), config,
          NetUtils.getConnectAddress(server)));
    } finally {
      server.stop();
      UserGroupInformation.reset();
    }
  }
}
