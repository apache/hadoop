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
package org.apache.hadoop.security.authentication.util;

import java.io.IOException;
import java.nio.file.Path;
import java.security.PrivilegedExceptionAction;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.kerberos.KerberosTicket;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.LoginContext;
import javax.security.sasl.AuthorizeCallback;
import javax.security.sasl.Sasl;
import javax.security.sasl.SaslClient;
import javax.security.sasl.SaslServer;
import org.apache.hadoop.minikdc.MiniKdc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native SASL acceptance is mandatory; the expiry helper is not an authenticator. */
@Timeout(60)
public class TestKerberosTicketExpiry {
  @TempDir
  private Path directory;

  @Test
  public void testAcceptedNativeSaslTicketAndTrustedIdentityBounds() throws Exception {
    MiniKdc kdc = new MiniKdc(MiniKdc.createConf(), directory.resolve("kdc").toFile());
    kdc.start();
    LoginContext client = null;
    LoginContext service = null;
    SaslClient saslClient = null;
    SaslServer saslServer = null;
    try {
      Path keytab = directory.resolve("identities.keytab");
      kdc.createPrincipal(keytab.toFile(), "alice", "nn/localhost");
      String owner = "alice@" + kdc.getRealm();
      String target = "nn/localhost@" + kdc.getRealm();
      client = login(owner, keytab, true);
      service = login(target, keytab, false);
      Subject clientSubject = client.getSubject();
      Subject serverSubject = service.getSubject();
      Map<String, String> props = new HashMap<>();
      props.put(Sasl.QOP, "auth-int");
      saslClient = Subject.doAs(clientSubject, (PrivilegedExceptionAction<SaslClient>) () ->
          Sasl.createSaslClient(new String[]{"GSSAPI"}, null, "nn", "localhost", props, null));
      saslServer = Subject.doAs(serverSubject, (PrivilegedExceptionAction<SaslServer>) () ->
          Sasl.createSaslServer("GSSAPI", "nn", "localhost", props, callbacks -> {
            for (Callback callback : callbacks) {
              if (callback instanceof AuthorizeCallback) {
                AuthorizeCallback auth = (AuthorizeCallback) callback;
                auth.setAuthorized(auth.getAuthenticationID().equals(auth.getAuthorizationID()));
              }
            }
          }));
      assertNotNull(saslClient);
      assertNotNull(saslServer);
      final SaslClient initiator = saslClient;
      final SaslServer acceptor = saslServer;
      byte[] initial = Subject.doAs(clientSubject, (PrivilegedExceptionAction<byte[]>) () ->
          initiator.evaluateChallenge(new byte[0]));
      byte[] toServer = initial.clone();
      for (int round = 0; round < 8 && !saslServer.isComplete(); round++) {
        final byte[] input = toServer;
        byte[] challenge = Subject.doAs(serverSubject, (PrivilegedExceptionAction<byte[]>) () ->
            acceptor.evaluateResponse(input));
        if (!saslClient.isComplete()) {
          toServer = Subject.doAs(clientSubject, (PrivilegedExceptionAction<byte[]>) () ->
              initiator.evaluateChallenge(challenge == null ? new byte[0] : challenge));
        }
      }
      assertTrue(saslServer.isComplete());
      assertTrue(saslClient.isComplete());
      assertEquals(owner, saslServer.getAuthorizationID());
      assertEquals("auth-int", saslServer.getNegotiatedProperty(Sasl.QOP));
      long expiry = KerberosTicketExpiry.getEndTime(initial, owner, target, serverSubject);
      KerberosTicket ticket = clientSubject.getPrivateCredentials(KerberosTicket.class).stream()
          .filter(t -> t.getServer().getName().equals(target)).findFirst().orElseThrow();
      assertEquals(ticket.getEndTime().getTime(), expiry);
      assertTrue(expiry > System.currentTimeMillis());
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          initial, "bob@" + kdc.getRealm(), target, serverSubject));
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          initial, owner, "other/localhost@" + kdc.getRealm(), serverSubject));
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          initial, owner, target, new Subject()));
      byte[] modified = initial.clone();
      modified[modified.length / 2] ^= 1;
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          modified, owner, target, serverSubject));
      byte[] trailing = Arrays.copyOf(initial, initial.length + 1);
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          trailing, owner, target, serverSubject));
    } finally {
      if (saslClient != null) {
        saslClient.dispose();
      }
      if (saslServer != null) {
        saslServer.dispose();
      }
      if (client != null) {
        client.logout();
      }
      if (service != null) {
        service.logout();
      }
      kdc.stop();
    }
  }

  @Test
  public void testMalformedAndUnboundedTokensRefused() {
    byte[][] invalid = {null, new byte[0], new byte[15], new byte[65537],
        new byte[]{0x60, (byte) 0x80, 6, 9, 42, (byte) 134, 72, (byte) 134,
            (byte) 247, 18, 1, 2, 2, 1, 0, 0x6e},
        new byte[]{0x60, (byte) 0x84, 0x7f, 0x7f, 0x7f, 0x7f, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}};
    for (byte[] token : invalid) {
      assertThrows(IOException.class, () -> KerberosTicketExpiry.getEndTime(
          token, "alice@EXAMPLE.COM", "nn/localhost@EXAMPLE.COM", new Subject()));
    }
  }

  private static LoginContext login(String principal, Path keytab, boolean initiator)
      throws Exception {
    javax.security.auth.login.Configuration config = new javax.security.auth.login.Configuration() {
      @Override
      public AppConfigurationEntry[] getAppConfigurationEntry(String ignored) {
        Map<String, String> options = new HashMap<>();
        options.put("principal", principal);
        options.put("keyTab", keytab.toString());
        options.put("useKeyTab", "true");
        options.put("storeKey", "true");
        options.put("doNotPrompt", "true");
        options.put("useTicketCache", "false");
        options.put("refreshKrb5Config", "true");
        options.put("isInitiator", Boolean.toString(initiator));
        return new AppConfigurationEntry[]{new AppConfigurationEntry(
            KerberosUtil.getKrb5LoginModuleName(),
            AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)};
      }
    };
    LoginContext context = new LoginContext("ticket-bound", new Subject(), null, config);
    context.login();
    return context;
  }
}
