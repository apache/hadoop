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
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosKey;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.kerberos.KeyTab;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.kerby.kerberos.kerb.KrbCodec;
import org.apache.kerby.kerberos.kerb.KrbException;
import org.apache.kerby.kerberos.kerb.crypto.EncryptionHandler;
import org.apache.kerby.kerberos.kerb.type.ap.ApReq;
import org.apache.kerby.kerberos.kerb.type.base.EncryptedData;
import org.apache.kerby.kerberos.kerb.type.base.EncryptionKey;
import org.apache.kerby.kerberos.kerb.type.base.KeyUsage;
import org.apache.kerby.kerberos.kerb.type.base.PrincipalName;
import org.apache.kerby.kerberos.kerb.type.ticket.EncTicketPart;
import org.apache.kerby.kerberos.kerb.type.ticket.Ticket;

/**
 * Extracts a finite KDC-encrypted expiry from an already authenticated SASL AP-REQ.
 * This does not validate the authenticator or prevent replay. The caller MUST use
 * the exact initial token of a successfully completed native Kerberos exchange,
 * its native authenticated full principal, and the service's trusted Subject.
 * No token, ticket plaintext or key is returned or logged.
 */
@InterfaceAudience.Private
public final class KerberosTicketExpiry {
  /** Maximum size of the initial SASL token, in bytes. */
  public static final int MAX_TOKEN_BYTES = 65536;
  private static final byte[] KRB5_OID = {
      6, 9, 42, (byte) 134, 72, (byte) 134, (byte) 247, 18, 1, 2, 2};

  private KerberosTicketExpiry() {
  }

  /**
   * Returns the end time of the ticket from the authenticated SASL exchange.
   *
   * @param initialToken initial token of the completed SASL exchange
   * @param authenticatedPrincipal full principal authenticated by SASL
   * @param servicePrincipal expected Kerberos service principal
   * @param serviceSubject trusted subject holding the service credentials
   * @return absolute ticket end time; never a renewable or connection-age bound
   * @throws IOException if a finite authenticated bound cannot be established
   */
  public static long getEndTime(byte[] initialToken, String authenticatedPrincipal,
      String servicePrincipal, Subject serviceSubject) throws IOException {
    if (serviceSubject == null || authenticatedPrincipal == null || servicePrincipal == null) {
      throw unavailable();
    }
    byte[] requestBytes = unwrap(initialToken);
    try {
      ApReq request = KrbCodec.decode(requestBytes, ApReq.class);
      if (!Arrays.equals(requestBytes, KrbCodec.encode(request))) {
        throw unavailable();
      }
      Ticket ticket = request.getTicket();
      if (ticket == null || !matches(ticket.getSname(), ticket.getRealm(), servicePrincipal)) {
        throw unavailable();
      }
      EncryptedData encrypted = ticket.getEncryptedEncPart();
      if (encrypted == null || encrypted.getEType() == null) {
        throw unavailable();
      }
      KerberosPrincipal service = new KerberosPrincipal(servicePrincipal);
      for (KeyTab tab : serviceSubject.getPrivateCredentials(KeyTab.class)) {
        KerberosKey[] keys = tab.getKeys(service);
        try {
          for (KerberosKey key : keys) {
            if (key.getKeyType() != encrypted.getEType().getValue()
                || (encrypted.getKvno() != 0 && key.getVersionNumber() != encrypted.getKvno())) {
              continue;
            }
            long end = decryptEnd(encrypted, key, authenticatedPrincipal);
            if (end > 0) {
              return end;
            }
          }
        } finally {
          for (KerberosKey key : keys) {
            try {
              key.destroy();
            } catch (javax.security.auth.DestroyFailedException ignored) {
              // These are temporary key copies, not the Subject's KeyTab.
            }
          }
        }
      }
      throw unavailable();
    } catch (KrbException | RuntimeException invalid) {
      // Avoid putting decoded credentials or dependency exception details in logs.
      throw unavailable();
    } finally {
      Arrays.fill(requestBytes, (byte) 0);
    }
  }

  private static long decryptEnd(EncryptedData encrypted, KerberosKey key, String principal) {
    byte[] keyBytes = key.getEncoded();
    byte[] plaintext = null;
    EncTicketPart part = null;
    EncryptionKey decryptKey = new EncryptionKey(key.getKeyType(), keyBytes);
    try {
      plaintext = EncryptionHandler.decrypt(encrypted, decryptKey, KeyUsage.KDC_REP_TICKET);
      part = KrbCodec.decode(plaintext, EncTicketPart.class);
      if (!matches(part.getCname(), part.getCrealm(), principal) || part.getEndTime() == null) {
        return -1;
      }
      return part.getEndTime().getTime();
    } catch (KrbException | RuntimeException invalid) {
      return -1;
    } finally {
      Arrays.fill(keyBytes, (byte) 0);
      if (decryptKey.getKeyData() != null) {
        Arrays.fill(decryptKey.getKeyData(), (byte) 0);
      }
      if (plaintext != null) {
        Arrays.fill(plaintext, (byte) 0);
      }
      if (part != null && part.getKey() != null && part.getKey().getKeyData() != null) {
        Arrays.fill(part.getKey().getKeyData(), (byte) 0);
      }
    }
  }

  private static boolean matches(PrincipalName name, String realm, String expected) {
    PrincipalName target = new PrincipalName(expected);
    return name != null && realm != null && realm.equals(target.getRealm())
        && name.getNameStrings().equals(target.getNameStrings());
  }

  /** Bounded, canonical RFC2743 initial-context wrapper for the native KRB5 mechanism. */
  private static byte[] unwrap(byte[] token) throws IOException {
    if (token == null || token.length < 16 || token.length > MAX_TOKEN_BYTES) {
      throw unavailable();
    }
    ByteBuffer b = ByteBuffer.wrap(token);
    if (b.get() != 0x60) {
      throw unavailable();
    }
    int first = b.get() & 0xff;
    int length = first;
    if (first >= 128) {
      int count = first & 0x7f;
      if (count == 0 || count > 3 || b.remaining() < count || b.get(b.position()) == 0) {
        throw unavailable();
      }
      length = 0;
      for (int i = 0; i < count; i++) {
        length = (length << 8) | (b.get() & 0xff);
      }
      if (length < 128 || (count > 1 && length < (1 << (8 * (count - 1))))) {
        throw unavailable();
      }
    }
    if (length != b.remaining() || b.remaining() < KRB5_OID.length + 3) {
      throw unavailable();
    }
    for (byte value : KRB5_OID) {
      if (b.get() != value) {
        throw unavailable();
      }
    }
    if (b.get() != 1 || b.get() != 0 || b.get(b.position()) != 0x6e) {
      throw unavailable();
    }
    byte[] request = new byte[b.remaining()];
    b.get(request);
    return request;
  }

  private static IOException unavailable() {
    return new IOException("Finite authenticated Kerberos ticket expiry unavailable");
  }
}
