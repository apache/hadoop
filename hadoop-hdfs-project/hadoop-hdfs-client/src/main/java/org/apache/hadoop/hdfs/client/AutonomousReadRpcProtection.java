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
package org.apache.hadoop.hdfs.client;

import java.io.IOException;
import java.net.InetAddress;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.security.sasl.Sasl;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.security.SaslPropertiesResolver;

/**
 * Preserve effective protected client requirements, then verify native negotiation.
 * Only for uniquely owned socket factories and serialized, non-retrying proxies;
 * shared ConnectionId metadata is not sufficient to attest arbitrary RPC calls.
 */
@InterfaceAudience.Private
public final class AutonomousReadRpcProtection {
  private final Set<String> allowed;

  private AutonomousReadRpcProtection(Set<String> allowed) {
    this.allowed = Collections.unmodifiableSet(allowed);
  }

  public static AutonomousReadRpcProtection forPeer(Configuration original, InetAddress peer)
      throws IOException {
    // A custom resolver may vary QOP between reconnects despite our fixed key.
    // ConnectionId metadata cannot attest each response in that profile yet.
    if (original.getClass(CommonConfigurationKeysPublic.HADOOP_SECURITY_SASL_PROPS_RESOLVER_CLASS,
        SaslPropertiesResolver.class, SaslPropertiesResolver.class)
        != SaslPropertiesResolver.class) {
      throw new IOException("Autonomous RPC custom SASL resolver profile is not supported yet");
    }
    Map<String, String> properties = SaslPropertiesResolver.getInstance(original)
        .getClientProperties(peer);
    String configured = properties == null ? null : properties.get(Sasl.QOP);
    Set<String> protectedQops = new LinkedHashSet<>();
    if (configured != null) {
      for (String raw : configured.split(",")) {
        String qop = raw.trim().toLowerCase(Locale.ROOT);
        switch (qop) {
        case "auth-conf":
        case "auth-int":
          protectedQops.add(qop);
          break;
        case "auth":
          break;
        default:
          throw new IOException("Invalid autonomous client SASL QOP requirement");
        }
      }
    }
    if (protectedQops.isEmpty()) {
      // Explicit autonomous opt-in upgrades the ordinary authentication-only default.
      protectedQops.add("auth-conf");
      protectedQops.add("auth-int");
    }
    return new AutonomousReadRpcProtection(protectedQops);
  }

  public void configure(Configuration target) {
    Set<String> values = new LinkedHashSet<>();
    for (String qop : allowed) {
      values.add(qop.equals("auth-conf") ? "privacy" : "integrity");
    }
    target.set("hadoop.rpc.protection", String.join(",", values));
  }

  public void verify(Object nativeProxy) throws IOException {
    final String negotiated;
    try {
      negotiated = RPC.getConnectionIdForProxy(nativeProxy).getSaslQop();
    } catch (RuntimeException unsupported) {
      throw new IOException("Cannot inspect owned autonomous RPC transport", unsupported);
    }
    requireNegotiated(negotiated);
  }

  void requireNegotiated(String negotiated) throws IOException {
    if (negotiated == null || !allowed.contains(negotiated)) {
      throw new IOException("Autonomous RPC did not negotiate the required protected QOP");
    }
  }
}
