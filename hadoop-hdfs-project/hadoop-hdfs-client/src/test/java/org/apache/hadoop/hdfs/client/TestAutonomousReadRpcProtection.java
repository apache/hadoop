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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.security.SaslPropertiesResolver;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TestAutonomousReadRpcProtection {
  public static final class CustomResolver extends SaslPropertiesResolver {
  }

  @Test
  public void testPreserveRequirementsUpgradeWeakAndRejectUnverifiedQop() throws Exception {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.rpc.protection", "privacy");
    AutonomousReadRpcProtection privacy = AutonomousReadRpcProtection.forPeer(conf,
        InetAddress.getLoopbackAddress());
    Configuration owned = new Configuration(conf);
    privacy.configure(owned);
    assertEquals("privacy", owned.get("hadoop.rpc.protection"));
    privacy.requireNegotiated("auth-conf");
    assertThrows(IOException.class, () -> privacy.requireNegotiated("auth-int"));
    assertThrows(IOException.class, () -> privacy.requireNegotiated("auth"));
    assertThrows(IOException.class, () -> privacy.requireNegotiated(null));
    conf.set("hadoop.rpc.protection", "integrity,authentication");
    AutonomousReadRpcProtection integrity = AutonomousReadRpcProtection.forPeer(conf,
        InetAddress.getLoopbackAddress());
    integrity.configure(owned);
    assertEquals("integrity", owned.get("hadoop.rpc.protection"));
    integrity.requireNegotiated("auth-int");
    assertThrows(IOException.class, () -> integrity.requireNegotiated("auth"));
    conf.set("hadoop.rpc.protection", "authentication");
    AutonomousReadRpcProtection upgraded = AutonomousReadRpcProtection.forPeer(conf,
        InetAddress.getLoopbackAddress());
    upgraded.configure(owned);
    assertEquals("privacy,integrity", owned.get("hadoop.rpc.protection"));
    assertEquals("authentication", conf.get("hadoop.rpc.protection"));
    upgraded.requireNegotiated("auth-conf");
    upgraded.requireNegotiated("auth-int");
    assertThrows(IOException.class, () -> upgraded.requireNegotiated("auth"));
    conf.setClass(CommonConfigurationKeysPublic.HADOOP_SECURITY_SASL_PROPS_RESOLVER_CLASS,
        CustomResolver.class, SaslPropertiesResolver.class);
    assertThrows(IOException.class,
        () -> AutonomousReadRpcProtection.forPeer(conf, InetAddress.getLoopbackAddress()));
  }
}
