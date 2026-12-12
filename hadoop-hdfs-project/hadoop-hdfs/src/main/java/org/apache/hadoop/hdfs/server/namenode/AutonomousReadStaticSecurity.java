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

import java.io.DataOutputStream;
import java.io.IOException;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.util.KerberosName;

/** Native static group/config attestation only; no external provider or authorization bypass. */
@InterfaceAudience.Private
final class AutonomousReadStaticSecurity {
  static final class Snapshot {
    private final String digest;
    private final Map<String, Set<String>> groups;
    private final String fsOwner;
    private final String supergroup;

    private Snapshot(String digest, Map<String, Set<String>> groups, String fsOwner,
        String supergroup) {
      this.digest = digest;
      this.groups = Collections.unmodifiableMap(groups);
      this.fsOwner = fsOwner;
      this.supergroup = supergroup;
    }

    String getDigest() {
      return digest;
    }

    String getFsOwner() {
      return fsOwner;
    }

    String getSupergroup() {
      return supergroup;
    }

    Set<String> getExplicitGroups(String user) {
      return groups.get(user);
    }
  }

  private final String fsOwner;
  private final String supergroup;

  AutonomousReadStaticSecurity(String fsOwner, String supergroup) {
    this.fsOwner = fsOwner;
    this.supergroup = supergroup;
    // Resolve native default-realm context during construction, outside namespace RPC locks.
    KerberosName.getDefaultRealm();
  }

  Snapshot capture() {
    if (!UserGroupInformation.isSecurityEnabled()) {
      return null;
    }
    try {
      return capture(UserGroupInformation.getStaticGroupMappingsSnapshot(), fsOwner, supergroup,
          KerberosName.getRules(), KerberosName.getRuleMechanism(), KerberosName.getDefaultRealm());
    } catch (IllegalArgumentException invalid) {
      return null;
    }
  }

  /** Deterministic length-delimited commitment to the exact native static membership/rules. */
  static Snapshot capture(Map<String, Set<String>> mappings, String owner, String supergroup,
      String rules, String mechanism, String realm) {
    if (mappings == null || mappings.isEmpty() || mappings.size() > 10000
        || owner == null || supergroup == null || rules == null || mechanism == null
        || realm == null || realm.isEmpty() || owner.isEmpty() || supergroup.isEmpty()
        || rules.isEmpty() || mechanism.isEmpty()) {
      throw new IllegalArgumentException("Unsupported native static security context");
    }
    Map<String, Set<String>> sorted = new TreeMap<>();
    int members = 0;
    int characters = 0;
    for (Map.Entry<String, Set<String>> entry : mappings.entrySet()) {
      String user = entry.getKey();
      Set<String> values = entry.getValue();
      if (user == null || user.isEmpty() || user.length() > 1024 || values == null
          || values.size() > 1024) {
        throw new IllegalArgumentException("Invalid static mapping");
      }
      characters += user.length();
      members += values.size();
      if (members > 100000 || characters > 1048576) {
        throw new IllegalArgumentException("Static mapping exceeds attestation bounds");
      }
      Set<String> detached = new TreeSet<>();
      for (String group : values) {
        if (group == null || group.isEmpty() || group.length() > 1024) {
          throw new IllegalArgumentException("Invalid static group");
        }
        characters += group.length();
        if (characters > 1048576) {
          throw new IllegalArgumentException("Static mapping exceeds character bound");
        }
        detached.add(group);
      }
      sorted.put(user, Collections.unmodifiableSet(detached));
    }
    try {
      MessageDigest sha = MessageDigest.getInstance("SHA-256");
      try (DataOutputStream output = new DataOutputStream(new DigestOutputStream(
          new java.io.OutputStream() {
            @Override
            public void write(int ignored) {
            }

            @Override
            public void write(byte[] ignored, int offset, int length) {
            }
          }, sha))) {
        write(output, "HDFS-AUTONOMOUS-NATIVE-STATIC-SECURITY-v1");
        write(output, owner);
        write(output, supergroup);
        write(output, rules);
        write(output, mechanism);
        write(output, realm);
        output.writeInt(sorted.size());
        for (Map.Entry<String, Set<String>> entry : sorted.entrySet()) {
          write(output, entry.getKey());
          output.writeInt(entry.getValue().size());
          for (String group : entry.getValue()) {
            write(output, group);
          }
        }
      }
      StringBuilder hex = new StringBuilder(64);
      for (byte value : sha.digest()) {
        hex.append(Character.forDigit((value >>> 4) & 15, 16));
        hex.append(Character.forDigit(value & 15, 16));
      }
      return new Snapshot(hex.toString(), sorted, owner, supergroup);
    } catch (NoSuchAlgorithmException | IOException unavailable) {
      throw new IllegalArgumentException("Static security digest unavailable");
    }
  }

  private static void write(DataOutputStream output, String value) throws IOException {
    if (value.length() > 65535) {
      throw new IllegalArgumentException("Static security field exceeds bounds");
    }
    byte[] encoded = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    output.writeInt(encoded.length);
    output.write(encoded);
  }
}
