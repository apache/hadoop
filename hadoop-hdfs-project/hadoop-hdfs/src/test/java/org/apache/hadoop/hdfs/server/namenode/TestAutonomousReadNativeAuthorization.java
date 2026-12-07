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
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadNativeAuthorization.Binding;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadNativeAuthorization.Identity;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.Caller;
import org.apache.hadoop.hdfs.server.namenode.AutonomousReadSessionRegistry.SecurityEvidence;
import org.apache.hadoop.hdfs.server.namenode.snapshot.Snapshot;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.HadoopKerberosName;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Synthetic trusted identity/proof/FSN, real native POSIX permission checks.
 * This does not qualify public/offline Kerberos reads or namespace replay.
 */
public class TestAutonomousReadNativeAuthorization {
  private static final String ALICE = "alice@REALM";

  private static final class Fixture {
    private final FSNamesystem namesystem = mock(FSNamesystem.class);
    private final AutonomousReadNodeEvidence node = mock(AutonomousReadNodeEvidence.class);
    private final AtomicInteger locks = new AtomicInteger();
    private final AtomicLong time = new AtomicLong(1000);
    private final AtomicReference<AutonomousReadStaticSecurity.Snapshot> profile =
        new AtomicReference<>(profile("readers"));
    private final Caller caller = new Caller(ALICE, 200000, "auth-int");
    private final UserGroupInformation user;
    private final AtomicReference<Identity> identity;
    private final FSPermissionChecker checker;
    private final AutonomousReadNativeAuthorization source;

    private Fixture() throws Exception {
      Configuration conf = new Configuration(false);
      conf.set("hadoop.security.auth_to_local", "RULE:[1:$1]");
      UserGroupInformation.setConfiguration(conf);
      HadoopKerberosName.setRules("RULE:[1:$1]");
      user = UserGroupInformation.createUserForTesting(ALICE, new String[]{"readers"});
      user.setAuthenticationMethod(AuthenticationMethod.KERBEROS);
      identity = new AtomicReference<>(new Identity(caller, user));
      checker = new FSPermissionChecker("hdfs", "supergroup", user, null, false, 0);
      doAnswer(call -> {
        locks.incrementAndGet();
        return null;
      })
          .when(namesystem).readLock(RwLockMode.GLOBAL);
      doAnswer(call -> {
        locks.decrementAndGet();
        return null;
      })
          .when(namesystem).readUnlock(RwLockMode.GLOBAL, "bindAutonomousAuthorization");
      when(namesystem.hasReadLock(RwLockMode.GLOBAL)).thenAnswer(call -> locks.get() > 0);
      when(namesystem.getAutonomousStaticSecuritySnapshot()).thenAnswer(call -> profile.get());
      when(namesystem.getPermissionChecker()).thenReturn(checker);
      when(node.belongsTo(namesystem)).thenReturn(true);
      when(node.getStaticSecurityDigest()).thenReturn(profile.get().getDigest());
      when(node.getVerifiedAtMs()).thenReturn(1000L);
      when(node.getRemainingMs()).thenAnswer(call -> 200 - (time.get() - 1000));
      when(node.getRemainingMs(anyLong())).thenAnswer(call ->
          Math.min(200L, (Long) call.getArgument(0)) - (time.get() - 1000));
      source = new AutonomousReadNativeAuthorization(namesystem, 200, identity::get);
    }

    private Binding bind() throws IOException {
      SecurityEvidence evidence = source.attest(caller, node, 200);
      assertEquals(0, locks.get());
      return evidence.getNativeBinding();
    }

    private void locked(Check check) throws Exception {
      locks.incrementAndGet();
      try {
        check.run();
      } finally {
        locks.decrementAndGet();
      }
    }
  }

  private interface Check {
    void run() throws Exception;
  }

  private static AutonomousReadStaticSecurity.Snapshot profile(String group) {
    return AutonomousReadStaticSecurity.capture(Collections.singletonMap("alice",
        Collections.singleton(group)), "hdfs", "supergroup", "RULE:[1:$1]", "hadoop", "REALM");
  }

  private static INodeFile file() {
    PermissionStatus permissions = PermissionStatus.createImmutable("otherOwner", "readers",
        FsPermission.createImmutable((short) 0640));
    return new INodeFile(HdfsConstants.GRANDFATHER_INODE_ID,
        "file".getBytes(StandardCharsets.UTF_8), permissions, 0, 0, null, (short) 3, 128 * 1024);
  }

  @AfterEach
  public void resetIdentity() {
    UserGroupInformation.reset();
  }

  @Test
  public void testFrozenNativeCheckerRealReadDenyAndFullIdentity() throws Exception {
    Fixture f = new Fixture();
    Binding binding = f.bind();
    assertThrows(IOException.class, binding::permissionChecker); // GLOBAL is mandatory.
    f.locked(() -> {
      FSPermissionChecker frozen = binding.permissionChecker();
      assertNotSame(f.checker, frozen);
      frozen.checkPermission(file(), Snapshot.CURRENT_STATE_ID, FsAction.READ);
      assertThrows(AccessControlException.class,
          () -> frozen.checkPermission(file(), Snapshot.CURRENT_STATE_ID, FsAction.WRITE));
      Set<String> groups = new HashSet<>(Collections.singleton("readers"));
      FSPermissionChecker detached =
          f.checker.forAutonomousRead(ALICE, "hdfs", "supergroup", groups);
      groups.clear();
      groups.add("writers");
      assertTrue(detached.isMemberOfGroup("readers"));
      assertTrue(!detached.isMemberOfGroup("writers"));
      assertThrows(AccessControlException.class, () -> f.checker.forAutonomousRead(
          "alice@OTHER", "hdfs", "supergroup", Collections.singleton("readers")));
      assertThrows(AccessControlException.class, () -> f.checker.forAutonomousRead(
          ALICE, "otherOwner", "supergroup", Collections.singleton("readers")));
      assertThrows(AccessControlException.class, () -> f.checker.forAutonomousRead(
          ALICE, "hdfs", "otherSupergroup", Collections.singleton("readers")));
    });
  }

  @Test
  public void testUnknownScopeProviderMembershipAndIdentityRefuse() throws Exception {
    Fixture f = new Fixture();
    AutonomousReadNodeEvidence foreign = mock(AutonomousReadNodeEvidence.class);
    assertThrows(IOException.class, () -> f.source.attest(f.caller, foreign, 200));
    when(f.node.getStaticSecurityDigest()).thenReturn(null);
    assertThrows(IOException.class, f::bind);
    when(f.node.getStaticSecurityDigest()).thenReturn(f.profile.get().getDigest());
    f.identity.set(new Identity(new Caller(ALICE, 200000, "auth"), f.user));
    assertThrows(IOException.class, f::bind);
    f.identity.set(new Identity(new Caller("bob@REALM", 200000, "auth-int"), f.user));
    assertThrows(IOException.class, f::bind);
    f.identity.set(new Identity(f.caller, f.user));
    FSPermissionChecker external = new FSPermissionChecker("hdfs", "supergroup", f.user,
        mock(INodeAttributeProvider.class), false, 0);
    when(f.namesystem.getPermissionChecker()).thenReturn(external);
    assertThrows(AccessControlException.class, f::bind);
    when(f.namesystem.getPermissionChecker()).thenReturn(f.checker);
    f.profile.set(profile("writers"));
    when(f.node.getStaticSecurityDigest()).thenReturn(f.profile.get().getDigest());
    assertThrows(AccessControlException.class, f::bind); // Actual native groups disagree.
    f.profile.set(AutonomousReadStaticSecurity.capture(Collections.singletonMap("otherUser",
        Collections.singleton("readers")), "hdfs", "supergroup", "RULE:[1:$1]", "hadoop", "REALM"));
    when(f.node.getStaticSecurityDigest()).thenReturn(f.profile.get().getDigest());
    assertThrows(IOException.class, f::bind); // No fallback to dynamically resolved groups.
    assertEquals(0, f.locks.get());
  }

  @Test
  public void testOriginalProofAgeAndConfigurationAbaRevokeOldBinding() throws Exception {
    Fixture f = new Fixture();
    Binding original = f.bind();
    AutonomousReadStaticSecurity.Snapshot first = f.profile.get();
    f.profile.set(null);
    f.locked(() -> assertThrows(IOException.class, original::permissionChecker));
    f.profile.set(first);
    f.locked(() -> assertThrows(IOException.class, original::permissionChecker));
    f.time.addAndGet(150);
    Binding later = f.bind();
    f.locked(() -> later.permissionChecker().checkPermission(file(), Snapshot.CURRENT_STATE_ID,
        FsAction.READ));
    f.time.addAndGet(50); // Opening/binding late must not mint a new original-age window.
    f.locked(() -> assertThrows(IOException.class, later::permissionChecker));
    assertThrows(IOException.class, f::bind);
    assertEquals(0, f.locks.get());
  }
}
