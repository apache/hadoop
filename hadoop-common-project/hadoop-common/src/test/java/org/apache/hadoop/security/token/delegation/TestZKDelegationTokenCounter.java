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

package org.apache.hadoop.security.token.delegation;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.shared.SharedCount;
import org.apache.curator.framework.recipes.shared.VersionedValue;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.retry.RetryOneTime;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.ClientBaseWithFixes;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.delegation.web.DelegationTokenIdentifier;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.DataNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the versioned counter used by ZKDelegationTokenSecretManager,
 * including that the delegation token sequence counter keeps advancing when
 * its znode sits at ZooKeeper's reserved data version (-1, the "match any
 * version" sentinel of update requests), which Curator refuses for CAS
 * updates.
 */
@Timeout(60)
public class TestZKDelegationTokenCounter extends ClientBaseWithFixes {
  // The manager stores its counter znodes under its Curator namespace
  // (the default working path plus the secret manager root).
  private static final String COUNTER_PATH =
      "/zkdtsm/ZKDTSMRoot/ZKDTSMSeqNumRoot";
  private static final int INITIAL_VALUE = 1000;

  private CuratorFramework curator;

  private static class Manager extends
      ZKDelegationTokenSecretManager<DelegationTokenIdentifier> {
    Manager(String connectString) {
      super(configuration(connectString));
    }

    private static Configuration configuration(String connectString) {
      Configuration conf = new Configuration(false);
      conf.set(ZK_DTSM_ZK_CONNECTION_STRING, connectString);
      conf.set(ZK_DTSM_ZK_AUTH_TYPE, "none");
      conf.setInt(ZK_DTSM_TOKEN_SEQNUM_BATCH_SIZE, 3);
      return conf;
    }

    @Override
    public DelegationTokenIdentifier createIdentifier() {
      return new DelegationTokenIdentifier(new Text("TEST"));
    }

    Token<DelegationTokenIdentifier> issue() {
      return new Token<>(new DelegationTokenIdentifier(
          new Text("TEST"), new Text("owner"), new Text("renewer"),
          new Text()), this);
    }
  }

  @BeforeEach
  public void setupCurator() throws Exception {
    curator = CuratorFrameworkFactory.builder()
        .connectString(hostPort)
        .retryPolicy(new RetryNTimes(100, 100))
        .build();
    curator.start();
  }

  @AfterEach
  public void closeCurator() throws Exception {
    if (curator != null) {
      curator.close();
    }
  }

  @Test
  public void testZnodeVersionRollover() throws Exception {
    String path = "/counter";
    try (CuratorFramework client = CuratorFrameworkFactory.newClient(
        hostPort, new RetryOneTime(1000));
         SharedCount counter = new SharedCount(client, path, 0)) {
      client.start();
      byte[] zero = new byte[Integer.BYTES];
      Stat stat = new Stat();
      client.create().storingStatIn(stat).forPath(path, zero);
      // Seed the data version on the server before Curator reads it.
      getServer(serverFactory).getZKDatabase().getDataTree().setData(
          path, zero, Integer.MAX_VALUE, stat.getMzxid(), stat.getMtime());
      counter.start();
      assertEquals(Integer.MAX_VALUE, counter.getVersionedValue().getVersion());

      assertTrue(counter.trySetCount(counter.getVersionedValue(), 1));
      assertTrue(counter.trySetCount(counter.getVersionedValue(), 2));
      assertEquals(2, counter.getCount());
      assertEquals(Integer.MIN_VALUE + 1, client.checkExists().forPath(path).getVersion());
    }
  }

  @Test
  public void testCounterAdvancesPastReservedVersion() throws Exception {
    // Seed the counter znode with a value a client already issued numbers
    // up to, then force its data version to ZooKeeper's reserved value
    // through the server-side data tree: a client CAS cannot reach a
    // wrapped version, and only the version is touched, so the znode keeps
    // its real mzxid/mtime.
    SharedCount seeder = new SharedCount(curator, COUNTER_PATH, INITIAL_VALUE);
    seeder.start();
    seeder.close();
    seedCounterVersion(COUNTER_PATH, -1);
    assertEquals(-1, curator.checkExists().forPath(COUNTER_PATH).getVersion(),
        "counter znode must be seeded at the reserved version");

    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      Set<Integer> sequences = new HashSet<>();
      for (int i = 0; i < 10; i++) {
        Token<DelegationTokenIdentifier> token = manager.issue();
        int sequenceNumber = identifier(token).getSequenceNumber();
        // Sequence numbers already issued must never be reused: every
        // number is unique and stays above the seeded counter value.
        assertTrue(sequences.add(sequenceNumber),
            "sequence number " + sequenceNumber + " was reused");
        assertTrue(sequenceNumber > INITIAL_VALUE,
            "sequence number " + sequenceNumber
                + " must stay above the seeded value");
      }
      assertEquals(10, sequences.size());

      // Version-based assertions only: the znode must have moved off the
      // reserved version and kept the issued value.
      assertTrue(curator.checkExists().forPath(COUNTER_PATH).getVersion() > 0,
          "counter znode must have moved off the reserved version");
      SharedCount reader = new SharedCount(curator, COUNTER_PATH, 0);
      reader.start();
      try {
        // 10 tokens with a batch size of 3 consume four batch reservations,
        // so the znode ends at 1000 + 4 * 3.
        assertEquals(1012, reader.getCount(),
            "counter value must have advanced past the seeded value");
      } finally {
        reader.close();
      }
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testRecoverySkipsCounterAdvancedByAnotherClient()
      throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // A peer client (for example another manager recovering the same
      // znode) advances the counter while this manager's cached copy is
      // stale.
      SharedCount peer = new SharedCount(curator, COUNTER_PATH, 0);
      peer.start();
      try {
        VersionedValue<Integer> current = peer.getVersionedValue();
        assertTrue(peer.trySetCount(current, current.getValue() + 5),
            "the other client must have advanced the counter");
      } finally {
        peer.close();
      }
      Stat before = curator.checkExists().forPath(COUNTER_PATH);
      int advancedValue = counterValue(curator, COUNTER_PATH);

      // Recovery must not roll the counter back to this manager's stale
      // view: the znode is no longer at the reserved version, so the
      // write-back is skipped and the other client's value is kept. The
      // version must be untouched, proving no write happened. The path is
      // the manager's own constant: its curator client is chrooted at the
      // manager root, so the recovery sees the namespace-relative path.
      recoveryMethod().invoke(manager, counter(manager), MANAGER_COUNTER_PATH);

      assertEquals(before.getVersion(),
          curator.checkExists().forPath(COUNTER_PATH).getVersion(),
          "recovery must not rewrite the znode once it left the "
              + "reserved version");
      assertEquals(advancedValue, counterValue(curator, COUNTER_PATH),
          "the value written by the other client must be kept");
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testIncrementContinuesOnceCacheLeavesReservedVersion()
      throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // The znode is fine, but this manager's cached copy still says that it
      // is at the reserved version, and catches up after three looks.
      SharedCount real = counter(manager);
      int before = counterValue(curator, COUNTER_PATH);
      AtomicInteger looks = new AtomicInteger();
      VersionedValue<Integer> stale = reservedVersion(before);
      SharedCount lagging = mock(SharedCount.class);
      when(lagging.getVersionedValue()).thenAnswer(invocation ->
          looks.incrementAndGet() <= 3 ? stale : real.getVersionedValue());
      when(lagging.trySetCount(any(), anyInt())).thenAnswer(invocation ->
          real.trySetCount(invocation.getArgument(0),
              invocation.getArgument(1)));

      assertEquals(before, incrementMethod().invoke(
          manager, lagging, 3, MANAGER_COUNTER_PATH));
      assertEquals(4, looks.get());
      assertEquals(before + 3, counterValue(curator, COUNTER_PATH));
      verify(lagging, never()).setCount(anyInt());
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testIncrementGivesUpWhenCacheStaysAtReservedVersion()
      throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // The cached copy never catches up: the increment must fail after a
      // bounded number of attempts instead of asking ZooKeeper forever.
      int before = counterValue(curator, COUNTER_PATH);
      VersionedValue<Integer> stale = reservedVersion(before);
      SharedCount stuck = mock(SharedCount.class);
      when(stuck.getVersionedValue()).thenReturn(stale);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> incrementMethod().invoke(
              manager, stuck, 3, MANAGER_COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException
              && e.getCause().getMessage().contains("recovery attempts"),
          "a counter that never leaves the reserved version must fail with "
              + "an IOException, got " + e.getCause());
      assertEquals(before, counterValue(curator, COUNTER_PATH),
          "the counter must not have been changed");
      verify(stuck, never()).setCount(anyInt());
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testRecoveryRefusesCounterOfAnotherLength() throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // Curator reads the first four bytes of the data. With a fifth one
      // there is no telling which four are the counter.
      byte[] data = {0, 0, 0, 7, 9};
      curator.setData().forPath(COUNTER_PATH, data);
      seedCounterVersion(COUNTER_PATH, -1);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(manager, counter(manager),
              MANAGER_COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "data that is not exactly four bytes must be refused, got "
              + e.getCause());
      assertArrayEquals(data, curator.getData().forPath(COUNTER_PATH),
          "the znode must not have been rewritten");
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testRecoveryRefusesCorruptCounterZnode() throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // Corrupt the counter externally: data that cannot encode a counter
      // value, sitting at the reserved version. Recovery must fail loudly
      // instead of silently resetting the sequence space to 0.
      curator.setData().forPath(COUNTER_PATH, new byte[0]);
      seedCounterVersion(COUNTER_PATH, -1);
      assertEquals(-1, curator.checkExists().forPath(COUNTER_PATH).getVersion(),
          "corrupt counter znode must be seeded at the reserved version");

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(manager, counter(manager),
              MANAGER_COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "recovery of a corrupt counter znode must fail with an "
              + "IOException, got " + e.getCause());

      // The corrupt znode must not have been rewritten to a zeroed counter.
      assertEquals(0, curator.getData().forPath(COUNTER_PATH).length,
          "corrupt counter znode must not have been rewritten");
      assertEquals(-1, curator.checkExists().forPath(COUNTER_PATH).getVersion(),
          "corrupt counter znode must not have been rewritten");
    } finally {
      manager.stopThreads();
    }
  }

  @Test
  public void testRecoveryRefusesWrappedNegativeVersion() throws Exception {
    Manager manager = new Manager(hostPort);
    manager.startThreads();
    try {
      // The znode version has wrapped to a negative value other than the
      // reserved one. Recovery can neither skip (the loop would spin on a
      // cached version that never changes) nor rewrite the counter, so it
      // must fail loudly and leave the znode untouched.
      int valueBefore = counterValue(curator, COUNTER_PATH);
      seedCounterVersion(COUNTER_PATH, -5);

      InvocationTargetException e = assertThrows(
          InvocationTargetException.class,
          () -> recoveryMethod().invoke(manager, counter(manager),
              MANAGER_COUNTER_PATH));
      assertTrue(e.getCause() instanceof IOException,
          "recovery at a wrapped negative version must fail with an "
              + "IOException, got " + e.getCause());

      assertEquals(-5, curator.checkExists().forPath(COUNTER_PATH).getVersion(),
          "counter znode must not have been rewritten");
      assertEquals(valueBefore, counterValue(curator, COUNTER_PATH),
          "counter value must not have changed");
    } finally {
      manager.stopThreads();
    }
  }

  // The manager's recovery sees the namespace-relative counter path: its
  // curator client is chrooted at the manager root.
  private static final String MANAGER_COUNTER_PATH = "/ZKDTSMSeqNumRoot";

  private static Method incrementMethod() throws Exception {
    Method method = ZKDelegationTokenSecretManager.class.getDeclaredMethod(
        "incrSharedCount", SharedCount.class, int.class, String.class);
    method.setAccessible(true);
    return method;
  }

  @SuppressWarnings("unchecked")
  private static VersionedValue<Integer> reservedVersion(int value) {
    VersionedValue<Integer> versionedValue = mock(VersionedValue.class);
    when(versionedValue.getVersion()).thenReturn(-1);
    when(versionedValue.getValue()).thenReturn(value);
    return versionedValue;
  }

  private static Method recoveryMethod() throws Exception {
    Method method = ZKDelegationTokenSecretManager.class.getDeclaredMethod(
        "recoverReservedVersion", SharedCount.class, String.class);
    method.setAccessible(true);
    return method;
  }

  private static SharedCount counter(
      ZKDelegationTokenSecretManager<?> manager) throws Exception {
    Field field = ZKDelegationTokenSecretManager.class
        .getDeclaredField("delTokSeqCounter");
    field.setAccessible(true);
    return (SharedCount) field.get(manager);
  }

  private static int counterValue(CuratorFramework curator, String path)
      throws Exception {
    return ByteBuffer.wrap(curator.getData().forPath(path)).getInt();
  }

  private static DelegationTokenIdentifier identifier(
      Token<DelegationTokenIdentifier> token) throws IOException {
    try (DataInputStream input = new DataInputStream(
        new ByteArrayInputStream(token.getIdentifier()))) {
      DelegationTokenIdentifier identifier = new DelegationTokenIdentifier(
          new Text("TEST"));
      identifier.readFields(input);
      return identifier;
    }
  }

  private void seedCounterVersion(String path, int version) {
    DataNode node = getServer(serverFactory).getZKDatabase().getDataTree()
        .getNode(path);
    assertNotNull(node, "counter znode must exist in the server data tree");
    node.stat.setVersion(version);
  }
}
