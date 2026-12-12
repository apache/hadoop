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
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.io.IOException;
import java.io.FileNotFoundException;
import java.lang.reflect.Proxy;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PartialListing;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.fs.permission.AclEntry;
import org.apache.hadoop.fs.permission.AclEntryScope;
import org.apache.hadoop.fs.permission.AclEntryType;
import org.apache.hadoop.ha.HAServiceProtocol.HAServiceState;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.protocol.DirectoryListing;
import org.apache.hadoop.hdfs.protocol.BatchedDirectoryListing;
import org.apache.hadoop.hdfs.protocol.HdfsPartialListing;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.qjournal.MiniQJMHACluster;
import org.apache.hadoop.hdfs.server.namenode.NameNodeAdapter;
import org.apache.hadoop.hdfs.server.namenode.AclStorage;
import org.apache.hadoop.io.retry.FailoverProxyProvider;
import org.apache.hadoop.io.retry.RetryInvocationHandler;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.AccessControlException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real small-page RPCs and a public iterator across a three-NN HA transition. */
@Timeout(180)
public class TestStandbyReadReplicaPagination {
  private static final List<String> NAMES =
      List.of("f00", "f01", "f02", "f03", "f04", "f05", "f06");
  private MiniQJMHACluster qjm;
  private MiniDFSCluster cluster;
  private DistributedFileSystem dfs;
  private boolean readable;

  @BeforeEach
  public void start(TestInfo test) throws Exception {
    start(test, new Configuration());
  }

  void start(TestInfo test, Configuration conf) throws Exception {
    readable = !test.getTestMethod().orElseThrow().getName().endsWith("Baseline");
    conf.setInt(DFSConfigKeys.DFS_LIST_LIMIT, 2);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_BATCHED_LISTING_LIMIT, 8);
    conf.setInt(DFSConfigKeys.DFS_REPLICATION_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_PERMISSIONS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_ACLS_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, readable);
    conf.setTimeDuration(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_CATCHUP_TIMEOUT_KEY,
        300, TimeUnit.MILLISECONDS);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(HdfsClientConfigKeys.Failover.RANDOM_ORDER, false);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_BASE_KEY, 1);
    conf.setInt(HdfsClientConfigKeys.Failover.SLEEPTIME_MAX_KEY, 10);
    conf.setBoolean(HdfsClientConfigKeys.Failover.STANDBY_READS_ENABLED_KEY, readable);
    conf.setTimeDuration(HdfsClientConfigKeys.Failover.STANDBY_READ_TIMEOUT_KEY,
        readable ? 3 : 0, TimeUnit.SECONDS);
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    qjm = HATestUtil.setUpObserverCluster(conf, 1, 1, true);
    cluster = qjm.getDfsCluster();
    cluster.transitionToStandby(2);
    cluster.getNamesystem(1).getEditLogTailer().stop();
    cluster.getNamesystem(2).getEditLogTailer().stop();
    String ns = conf.get(DFSConfigKeys.DFS_NAMESERVICES);
    conf.setBoolean(ReadReplicaLocality.ENABLED_KEY + "." + ns, readable);
    conf.set(ReadReplicaLocality.CLIENT_DATACENTER_KEY + "." + ns, "dc2");
    for (int i = 0; i < 3; i++) {
      conf.set(ReadReplicaLocality.NAMENODE_DATACENTER_KEY + "." + ns + ".nn" + i,
          i == 2 ? "dc2" : "dc1");
    }
    dfs = readable ? HATestUtil.configureObserverReadFs(cluster, conf,
        ObserverReadProxyProvider.class, true) : HATestUtil.configureFailoverFs(cluster, conf);
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (dfs != null) {
        dfs.close();
      }
    } finally {
      if (qjm != null) {
        qjm.shutdown();
      }
    }
  }

  @Test
  public void testListingPagesCurrentLocal() throws Exception {
    assertListingPages(true);
  }

  @Test
  public void testListingPagesLaggingLocal() throws Exception {
    assertListingPages(false);
  }

  @Test
  public void testListingPagesBaseline() throws Exception {
    assertListingPages(false);
  }

  @Test
  public void testSnapshotLocatedIteratorCurrentLocal() throws Exception {
    assertSnapshotIterator(true);
  }

  @Test
  public void testSnapshotLocatedIteratorLaggingLocal() throws Exception {
    assertSnapshotIterator(false);
  }

  @Test
  public void testSnapshotLocatedIteratorBaseline() throws Exception {
    assertSnapshotIterator(false);
  }

  @Test
  public void testBatchedPagesCurrentLocal() throws Exception {
    assertBatchedPages(true);
  }

  @Test
  public void testBatchedPagesLaggingLocal() throws Exception {
    assertBatchedPages(false);
  }

  @Test
  public void testBatchedPagesBaseline() throws Exception {
    assertBatchedPages(false);
  }

  @Test
  public void testBatchedLocatedIteratorCurrentLocal() throws Exception {
    assertBatchedLocatedIterator(true);
  }

  @Test
  public void testBatchedLocatedIteratorLaggingLocal() throws Exception {
    assertBatchedLocatedIterator(false);
  }

  @Test
  public void testBatchedLocatedIteratorBaseline() throws Exception {
    assertBatchedLocatedIterator(false);
  }

  @Test
  public void testBatchedPermissionRevocationCurrentLocal() throws Exception {
    assertBatchedPermissionRevocation(true, false);
  }

  @Test
  public void testBatchedPermissionRevocationLaggingLocal() throws Exception {
    assertBatchedPermissionRevocation(false, false);
  }

  @Test
  public void testBatchedPermissionRevocationBaseline() throws Exception {
    assertBatchedPermissionRevocation(false, false);
  }

  @Test
  public void testBatchedStatusPermissionRevocationCurrentLocal() throws Exception {
    assertBatchedPermissionRevocation(true, true);
  }

  @Test
  public void testBatchedStatusPermissionRevocationLaggingLocal() throws Exception {
    assertBatchedPermissionRevocation(false, true);
  }

  @Test
  public void testBatchedStatusPermissionRevocationBaseline() throws Exception {
    assertBatchedPermissionRevocation(false, true);
  }

  @Test
  public void testBatchedAclRevocationCurrentLocal() throws Exception {
    assertBatchedPermissionRevocation(true, false, true);
  }

  @Test
  public void testBatchedAclRevocationLaggingLocal() throws Exception {
    assertBatchedPermissionRevocation(false, false, true);
  }

  @Test
  public void testBatchedAclRevocationBaseline() throws Exception {
    assertBatchedPermissionRevocation(false, false, true);
  }

  @Test
  public void testBatchedStatusAclRevocationCurrentLocal() throws Exception {
    assertBatchedPermissionRevocation(true, true, true);
  }

  @Test
  public void testBatchedStatusAclRevocationLaggingLocal() throws Exception {
    assertBatchedPermissionRevocation(false, true, true);
  }

  @Test
  public void testBatchedStatusAclRevocationBaseline() throws Exception {
    assertBatchedPermissionRevocation(false, true, true);
  }

  private static List<AclEntry> readerAcl(boolean allow) {
    return AclEntry.parseAclSpec("user::rwx,user:batched-reader:"
        + (allow ? "r-x" : "---") + ",group::---,mask::r-x,other::---", true);
  }

  private FsAction namedReaderAccess(int index) throws Exception {
    return AclStorage.readINodeLogicalAcl(cluster.getNamesystem(index).getFSDirectory()
        .getINode("/paged-directory")).stream()
        .filter(entry -> entry.getType() == AclEntryType.USER
            && entry.getScope() == AclEntryScope.ACCESS
            && "batched-reader".equals(entry.getName()))
        .findFirst().orElseThrow().getPermission();
  }

  private void revokeBatchedAccess(boolean currentLocal, boolean acl) throws Exception {
    switchBatchedActive(currentLocal, false);
    if (acl) {
      cluster.getNameNode(1).getRpcServer().setAcl("/paged-directory", readerAcl(false));
    } else {
      cluster.getNameNode(1).getRpcServer().setPermission(
          "/paged-directory", new FsPermission((short) 0));
    }
    cluster.getNameNode(1).getRpcServer().rollEditLog();
    long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
    short currentMode = (short) (acl ? 0750 : 0);
    short previousMode = (short) (acl ? 0750 : 0755);
    assertEquals(currentMode, cluster.getNamesystem(1).getFSDirectory()
        .getINode("/paged-directory").getFsPermission().toShort());
    assertEquals(previousMode, cluster.getNamesystem(0).getFSDirectory()
        .getINode("/paged-directory").getFsPermission().toShort());
    if (acl) {
      assertEquals(FsAction.NONE, namedReaderAccess(1));
      assertEquals(FsAction.READ_EXECUTE, namedReaderAccess(0));
    }
    if (readable && currentLocal) {
      tail(2, 1);
      assertEquals(currentMode, cluster.getNamesystem(2).getFSDirectory()
          .getINode("/paged-directory").getFsPermission().toShort());
      if (acl) {
        assertEquals(FsAction.NONE, namedReaderAccess(2));
      }
    } else {
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
      assertEquals(previousMode, cluster.getNamesystem(2).getFSDirectory()
          .getINode("/paged-directory").getFsPermission().toShort());
      if (acl) {
        assertEquals(FsAction.READ_EXECUTE, namedReaderAccess(2));
      }
    }
    System.out.println("BATCHED_PERMISSION_BOUNDARY readable=" + readable
        + " localCurrent=" + currentLocal + " requiredState=" + required + " acl=" + acl
        + " oldMode=" + Integer.toOctalString(previousMode)
        + " activeMode=" + Integer.toOctalString(currentMode)
        + " namedAclChanged=" + acl);
  }

  private void assertBatchedPermissionRevocation(boolean currentLocal, boolean iteratorApi)
      throws Exception {
    assertBatchedPermissionRevocation(currentLocal, iteratorApi, false);
  }

  private void assertBatchedPermissionRevocation(boolean currentLocal, boolean iteratorApi,
      boolean acl) throws Exception {
    List<Path> paths = prepareBatched(false);
    if (acl) {
      dfs.setAcl(paths.get(0), readerAcl(true));
    } else {
      dfs.setPermission(paths.get(0), new FsPermission((short) 0755));
    }
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tail(1, 0);
    tail(2, 0);
    DistributedFileSystem administrator = dfs;
    Configuration readerConf = new Configuration(administrator.getConf());
    UserGroupInformation subject = UserGroupInformation.createUserForTesting(
        "batched-reader", new String[]{"users"});
    DistributedFileSystem reader = subject.doAs(
        (PrivilegedExceptionAction<DistributedFileSystem>)
            () -> (DistributedFileSystem) FileSystem.newInstance(
                administrator.getUri(), readerConf));
    Object originalProxy = reader.getClient().getNamenode();
    dfs = reader;
    try {
      List<String> returned = new ArrayList<>();
      int denied = 0;
      int missing = 0;
      int empty = 0;
      if (iteratorApi) {
        RemoteIterator<PartialListing<FileStatus>> iterator = dfs.batchedListStatusIterator(paths);
        int parts = 0;
        while (iterator.hasNext()) {
          PartialListing<FileStatus> part = iterator.next();
          assertTarget(parts == 0 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
          int source = paths.indexOf(part.getListedPath());
          if ((source == 0 && parts > 0) || source == 3) {
            AccessControlException failure = assertThrows(AccessControlException.class, part::get);
            assertTrue(failure.getMessage().contains("user=batched-reader"));
            denied++;
          } else if (source == 1) {
            assertThrows(FileNotFoundException.class, part::get);
            missing++;
          } else {
            List<FileStatus> entries = part.get();
            if (entries.isEmpty()) {
              assertEquals(2, source);
              empty++;
            }
            for (FileStatus entry : entries) {
              assertEquals(64, entry.getLen());
              returned.add(entry.getPath().toUri().getPath());
            }
          }
          parts++;
          if (parts == 1) {
            assertEquals(2, returned.size());
            revokeBatchedAccess(currentLocal, acl);
          }
        }
        assertThrows(NoSuchElementException.class, iterator::next);
      } else {
        String[] sources = sourceStrings(paths);
        byte[] cursor = HdfsFileStatus.EMPTY_NAME;
        Set<String> tokens = new HashSet<>();
        int pages = 0;
        while (true) {
          BatchedDirectoryListing batch = dfs.getClient().batchedListPaths(sources, cursor, false);
          assertTarget(pages == 0 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
          for (HdfsPartialListing part : batch.getListings()) {
            int source = part.getParentIdx();
            if (((source == 0 || source == 5) && pages > 0) || source == 3) {
              assertNotNull(part.getException());
              IOException failure = part.getException().unwrapRemoteException();
              assertTrue(failure instanceof AccessControlException, failure.toString());
              assertTrue(failure.getMessage().contains("user=batched-reader"));
              denied++;
            } else if (source == 1) {
              assertTrue(part.getException().unwrapRemoteException()
                  instanceof FileNotFoundException);
              missing++;
            } else {
              assertNull(part.getException());
              if (part.getPartialListing().isEmpty()) {
                assertEquals(2, source);
                empty++;
              }
              for (HdfsFileStatus entry : part.getPartialListing()) {
                assertEquals(64, entry.getLen());
                returned.add(new Path(paths.get(source), entry.getLocalName()).toString());
              }
            }
          }
          pages++;
          if (!batch.hasMore()) {
            assertEquals(0, batch.getStartAfter().length);
            break;
          }
          cursor = batch.getStartAfter();
          assertTrue(tokens.add(Base64.getEncoder().encodeToString(cursor)));
          if (pages == 1) {
            assertEquals(2, returned.size());
            revokeBatchedAccess(currentLocal, acl);
          }
        }
      }
      assertEquals(List.of("/paged-directory/f00", "/paged-directory/f01",
          "/batched-other/f00", "/batched-other/f01", "/batched-other/f02"), returned);
      assertEquals(3, denied);
      assertEquals(1, missing);
      assertEquals(1, empty);
      assertSame(originalProxy, dfs.getClient().getNamenode());
      System.out.println((acl ? "BATCHED_ACL_PROOF" : "BATCHED_PERMISSION_PROOF")
          + " readable=" + readable + " localCurrent=" + currentLocal
          + " iteratorApi=" + iteratorApi
          + " user=batched-reader entriesBeforeRevoke=2 allowedOtherEntries=3"
          + " deniedPartials=3 missing=1 empty=1 noPostRevokeEntries=true"
          + " staleOldPermissionsProven=true sameReader=true roleChange=0to1 acl=" + acl
          + " modeUnchanged=" + acl);
    } finally {
      dfs = administrator;
      reader.close();
    }
  }

  private List<Path> prepareBatched(boolean snapshot) throws Exception {
    Path first = prepare(snapshot);
    Path second = new Path("/batched-other");
    dfs.mkdirs(second);
    dfs.mkdirs(new Path("/batched-empty"));
    for (int i = 0; i < 3; i++) {
      try (FSDataOutputStream stream = dfs.create(new Path(second, NAMES.get(i)), true)) {
        stream.write(contents(i));
      }
    }
    if (snapshot) {
      dfs.allowSnapshot(second);
      second = dfs.createSnapshot(second, "stable");
    }
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tail(1, 0);
    tail(2, 0);
    cluster.triggerBlockReports();
    return List.of(first, new Path("/batched-missing"), new Path("/batched-empty"),
        new Path(first, "f00"), second, first);
  }

  private void switchBatchedActive(boolean currentLocal, boolean snapshot) throws Exception {
    switchActive(currentLocal, snapshot);
    if (snapshot) {
      assertTrue(cluster.getNameNode(1).getRpcServer().delete("/batched-other/f00", false));
      cluster.getNameNode(1).getRpcServer().rollEditLog();
      if (readable && currentLocal) {
        tail(2, 1);
      }
      cluster.triggerBlockReports();
    }
  }

  private static String[] sourceStrings(List<Path> sources) {
    return sources.stream().map(Path::toString).toArray(String[]::new);
  }

  private void assertBatchedPages(boolean currentLocal) throws Exception {
    List<Path> paths = prepareBatched(false);
    String[] sources = sourceStrings(paths);
    List<List<String>> names = new ArrayList<>();
    for (int i = 0; i < sources.length; i++) {
      names.add(new ArrayList<>());
    }
    Object proxy = dfs.getClient().getNamenode();
    byte[] cursor = HdfsFileStatus.EMPTY_NAME;
    byte[] firstCursor = null;
    Set<String> tokens = new HashSet<>();
    int pages = 0;
    int missing = 0;
    int empty = 0;
    int previousParent = 0;
    while (true) {
      BatchedDirectoryListing batch = dfs.getClient().batchedListPaths(sources, cursor, false);
      assertNotNull(batch);
      assertTarget(pages == 0 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
      for (HdfsPartialListing part : batch.getListings()) {
        int parent = part.getParentIdx();
        assertTrue(parent >= previousParent && parent < sources.length);
        previousParent = parent;
        if (parent == 1) {
          assertNotNull(part.getException());
          assertTrue(part.getException().unwrapRemoteException() instanceof FileNotFoundException);
          missing++;
        } else {
          assertNull(part.getException());
          assertTrue(part.getPartialListing().size() <= 2);
          if (parent == 2) {
            assertTrue(part.getPartialListing().isEmpty());
            empty++;
          }
          for (HdfsFileStatus entry : part.getPartialListing()) {
            assertEquals(64, entry.getLen());
            names.get(parent).add(entry.getLocalName());
          }
        }
      }
      pages++;
      if (!batch.hasMore()) {
        assertEquals(0, batch.getStartAfter().length);
        break;
      }
      cursor = batch.getStartAfter();
      assertTrue(cursor.length > 0);
      assertTrue(tokens.add(Base64.getEncoder().encodeToString(cursor)), "Cursor must progress");
      if (pages == 1) {
        firstCursor = cursor.clone();
        switchBatchedActive(currentLocal, false);
      }
    }
    assertTrue(pages > 1);
    assertEquals(NAMES, names.get(0));
    assertTrue(names.get(1).isEmpty());
    assertTrue(names.get(2).isEmpty());
    assertEquals(List.of(""), names.get(3));
    assertEquals(NAMES.subList(0, 3), names.get(4));
    assertEquals(NAMES, names.get(5));
    assertEquals(1, missing);
    assertEquals(1, empty);
    assertNotNull(firstCursor);
    final byte[] originalToken = firstCursor;
    String[] changed = sources.clone();
    changed[0] = sources[4];
    RemoteException mismatch = assertThrows(RemoteException.class,
        () -> dfs.getClient().batchedListPaths(changed, originalToken, false));
    assertEquals(IllegalArgumentException.class.getName(), mismatch.getClassName());
    String[] oversized = new String[9];
    Arrays.fill(oversized, sources[0]);
    RemoteException limit = assertThrows(RemoteException.class,
        () -> dfs.getClient().batchedListPaths(oversized, HdfsFileStatus.EMPTY_NAME, false));
    assertTrue(limit.getMessage().contains("Too many source paths"));
    assertSame(proxy, dfs.getClient().getNamenode());
    System.out.println("BATCHED_RPC_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " sources=6 entries=18 missing=1 empty=1 repeatedSourcePreserved=true pages=" + pages
        + " cursorProgress=true cursorBoundToSources=true sourceLimitRejected=true"
        + " terminalTokenEmpty=true sameClient=true roleChange=0to1");
  }

  private void assertBatchedLocatedIterator(boolean currentLocal) throws Exception {
    List<Path> paths = prepareBatched(true);
    Object proxy = dfs.getClient().getNamenode();
    RemoteIterator<PartialListing<LocatedFileStatus>> iterator =
        dfs.batchedListLocatedStatusIterator(paths);
    List<String> expected = new ArrayList<>();
    for (int parent : new int[]{0, 3, 4, 5}) {
      if (parent == 3) {
        expected.add(paths.get(parent).toString());
      } else {
        for (String name : NAMES.subList(0, parent == 4 ? 3 : 7)) {
          expected.add(new Path(paths.get(parent), name).toString());
        }
      }
    }
    List<String> actual = new ArrayList<>();
    int parts = 0;
    int missing = 0;
    int empty = 0;
    while (iterator.hasNext()) {
      PartialListing<LocatedFileStatus> part = iterator.next();
      assertTarget(parts == 0 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
      if (part.getListedPath().equals(paths.get(1))) {
        assertThrows(FileNotFoundException.class, part::get);
        missing++;
      } else {
        List<LocatedFileStatus> entries = part.get();
        if (entries.isEmpty()) {
          assertEquals(paths.get(2), part.getListedPath());
          empty++;
        }
        for (LocatedFileStatus entry : entries) {
          actual.add(entry.getPath().toUri().getPath());
          assertEquals(64, entry.getLen());
          assertEquals(1, entry.getBlockLocations().length);
          BlockLocation block = entry.getBlockLocations()[0];
          assertEquals(0, block.getOffset());
          assertEquals(64, block.getLength());
          assertEquals(1, block.getHosts().length);
        }
      }
      parts++;
      if (parts == 1) {
        switchBatchedActive(currentLocal, true);
      }
    }
    assertEquals(expected, actual);
    assertEquals(1, missing);
    assertEquals(1, empty);
    assertThrows(NoSuchElementException.class, iterator::next);
    for (String path : new LinkedHashSet<>(actual)) {
      int index = Integer.parseInt(new Path(path).getName().substring(1));
      assertArrayEquals(contents(index), DFSTestUtil.readFileBuffer(dfs, new Path(path)));
    }
    assertSame(proxy, dfs.getClient().getNamenode());
    System.out.println("BATCHED_ITERATOR_PROOF readable=" + readable
        + " localCurrent=" + currentLocal + " sources=6 entries=18 missing=1 empty=1"
        + " repeatedSourcePreserved=true snapshots=true liveDeleteRenameMkdir=true"
        + " exactOrder=true blocksAnd10UniqueFileContents=true parts=" + parts
        + " sameClientAndIterator=true roleChange=0to1");
  }

  Path prepare(boolean snapshot) throws Exception {
    Path dir = new Path("/paged-directory");
    dfs.mkdirs(dir);
    for (int i = 0; i < NAMES.size(); i++) {
      try (FSDataOutputStream stream = dfs.create(new Path(dir, NAMES.get(i)), true)) {
        stream.write(contents(i));
      }
    }
    Path listing = dir;
    if (snapshot) {
      dfs.allowSnapshot(dir);
      listing = dfs.createSnapshot(dir, "stable");
    }
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    tail(1, 0);
    tail(2, 0);
    cluster.triggerBlockReports();
    return listing;
  }

  static byte[] contents(int index) {
    byte[] data = new byte[64];
    Arrays.fill(data, (byte) (index + 1));
    return data;
  }

  void tail(int replica, int active) throws Exception {
    long required = cluster.getNamesystem(active).getFSImage().getLastAppliedOrWrittenTxId();
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.getNamesystem(replica).getEditLogTailer().doTailEdits();
        return cluster.getNamesystem(replica).getFSImage()
            .getLastAppliedOrWrittenTxId() >= required;
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(interrupted);
      }
    }, 20, 5000);
  }

  void switchActive(boolean currentLocal, boolean mutateLive) throws Exception {
    cluster.transitionToStandby(0);
    cluster.getNamesystem(0).getEditLogTailer().stop();
    cluster.transitionToActive(1);
    if (mutateLive) {
      assertTrue(cluster.getNameNode(1).getRpcServer().delete("/paged-directory/f00", false));
      assertTrue(cluster.getNameNode(1).getRpcServer()
          .rename("/paged-directory/f02", "/paged-directory/moved02"));
      cluster.getNameNode(1).getRpcServer().mkdirs(
          "/paged-directory/live-only", FsPermission.getDirDefault(), true);
    }
    cluster.getNameNode(1).getRpcServer().mkdirs(
        "/new-epoch-marker", FsPermission.getDirDefault(), true);
    cluster.getNameNode(1).getRpcServer().rollEditLog();
    long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
    if (readable && currentLocal) {
      tail(2, 1);
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() >= required);
    } else {
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
    }
    cluster.triggerBlockReports();
  }

  MiniDFSCluster clusterForAclTests() {
    return cluster;
  }

  DistributedFileSystem filesystemForAclTests() {
    return dfs;
  }

  boolean readableForAclTests() {
    return readable;
  }

  private void assertTarget(int index) throws Exception {
    assertReaderTarget(dfs, index);
  }

  void assertReaderTarget(DistributedFileSystem reader, int index) throws Exception {
    FailoverProxyProvider<?> provider = ((RetryInvocationHandler<?>) Proxy.getInvocationHandler(
        reader.getClient().getNamenode())).getProxyProvider();
    FailoverProxyProvider.ProxyInfo<?> target = readable
        ? ((ObserverReadProxyProvider<?>) provider).getLastProxy() : provider.getProxy();
    assertNotNull(target);
    assertEquals(cluster.getNameNode(index).getNameNodeAddress().toString(), target.proxyInfo);
  }

  private void assertListingPages(boolean currentLocal) throws Exception {
    Path listing = prepare(false);
    Object proxy = dfs.getClient().getNamenode();
    List<String> names = new ArrayList<>();
    byte[] cursor = HdfsFileStatus.EMPTY_NAME;
    int pages = 0;
    while (true) {
      DirectoryListing page = dfs.getClient().listPaths(listing.toString(), cursor, false);
      assertNotNull(page);
      assertEquals(Math.min(2, NAMES.size() - names.size()), page.getPartialListing().length);
      for (HdfsFileStatus entry : page.getPartialListing()) {
        assertEquals(64, entry.getLen());
        names.add(entry.getLocalName());
      }
      pages++;
      assertEquals(NAMES.size() - names.size(), page.getRemainingEntries());
      assertTarget(pages == 1 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
      cursor = page.getLastName();
      if (pages == 1) {
        switchActive(currentLocal, false);
      }
      if (!page.hasMore()) {
        break;
      }
    }
    assertEquals(4, pages);
    assertEquals(NAMES, names);
    DirectoryListing terminal = dfs.getClient().listPaths(listing.toString(), cursor, false);
    assertEquals(0, terminal.getPartialListing().length);
    assertEquals(0, terminal.getRemainingEntries());
    assertSame(proxy, dfs.getClient().getNamenode());
    System.out.println("PAGINATION_RPC_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " entries=7 pages=4 remaining=5,3,1,0 terminalEmpty=true"
        + " exactOrderNoDuplicates=true sameClient=true roleChange=0to1");
  }

  private void assertSnapshotIterator(boolean currentLocal) throws Exception {
    Path snapshot = prepare(true);
    Object proxy = dfs.getClient().getNamenode();
    RemoteIterator<LocatedFileStatus> iterator = dfs.listLocatedStatus(snapshot);
    assertTarget(readable ? 2 : 0);
    List<String> names = new ArrayList<>();
    int pageChecks = 0;
    while (iterator.hasNext()) {
      if (names.size() % 2 == 0) {
        assertTarget(names.isEmpty() ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
        pageChecks++;
      }
      LocatedFileStatus entry = iterator.next();
      names.add(entry.getPath().getName());
      assertEquals(64, entry.getLen());
      BlockLocation[] blocks = entry.getBlockLocations();
      assertEquals(1, blocks.length);
      assertEquals(0, blocks[0].getOffset());
      assertEquals(64, blocks[0].getLength());
      assertEquals(1, blocks[0].getHosts().length);
      assertFalse(blocks[0].getHosts()[0].isEmpty());
      if (names.size() == 2) {
        switchActive(currentLocal, true);
      }
    }
    assertEquals(4, pageChecks);
    assertEquals(NAMES, names);
    assertThrows(NoSuchElementException.class, iterator::next);
    for (int i = 0; i < NAMES.size(); i++) {
      assertArrayEquals(contents(i),
          DFSTestUtil.readFileBuffer(dfs, new Path(snapshot, NAMES.get(i))));
    }
    assertSame(proxy, dfs.getClient().getNamenode());
    assertEquals(HAServiceState.STANDBY, NameNodeAdapter.getServiceState(cluster.getNameNode(2)));
    System.out.println("PAGINATION_ITERATOR_PROOF readable=" + readable
        + " localCurrent=" + currentLocal + " snapshot=true liveDeleteRenameMkdir=true"
        + " entries=7 pages=4 exactOrderNoDuplicates=true blocksAndData=true"
        + " sameClientAndIterator=true roleChange=0to1");
  }
}
