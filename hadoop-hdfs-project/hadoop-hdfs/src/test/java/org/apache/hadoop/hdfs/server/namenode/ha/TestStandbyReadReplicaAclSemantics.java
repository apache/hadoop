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

import java.io.FileNotFoundException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.PartialListing;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.permission.AclEntry;
import org.apache.hadoop.fs.permission.AclEntryScope;
import org.apache.hadoop.fs.permission.AclEntryType;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.server.namenode.AclStorage;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native ACL distinctions with the same reader and batched cursor across HA. */
@Timeout(180)
public class TestStandbyReadReplicaAclSemantics {
  private static final Path A = new Path("/paged-directory");
  private static final Path B = new Path("/semantic-other");
  private static final Path MISSING = new Path("/semantic-missing");
  private static final Path EMPTY = new Path("/semantic-empty");
  private final TestStandbyReadReplicaPagination fixture = new TestStandbyReadReplicaPagination();
  private MiniDFSCluster cluster;
  private DistributedFileSystem administrator;
  private DistributedFileSystem reader;
  private boolean readable;

  @BeforeEach
  public void start(TestInfo info) throws Exception {
    fixture.start(info);
    cluster = fixture.clusterForAclTests();
    administrator = fixture.filesystemForAclTests();
    readable = fixture.readableForAclTests();
  }

  @AfterEach
  public void stop() throws Exception {
    try {
      if (reader != null) {
        reader.close();
      }
    } finally {
      fixture.stop();
    }
  }

  @Test
  public void testMaskCurrentLocal() throws Exception {
    assertMask(true);
  }

  @Test
  public void testMaskLaggingLocal() throws Exception {
    assertMask(false);
  }

  @Test
  public void testMaskBaseline() throws Exception {
    assertMask(false);
  }

  @Test
  public void testDefaultInheritanceCurrentLocal() throws Exception {
    assertDefaults(true);
  }

  @Test
  public void testDefaultInheritanceLaggingLocal() throws Exception {
    assertDefaults(false);
  }

  @Test
  public void testDefaultInheritanceBaseline() throws Exception {
    assertDefaults(false);
  }

  @Test
  public void testSnapshotAclCurrentLocal() throws Exception {
    assertSnapshot(true);
  }

  @Test
  public void testSnapshotAclLaggingLocal() throws Exception {
    assertSnapshot(false);
  }

  @Test
  public void testSnapshotAclBaseline() throws Exception {
    assertSnapshot(false);
  }

  private static List<AclEntry> accessAcl(boolean allow, boolean mask) {
    return AclEntry.parseAclSpec("user::rwx,user:batched-reader:"
        + (allow ? "r-x" : "---") + ",group::---,mask::" + (mask ? "r-x" : "---")
        + ",other::---", true);
  }

  private static List<AclEntry> defaults(boolean allow) {
    return AclEntry.parseAclSpec("default:user::rwx,default:user:batched-reader:"
        + (allow ? "r-x" : "---") + ",default:group::---,default:mask::r-x,default:other::---",
        true);
  }

  private static Path file(Path parent, int index) {
    return new Path(parent, String.format(Locale.ROOT, "f%02d", index));
  }

  private void write(Path path, int index) throws Exception {
    try (FSDataOutputStream stream = administrator.create(path, true)) {
      stream.write(TestStandbyReadReplicaPagination.contents(index));
    }
  }

  private void seed(int otherFiles, boolean inherited) throws Exception {
    fixture.prepare(false);
    administrator.mkdirs(B);
    administrator.mkdirs(EMPTY);
    if (inherited) {
      administrator.modifyAclEntries(B, defaults(true));
    }
    for (int i = 0; i < otherFiles; i++) {
      write(file(B, i), i);
    }
  }

  private void synchronizeInitial() throws Exception {
    cluster.getNameNode(0).getRpcServer().rollEditLog();
    fixture.tail(1, 0);
    fixture.tail(2, 0);
    cluster.triggerBlockReports();
    UserGroupInformation subject = UserGroupInformation.createUserForTesting(
        "batched-reader", new String[]{"users"});
    reader = subject.doAs((PrivilegedExceptionAction<DistributedFileSystem>)
        () -> (DistributedFileSystem) FileSystem.newInstance(
            administrator.getUri(), new Configuration(administrator.getConf())));
  }

  private long finishBoundary(boolean currentLocal) throws Exception {
    cluster.getNameNode(1).getRpcServer().rollEditLog();
    long required = cluster.getNamesystem(1).getFSImage().getLastAppliedOrWrittenTxId();
    if (readable && currentLocal) {
      fixture.tail(2, 1);
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() >= required);
    } else {
      assertTrue(cluster.getNamesystem(2).getFSImage().getLastAppliedOrWrittenTxId() < required);
    }
    cluster.triggerBlockReports();
    return required;
  }

  private FsAction permission(int node, Path path, AclEntryScope scope,
      AclEntryType type, String name) throws Exception {
    return AclStorage.readINodeLogicalAcl(cluster.getNamesystem(node).getFSDirectory()
        .getINode(path.toString())).stream()
        .filter(entry -> entry.getScope() == scope && entry.getType() == type
            && Objects.equals(entry.getName(), name))
        .findFirst().orElseThrow().getPermission();
  }

  private FsAction named(int node, Path path, AclEntryScope scope) throws Exception {
    return permission(node, path, scope, AclEntryType.USER, "batched-reader");
  }

  private short mode(int node, Path path) throws Exception {
    return cluster.getNamesystem(node).getFSDirectory().getINode(path.toString())
        .getFsPermission().toShort();
  }

  @FunctionalInterface
  private interface Change {
    void apply() throws Exception;
  }

  private static final class Result {
    private final List<String> names = new ArrayList<>();
    private int denied;
    private int missing;
    private int empty;
  }

  private Result consume(List<Path> sources, Set<Path> deniedPaths,
      boolean currentLocal, Change change) throws Exception {
    Object proxy = reader.getClient().getNamenode();
    RemoteIterator<PartialListing<FileStatus>> iterator = reader.batchedListStatusIterator(sources);
    Result result = new Result();
    int parts = 0;
    while (iterator.hasNext()) {
      PartialListing<FileStatus> part = iterator.next();
      fixture.assertReaderTarget(reader,
          parts == 0 ? (readable ? 2 : 0) : (readable && currentLocal ? 2 : 1));
      try {
        List<FileStatus> entries = part.get();
        if (entries.isEmpty()) {
          assertEquals(EMPTY, part.getListedPath());
          result.empty++;
        }
        for (FileStatus status : entries) {
          assertEquals(64, status.getLen());
          result.names.add(status.getPath().toUri().getPath());
        }
      } catch (AccessControlException denied) {
        assertTrue(deniedPaths.contains(part.getListedPath()));
        assertTrue(denied.getMessage().contains("user=batched-reader"));
        result.denied++;
      } catch (FileNotFoundException missing) {
        assertEquals(MISSING, part.getListedPath());
        result.missing++;
      }
      parts++;
      if (parts == 1) {
        assertEquals(2, result.names.size());
        change.apply();
      }
    }
    assertThrows(java.util.NoSuchElementException.class, iterator::next);
    assertSame(proxy, reader.getClient().getNamenode());
    assertEquals(1, result.missing);
    assertEquals(1, result.empty);
    return result;
  }

  private static void addNames(List<String> names, Path parent, int count) {
    for (int i = 0; i < count; i++) {
      names.add(file(parent, i).toString());
    }
  }

  private void assertMask(boolean currentLocal) throws Exception {
    seed(3, false);
    administrator.setAcl(A, accessAcl(true, true));
    synchronizeInitial();
    Result result = consume(List.of(A, B, A, MISSING, EMPTY, file(A, 0)),
        Set.of(A, file(A, 0)), currentLocal, () -> {
          fixture.switchActive(currentLocal, false);
          cluster.getNameNode(1).getRpcServer().setAcl(A.toString(), accessAcl(true, false));
          long required = finishBoundary(currentLocal);
          assertEquals(FsAction.READ_EXECUTE, named(0, A, AclEntryScope.ACCESS));
          assertEquals(FsAction.READ_EXECUTE, named(1, A, AclEntryScope.ACCESS));
          assertEquals(FsAction.READ_EXECUTE,
              permission(0, A, AclEntryScope.ACCESS, AclEntryType.MASK, null));
          assertEquals(FsAction.NONE,
              permission(1, A, AclEntryScope.ACCESS, AclEntryType.MASK, null));
          assertEquals((short) 0750, mode(0, A));
          assertEquals((short) 0700, mode(1, A));
          assertEquals(readable && currentLocal ? FsAction.NONE : FsAction.READ_EXECUTE,
              permission(2, A, AclEntryScope.ACCESS, AclEntryType.MASK, null));
          System.out.println("ACL_MASK_BOUNDARY required=" + required
              + " namedGrantUnchanged=true oldMask=rx activeMask=none");
        });
    List<String> expected = new ArrayList<>();
    addNames(expected, A, 2);
    addNames(expected, B, 3);
    assertEquals(expected, result.names);
    assertEquals(3, result.denied);
    System.out.println("ACL_MASK_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " namedGrantUnchanged=true denied=3 allowedBefore=2 otherAllowed=3"
        + " sameReaderAndIterator=true roleChange=0to1");
  }

  private void assertDefaults(boolean currentLocal) throws Exception {
    seed(2, true);
    synchronizeInitial();
    Result result = consume(List.of(A, B, MISSING, EMPTY), Set.of(), currentLocal, () -> {
      fixture.switchActive(currentLocal, false);
      cluster.getNameNode(1).getRpcServer().modifyAclEntries(B.toString(), defaults(false));
      write(file(B, 2), 2);
      long required = finishBoundary(currentLocal);
      assertEquals(FsAction.READ_EXECUTE, named(0, B, AclEntryScope.DEFAULT));
      assertEquals(FsAction.NONE, named(1, B, AclEntryScope.DEFAULT));
      assertNull(cluster.getNamesystem(0).getFSDirectory().getINode(file(B, 2).toString()));
      assertEquals(FsAction.READ_EXECUTE, named(1, file(B, 0), AclEntryScope.ACCESS));
      assertEquals(FsAction.NONE, named(1, file(B, 2), AclEntryScope.ACCESS));
      assertEquals((short) 0640, mode(1, file(B, 0)));
      assertEquals((short) 0640, mode(1, file(B, 2)));
      if (readable && currentLocal) {
        assertEquals(FsAction.NONE, named(2, file(B, 2), AclEntryScope.ACCESS));
      } else {
        assertNull(cluster.getNamesystem(2).getFSDirectory().getINode(file(B, 2).toString()));
      }
      System.out.println("ACL_DEFAULT_BOUNDARY required=" + required
          + " oldChildGrantRetained=true newChildDenied=true fileModesEqual0640=true");
    });
    List<String> expected = new ArrayList<>();
    addNames(expected, A, 7);
    addNames(expected, B, 3);
    assertEquals(expected, result.names);
    assertEquals(0, result.denied);
    for (int i = 0; i < 2; i++) {
      assertArrayEquals(TestStandbyReadReplicaPagination.contents(i),
          DFSTestUtil.readFileBuffer(reader, file(B, i)));
    }
    assertThrows(AccessControlException.class,
        () -> DFSTestUtil.readFileBuffer(reader, file(B, 2)));
    System.out.println("ACL_DEFAULT_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " metadataEntries=10 oldChildrenReadable=true newChildOpenDenied=true"
        + " noRetroactiveInheritance=true sameReaderAndIterator=true roleChange=0to1");
  }

  private void assertSnapshot(boolean currentLocal) throws Exception {
    seed(3, false);
    administrator.setAcl(A, accessAcl(true, true));
    administrator.allowSnapshot(A);
    Path snapshot = administrator.createSnapshot(A, "acl-before");
    synchronizeInitial();
    Result result = consume(List.of(snapshot, A, B, MISSING, EMPTY, snapshot, file(A, 0)),
        Set.of(A, file(A, 0)), currentLocal, () -> {
          fixture.switchActive(currentLocal, false);
          cluster.getNameNode(1).getRpcServer().setAcl(A.toString(), accessAcl(false, true));
          long required = finishBoundary(currentLocal);
          assertEquals(FsAction.READ_EXECUTE, named(0, A, AclEntryScope.ACCESS));
          assertEquals(FsAction.NONE, named(1, A, AclEntryScope.ACCESS));
          assertEquals(readable && currentLocal ? FsAction.NONE : FsAction.READ_EXECUTE,
              named(2, A, AclEntryScope.ACCESS));
          assertTrue(cluster.getNameNode(1).getRpcServer().getAclStatus(snapshot.toString())
              .getEntries().stream().anyMatch(entry -> "batched-reader".equals(entry.getName())
                  && entry.getPermission() == FsAction.READ_EXECUTE));
          System.out.println("ACL_SNAPSHOT_BOUNDARY required=" + required
              + " liveDenied=true snapshotOriginalGrant=true");
        });
    List<String> expected = new ArrayList<>();
    addNames(expected, snapshot, 7);
    addNames(expected, B, 3);
    addNames(expected, snapshot, 7);
    assertEquals(expected, result.names);
    assertEquals(2, result.denied);
    assertThrows(AccessControlException.class, () -> reader.listStatus(A));
    for (int i = 0; i < 7; i++) {
      assertArrayEquals(TestStandbyReadReplicaPagination.contents(i),
          DFSTestUtil.readFileBuffer(reader, file(snapshot, i)));
    }
    System.out.println("ACL_SNAPSHOT_PROOF readable=" + readable + " localCurrent=" + currentLocal
        + " metadataOccurrences=17 liveDenied=2 snapshotFilesReadable=7"
        + " snapshotOriginalGrant=true sameReaderAndIterator=true roleChange=0to1");
  }
}
