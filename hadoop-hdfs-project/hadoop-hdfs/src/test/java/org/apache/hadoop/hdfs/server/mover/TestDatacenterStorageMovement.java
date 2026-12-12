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
package org.apache.hadoop.hdfs.server.mover;

import java.util.concurrent.Future;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil;
import org.apache.hadoop.ipc.RpcCallDeadline;
import java.io.IOException;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.NameNodeProxies;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferTestCase;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.StoragePolicySatisfierMode;
import org.apache.hadoop.hdfs.server.balancer.NameNodeConnector;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.namenode.sps.StoragePolicySatisfier;
import org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol;
import org.apache.hadoop.hdfs.server.sps.ExternalSPSContext;
import org.apache.hadoop.net.StaticMapping;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@Timeout(180)
public class TestDatacenterStorageMovement {
  @org.junit.jupiter.api.io.TempDir
  private java.nio.file.Path temporary;
  private long guardTimeoutMs = 5000;
  private MiniDFSCluster cluster;
  private DistributedFileSystem fs;
  private Configuration secureConfig;
  private Configuration conf;
  private StoragePolicySatisfier sps;
  private NameNodeConnector connector;
  private final Path file = new Path("/profiled");

  private void start(boolean sameDn, boolean external) throws Exception {
    start(sameDn, external, false);
  }

  private void start(boolean sameDn, boolean external, boolean ha) throws Exception {
    start(sameDn, external, ha, 1024);
  }

  private void start(boolean sameDn, boolean external, boolean ha, int fileBytes) throws Exception {
    start(sameDn, external, ha, fileBytes, null);
  }

  private void start(boolean sameDn, boolean external, boolean ha, int fileBytes,
      String[] racks) throws Exception {
    StaticMapping.resetMap();
    conf = secureConfig == null ? new HdfsConfiguration() : secureConfig;
    conf.setBoolean(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_ENABLED_KEY, true);
    conf.setLong(DFSConfigKeys.DFS_DATANODE_DATACENTER_MOVEMENT_GUARD_TIMEOUT_MS_KEY,
        guardTimeoutMs);
    conf.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    conf.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    conf.setBoolean(BlockPlacementPolicyDatacenter.RECORD_FILE_PROFILE_KEY, true);
    conf.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc1");
    conf.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY, 2);
    conf.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc2");
    conf.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY, "/rack1=dc1,/rack2=dc1,/rack3=dc2");
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, fileBytes);
    conf.setLong("dfs.namenode.fs-limits.min-block-size", 1024);
    conf.setLong(DFSConfigKeys.DFS_HEARTBEAT_INTERVAL_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_REDUNDANCY_INTERVAL_SECONDS_KEY, 1);
    conf.setInt(DFSConfigKeys.DFS_MOVER_RETRY_MAX_ATTEMPTS_KEY, 1);
    conf.setLong(DFSConfigKeys.DFS_SPS_DATANODE_CACHE_REFRESH_INTERVAL_MS, 1000);
    conf.setInt(DFSConfigKeys.DFS_STORAGE_POLICY_SATISFIER_RECHECK_TIMEOUT_MILLIS_KEY, 1000);
    conf.set(DFSConfigKeys.DFS_STORAGE_POLICY_SATISFIER_MODE_KEY,
        external ? "EXTERNAL" : "NONE");
    conf.setInt(DFSConfigKeys.DFS_HA_TAILEDITS_PERIOD_KEY, 1);
    conf.setBoolean(DFSConfigKeys.DFS_HA_STANDBY_CHECKPOINTS_KEY, false);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STATE_CONTEXT_ENABLED_KEY, true);
    conf.setBoolean(DFSConfigKeys.DFS_NAMENODE_STANDBY_READS_ENABLED_KEY, ha);
    StorageType[][] types = new StorageType[6][];
    for (int i = 0; i < types.length; i++) {
      types[i] = sameDn ? new StorageType[]{StorageType.DISK, StorageType.ARCHIVE}
          : new StorageType[]{i < 3 ? StorageType.DISK : StorageType.ARCHIVE};
    }
    MiniDFSCluster.Builder builder = new MiniDFSCluster.Builder(conf).numDataNodes(6)
        .storagesPerDatanode(sameDn ? 2 : 1).storageTypes(types)
        .racks(racks == null
            ? new String[]{"/rack1", "/rack2", "/rack3", "/rack1", "/rack2", "/rack3"} : racks)
        .hosts(new String[]{"storage-dn0", "storage-dn1", "storage-dn2", "storage-dn3",
            "storage-dn4", "storage-dn5"});
    if (ha) {
      builder.nnTopology(org.apache.hadoop.hdfs.MiniDFSNNTopology.simpleHATopology());
    }
    cluster = builder.build();
    if (ha) {
      cluster.transitionToActive(0);
    }
    cluster.waitActive();
    fs = cluster.getFileSystem(0);
    DFSTestUtil.createFile(fs, file, fileBytes, (short) 3, 151);
    cluster.triggerBlockReports();
    assertTrue(block().isProfileMovementRequired());
    assertTrue(fs.getClient().getLocatedFileInfo(file.toString(), false)
        .getLocatedBlocks().getLocatedBlocks().get(0).isProfileMovementRequired());
    assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
  }

  private LocatedBlock block() throws IOException {
    return block(file);
  }

  private LocatedBlock block(Path path) throws IOException {
    return fs.getClient().getLocatedBlocks(path.toString(), 0).getLocatedBlocks().get(0);
  }

  private Set<String> uuids() throws IOException {
    return Arrays.stream(block().getLocations()).map(DatanodeInfo::getDatanodeUuid)
        .collect(Collectors.toSet());
  }

  private void assertBytesAndGeography() throws Exception {
    LocatedBlock b = block();
    assertEquals(3, b.getLocations().length);
    assertEquals(2, Arrays.stream(b.getLocations())
        .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count());
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(151, 1024),
        DFSTestUtil.readFileBuffer(fs, file));
  }

  private void awaitArchive() throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        return block().getLocations().length == 3 && Arrays.stream(block().getStorageTypes())
            .allMatch(type -> type == StorageType.ARCHIVE);
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 45000);
    assertBytesAndGeography();
    if (sps != null) {
      awaitSpsHintRemoved();
    }
  }

  private void awaitSpsHintRemoved() throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        return !fs.listXAttrs(file).contains(HdfsServerConstants.XATTR_SATISFY_STORAGE_POLICY);
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 15000);
  }

  private int runMover(boolean enabled) throws Exception {
    Configuration client = new Configuration(cluster.getConfiguration(0));
    client.setBoolean(NameNodeConnector.MOVER_PROFILE_MOVEMENT_ENABLED_KEY, enabled);
    return ToolRunner.run(client, new Mover.Cli(), new String[]{"-p", file.toString()});
  }

  @Test
  public void testMoverRequiresOptInThenMovesWithinDataNode() throws Exception {
    start(true, false);
    Set<String> before = uuids();
    fs.setStoragePolicy(file, "COLD");
    assertNotEquals(0, runMover(false));
    assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
    assertEquals(0, runMover(true));
    awaitArchive();
    assertEquals(before, uuids());
  }

  @Test
  public void testMoverTransfersBetweenDataNodesInSameDatacenters() throws Exception {
    start(false, false);
    Set<String> before = uuids();
    fs.setStoragePolicy(file, "COLD");
    assertEquals(0, runMover(true));
    awaitArchive();
    assertTrue(java.util.Collections.disjoint(before, uuids()));
  }

  private static final class SecureMovementConfig extends SaslDataTransferTestCase {
    Configuration create() throws Exception {
      var result = createSecureConfig("privacy");
      result.set("hadoop.rpc.protection", "privacy");
      return result;
    }
  }

  @Test
  public void testSecureMoverTransfersBetweenDataNodesPreservingDatacenters() throws Exception {
    assertSecureMovement(false);
  }

  @Test
  public void testSecureSpsTransfersBetweenDataNodesPreservingDatacenters() throws Exception {
    assertSecureMovement(true);
  }

  private void assertSecureMovement(boolean externalSps) throws Exception {
    try {
      SaslDataTransferTestCase.initKdc();
      secureConfig = new SecureMovementConfig().create();
      UserGroupInformation.setConfiguration(secureConfig);
      UserGroupInformation.loginUserFromKeytab(SaslDataTransferTestCase.getHdfsPrincipal(),
          SaslDataTransferTestCase.getHdfsKeytab());
      assertTrue(UserGroupInformation.isSecurityEnabled());
      start(false, externalSps);
      Set<String> before = uuids();
      fs.setStoragePolicy(file, "COLD");
      if (externalSps) {
        startSps(true);
        sps.start(StoragePolicySatisfierMode.EXTERNAL);
        fs.satisfyStoragePolicy(file);
      } else {
        assertEquals(0, runMover(true));
      }
      awaitArchive();
      assertTrue(java.util.Collections.disjoint(before, uuids()));
    } finally {
      try {
        stop();
      } finally {
        sps = null;
        connector = null;
        fs = null;
        cluster = null;
        UserGroupInformation.reset();
        SaslDataTransferTestCase.shutdownKdc();
      }
    }
  }

  @Test
  public void testUnawareReplaceBlockCannotCrossDatacenters() throws Exception {
    assertUnawareReplacement(false);
  }

  @Test
  public void testActualOldSenderCannotCrossDatacenters() throws Exception {
    org.apache.hadoop.hdfs.LegacyDatacenterProcess.baseline();
    assertUnawareReplacement(true);
  }

  private void assertUnawareReplacement(boolean legacy) throws Exception {
    start(false, false);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo remote = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(5).getDatanodeId()).build();
    Set<String> before = uuids();
    // Native REPLACE_BLOCK has no profile awareness field. The receiving DN guards it.
    replaceUnaware(legacy, original.getBlock(), source, remote,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
    cluster.triggerBlockReports();
    assertEquals(before, uuids());
    assertBytesAndGeography();
    DatanodeInfo local = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    replaceUnaware(legacy, original.getBlock(), source, local,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
    awaitReplaced(source, local);
  }

  private void awaitReplaced(DatanodeInfo source, DatanodeInfo local) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        return uuids().size() == 3 && uuids().contains(local.getDatanodeUuid())
            && !uuids().contains(source.getDatanodeUuid());
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 45000);
    assertBytesAndGeography();
  }

  private void replaceUnaware(boolean legacy, ExtendedBlock block, DatanodeInfo source,
      DatanodeInfo target, org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status status)
      throws Exception {
    if (!legacy) {
      assertTrue(DFSTestUtil.replaceBlock(block, source, source, target, StorageType.ARCHIVE,
          status));
      return;
    }
    java.util.Base64.Encoder encoder = java.util.Base64.getEncoder();
    String output = org.apache.hadoop.hdfs.LegacyDatacenterProcess.run(
        LegacyDatacenterMovementProbe.class, temporary, Arrays.asList("wire", status.name(),
            encoder.encodeToString(PBHelperClient.convert(block).toByteArray()),
            encoder.encodeToString(PBHelperClient.convert(source).toByteArray()),
            encoder.encodeToString(PBHelperClient.convert(target).toByteArray())), 45);
    assertTrue(output.contains("LEGACY_LAYOUT=-67"), output);
    assertTrue(output.contains("OLD_REPLACE_STATUS=" + status), output);
  }

  @Test
  public void testActualOldMoverTransfersWithGuardedDataNodes() throws Exception {
    org.apache.hadoop.hdfs.LegacyDatacenterProcess.baseline();
    start(false, false);
    fs.setStoragePolicy(file, "COLD");
    Configuration client = new Configuration(cluster.getConfiguration(0));
    client.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDefault.class,
        BlockPlacementPolicy.class);
    java.nio.file.Path config = temporary.resolve("old-mover.xml");
    try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(config)) {
      client.writeXml(out);
    }
    String output = org.apache.hadoop.hdfs.LegacyDatacenterProcess.run(
        LegacyDatacenterMovementProbe.class, temporary,
        Arrays.asList("mover", config.toString(), file.toString(), "0"), 90);
    assertTrue(output.contains("OLD_MOVER_EXIT=0"), output);
    awaitArchive();
  }

  @Test
  public void testActualOldSenderFailsClosedWithoutActiveThenRetriesAfterFailover()
      throws Exception {
    org.apache.hadoop.hdfs.LegacyDatacenterProcess.baseline();
    start(false, false, true);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo target = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    Set<String> before = uuids();
    org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
        cluster.getNameNode(0), cluster.getNameNode(1));
    cluster.transitionToStandby(0);
    cluster.triggerHeartbeats();
    replaceUnaware(true, original.getBlock(), source, target,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
    cluster.transitionToActive(1);
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    fs.close();
    fs = cluster.getFileSystem(1);
    assertEquals(before, uuids());
    assertBytesAndGeography();
    replaceUnaware(true, original.getBlock(), source, target,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
    awaitReplaced(source, target);
  }

  @Test
  public void testLateGuardGrantCannotStartCrossDataNodeTransfer() throws Exception {
    assertLateGuardGrantDoesNotMove(false);
  }

  @Test
  public void testLateGuardGrantCannotStartLocalStorageMove() throws Exception {
    assertLateGuardGrantDoesNotMove(true);
  }

  private void assertLateGuardGrantDoesNotMove(boolean sameDn) throws Exception {
    guardTimeoutMs = 500;
    start(sameDn, false);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> sameDn ? node.getNetworkLocation().matches("/rack[12]")
            : node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo target = sameDn ? source : new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(target.getDatanodeUuid())).findFirst()
        .orElseThrow();
    Set<String> before = uuids();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch returned = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector previous =
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.instance;
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.instance =
        new org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector() {
          @Override
          public void beforeDatacenterMovementAdmission() throws IOException {
            if (!once.compareAndSet(true, false)) {
              return;
            }
            entered.countDown();
            try {
              if (!release.await(15, TimeUnit.SECONDS)) {
                throw new IOException("Test did not release delayed movement authorization");
              }
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IOException(interrupted);
            } finally {
              returned.countDown();
            }
          }
        };
    try {
      long cancelled = org.apache.hadoop.ipc.RpcCallDeadline.getMetrics().getCancelledPendingRpcs();
      long started = System.nanoTime();
      replaceUnaware(false, original.getBlock(), source, target,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
      long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
      assertTrue(elapsed < 4000, "Guard wait took " + elapsed + " ms");
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      assertEquals(1, returned.getCount(), "NN handler should still be delayed");
      assertTrue(RpcCallDeadline.getMetrics().getCancelledPendingRpcs() > cancelled);
      // Peer traffic must succeed while the cancelled request's handler is still blocked.
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      assertEquals(before, uuids());
      assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
      if (!sameDn) {
        assertFalse(targetDn.getFSDataset().contains(original.getBlock()));
      }
      release.countDown();
      assertTrue(returned.await(3, TimeUnit.SECONDS));
      GenericTestUtils.waitFor(() ->
          org.apache.hadoop.ipc.RpcCallDeadline.getMetrics().getActiveWorkers() == 0,
          10, 3000);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      assertEquals(before, uuids());
      assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
      if (!sameDn) {
        assertFalse(targetDn.getFSDataset().contains(original.getBlock()));
      }
      assertEquals(0, RpcCallDeadline.getMetrics().getPendingCancellationRegistrations());
      assertBytesAndGeography();
      System.out.println("GUARD_DEADLINE_REJECTED sameDN=" + sameDn + " elapsedMs=" + elapsed);
    } finally {
      release.countDown();
      org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.instance = previous;
    }
    // A fresh request must be permitted after the delayed response, without restarting DN or NN.
    replaceUnaware(false, original.getBlock(), source, target,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
    if (!sameDn) {
      awaitReplaced(source, target);
    } else {
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerBlockReports();
          LocatedBlock current = block();
          for (int i = 0; i < current.getLocations().length; i++) {
            if (current.getLocations()[i].getDatanodeUuid().equals(target.getDatanodeUuid())) {
              return current.getStorageTypes()[i] == StorageType.ARCHIVE;
            }
          }
          return false;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 15000);
      assertEquals(before, uuids());
      assertBytesAndGeography();
    }
  }

  @Test
  public void testOldGrantCrossDnSurvivesUnchangedBlockFailover() throws Exception {
    assertOldGrantAcrossFailover(false, false);
  }

  @Test
  public void testOldGrantSameDnSurvivesUnchangedBlockFailover() throws Exception {
    assertOldGrantAcrossFailover(true, false);
  }

  @Test
  public void testOldGrantCrossDnRejectsChangedBlockAfterFailover() throws Exception {
    assertOldGrantAcrossFailover(false, true);
  }

  @Test
  public void testOldGrantSameDnRejectsChangedBlockAfterFailover() throws Exception {
    assertOldGrantAcrossFailover(true, true);
  }

  @Test
  public void testDelayedPositiveReplySameDnUnchangedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(true, false, true);
  }

  @Test
  public void testDelayedPositiveReplyCrossDnUnchangedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(false, false, true);
  }

  @Test
  public void testDelayedPositiveReplySameDnChangedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(true, true, true);
  }

  @Test
  public void testDelayedPositiveReplyCrossDnChangedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(false, true, true);
  }

  private void awaitMovementRelease(CountDownLatch release) throws IOException {
    try {
      if (!release.await(40, TimeUnit.SECONDS)) {
        throw new IOException("Test did not release movement permission");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    }
  }

  private void assertOldGrantAcrossFailover(boolean sameDn, boolean truncate) throws Exception {
    assertOldGrantAcrossFailover(sameDn, truncate, false);
  }

  @Test
  public void testExpiredPositiveReplySameDnCannotStartAfterFailover() throws Exception {
    assertOldGrantAcrossFailover(true, false, true, true);
  }

  @Test
  public void testExpiredPositiveReplyCrossDnCannotStartAfterFailover() throws Exception {
    assertOldGrantAcrossFailover(false, false, true, true);
  }

  private void assertOldGrantAcrossFailover(boolean sameDn, boolean truncate,
      boolean delayedReply) throws Exception {
    assertOldGrantAcrossFailover(sameDn, truncate, delayedReply, false);
  }

  @Test
  public void testConstructedSenderUnchangedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(false, false, false, false, true);
  }

  @Test
  public void testConstructedSenderTruncatedAcrossFailover() throws Exception {
    assertOldGrantAcrossFailover(false, true, false, false, true);
  }

  private void assertOldGrantAcrossFailover(boolean sameDn, boolean truncate,
      boolean delayedReply, boolean expiredReply) throws Exception {
    assertOldGrantAcrossFailover(sameDn, truncate, delayedReply, expiredReply, false);
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertOldGrantAcrossFailover(boolean sameDn, boolean truncate,
      boolean delayedReply, boolean expiredReply, boolean senderConstructed) throws Exception {
    if (delayedReply) {
      guardTimeoutMs = expiredReply ? 500 : 30000;
    }
    start(sameDn, false, true);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> sameDn ? node.getNetworkLocation().matches("/rack[12]")
            : node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo target = sameDn ? source : new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(target.getDatanodeUuid())).findFirst()
        .orElseThrow();
    org.apache.hadoop.hdfs.server.datanode.DataNode sourceDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(source.getDatanodeUuid())).findFirst()
        .orElseThrow();
    Set<String> before = uuids();
    CountDownLatch admitted = new CountDownLatch(1);
    CountDownLatch received = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previous =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector previousNn =
        org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.getInstance();
    org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.instance =
        new org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector() {
          @Override
          public void afterDatacenterMovementAdmission(ExtendedBlock requested, boolean allowed)
              throws IOException {
            if (!delayedReply || requested.getBlockId() != original.getBlock().getBlockId()
                || !once.compareAndSet(true, false)) {
              return;
            }
            if (!allowed) {
              throw new IOException("Test needs an actual positive old-NN reply");
            }
            admitted.countDown();
            awaitMovementRelease(release);
          }
        };
    java.util.concurrent.ExecutorService worker =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void afterDatacenterMovementAdmission(ExtendedBlock requested) throws IOException {
            if (requested.getBlockId() != original.getBlock().getBlockId()) {
              return;
            }
            received.countDown();
            if (delayedReply || senderConstructed || !once.compareAndSet(true, false)) {
              return;
            }
            admitted.countDown();
            awaitMovementRelease(release);
          }

          @Override
          public void afterCopyBlockSenderCreated(ExtendedBlock requested) throws IOException {
            if (!senderConstructed || requested.getBlockId() != original.getBlock().getBlockId()
                || !once.compareAndSet(true, false)) {
              return;
            }
            admitted.countDown();
            awaitMovementRelease(release);
          }
        });
    try {
      java.util.concurrent.Future<?> pending = worker.submit(() -> {
        try {
          replaceUnaware(false, original.getBlock(), source, target, truncate || expiredReply
              ? org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR
              : org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      });
      assertTrue(admitted.await(10, TimeUnit.SECONDS));
      assertFalse(pending.isDone());
      if (delayedReply) {
        assertEquals(1, received.getCount(), "Positive RPC result must still be withheld");
        assertTrue(org.apache.hadoop.ipc.RpcCallDeadline.getMetrics().getActiveWorkers() > 0);
      }
      if (expiredReply) {
        pending.get(10, TimeUnit.SECONDS);
            // Actual ERROR response while the positive handler is held.
        assertEquals(1, received.getCount());
      }
      assertEquals(before, uuids());
      assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
      if (!sameDn) {
        assertFalse(targetDn.getFSDataset().contains(original.getBlock()));
      }
      org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
          cluster.getNameNode(0), cluster.getNameNode(1));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      fs.close();
      fs = cluster.getFileSystem(1);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      if (truncate) {
        fs.truncate(file, 512);
        GenericTestUtils.waitFor(() -> {
          try {
            return fs.isFileClosed(file) && fs.getFileStatus(file).getLen() == 512;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 50, 15000);
        assertEquals(original.getBlock().getBlockId(), block().getBlock().getBlockId());
        assertNotEquals(original.getBlock().getGenerationStamp(),
            block().getBlock().getGenerationStamp());
      }
      assertEquals(org.apache.hadoop.ha.HAServiceProtocol.HAServiceState.STANDBY,
          cluster.getNameNodeRpc(0).getHAServiceState());
      assertEquals(org.apache.hadoop.ha.HAServiceProtocol.HAServiceState.ACTIVE,
          cluster.getNameNodeRpc(1).getHAServiceState());
      if (delayedReply) {
        assertEquals(1, received.getCount());
      }
      release.countDown();
      pending.get(20, TimeUnit.SECONDS);
      assertEquals(expiredReply ? 1 : 0, received.getCount());
      if (expiredReply) {
        GenericTestUtils.waitFor(() ->
            org.apache.hadoop.ipc.RpcCallDeadline.getMetrics().getActiveWorkers() == 0,
            10, 3000);
      }
      if (truncate || expiredReply) {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        assertEquals(before, uuids());
        assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
        assertTrue(sourceDn.getFSDataset().isValidBlock(block().getBlock()));
        try (java.io.InputStream input =
            sourceDn.getFSDataset().getBlockInputStream(block().getBlock(), 0)) {
          byte[] expectedSource = DFSTestUtil.calculateFileContentsFromSeed(151, 1024);
          assertArrayEquals(truncate ? Arrays.copyOf(expectedSource, 512) : expectedSource,
              input.readAllBytes());
        }
        if (!sameDn) {
          assertFalse(targetDn.getFSDataset().contains(original.getBlock()));
        }
        // A fresh permission for the new generation must work without restarting any daemon.
        replaceUnaware(false, block().getBlock(), source, target,
            org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
      }
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          LocatedBlock current = block();
          if (current.getLocations().length != 3) {
            return false;
          }
          for (int i = 0; i < current.getLocations().length; i++) {
            if (current.getLocations()[i].getDatanodeUuid().equals(target.getDatanodeUuid())
                && current.getStorageTypes()[i] == StorageType.ARCHIVE) {
              return sameDn || !uuids().contains(source.getDatanodeUuid());
            }
          }
          return false;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      assertEquals(2, Arrays.stream(block().getLocations())
          .filter(node -> node.getNetworkLocation().matches("/rack[12]")).count());
      byte[] expected = DFSTestUtil.calculateFileContentsFromSeed(151, 1024);
      assertArrayEquals(truncate ? Arrays.copyOf(expected, 512) : expected,
          DFSTestUtil.readFileBuffer(fs, file));
      if (sameDn) {
        assertEquals(before, uuids());
      }
      System.out.println("OLD_GRANT_FAILOVER sameDN=" + sameDn + " truncate=" + truncate
          + " delayedPositiveReply=" + delayedReply + " expiredReply=" + expiredReply
          + " senderConstructed=" + senderConstructed
          + " oldGeneration=" + original.getBlock().getGenerationStamp()
          + " newGeneration=" + block().getBlock().getGenerationStamp()
          + " bytesVerified=true replicas=3 primaryReplicas=2 freshTransfer=true");
    } finally {
      release.countDown();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
      org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerFaultInjector.instance = previousNn;
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(20, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDeleteRecreateSameDnOldGrantCannotAffectNewIdentity() throws Exception {
    assertDeleteRecreateAfterGrant(true);
  }

  @Test
  public void testDeleteRecreateCrossDnOldGrantCannotAffectNewIdentity() throws Exception {
    assertDeleteRecreateAfterGrant(false);
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertDeleteRecreateAfterGrant(boolean sameDn) throws Exception {
    start(sameDn, false, true);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    long oldInode = fs.getClient().getFileInfo(file.toString()).getFileId();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> sameDn ? node.getNetworkLocation().matches("/rack[12]")
            : node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo target = sameDn ? source : new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(target.getDatanodeUuid())).findFirst()
        .orElseThrow();
    org.apache.hadoop.hdfs.server.datanode.DataNode sourceDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(source.getDatanodeUuid())).findFirst()
        .orElseThrow();
    java.util.List<java.nio.file.Path> oldFiles = new java.util.ArrayList<>();
    for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
      if (dn.getFSDataset().contains(original.getBlock())) {
        oldFiles.add(java.nio.file.Paths.get(
            dn.getFSDataset().getBlockLocalPathInfo(original.getBlock()).getBlockPath()));
      }
    }
    CountDownLatch admitted = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch allowDeletion = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previous =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    java.util.concurrent.ExecutorService worker =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void afterDatacenterMovementAdmission(ExtendedBlock requested) throws IOException {
            if (requested.getBlockId() != original.getBlock().getBlockId()
                || !once.compareAndSet(true, false)) {
              return;
            }
            admitted.countDown();
            awaitMovementRelease(release);
          }

          @Override
          public void delayDeleteReplica() {
            try {
              awaitMovementRelease(allowDeletion);
            } catch (IOException failure) {
              throw new IllegalStateException(failure);
            }
          }
        });
    try {
      java.util.concurrent.Future<?> pending = worker.submit(() -> {
        try {
          replaceUnaware(false, original.getBlock(), source, target,
              org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      });
      assertTrue(admitted.await(10, TimeUnit.SECONDS));
      assertFalse(pending.isDone());
      org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
          cluster.getNameNode(0), cluster.getNameNode(1));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      fs.close();
      fs = cluster.getFileSystem(1);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      assertTrue(fs.delete(file, false));
      DFSTestUtil.createFile(fs, file, 1024, (short) 3, 987);
      cluster.triggerBlockReports();
      long newInode = fs.getClient().getFileInfo(file.toString()).getFileId();
      LocatedBlock recreated = block();
      assertNotEquals(oldInode, newInode);
      assertNotEquals(original.getBlock().getBlockId(), recreated.getBlock().getBlockId());
      assertTrue(recreated.isProfileMovementRequired());
      Set<String> newLocations = uuids();
      byte[] expected = DFSTestUtil.calculateFileContentsFromSeed(987, 1024);
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
      assertTrue(sourceDn.getFSDataset().isValidBlock(original.getBlock()),
          "Keep the obsolete source readable to exercise actual orphan completion");
      release.countDown();
      pending.get(20, TimeUnit.SECONDS);
      assertTrue(targetDn.getFSDataset().isValidBlock(original.getBlock()));
      oldFiles.add(java.nio.file.Paths.get(
          targetDn.getFSDataset().getBlockLocalPathInfo(original.getBlock()).getBlockPath()));
      try (java.io.InputStream input =
          targetDn.getFSDataset().getBlockInputStream(original.getBlock(), 0)) {
        assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(151, 1024),
            input.readAllBytes());
      }
      assertEquals(newInode, fs.getClient().getFileInfo(file.toString()).getFileId());
      assertEquals(recreated.getBlock(), block().getBlock());
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
      allowDeletion.countDown();
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerBlockReports();
          org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.computeAllPendingWork(
              cluster.getNamesystem(1).getBlockManager());
          cluster.triggerHeartbeats();
          cluster.triggerDeletionReports();
          return cluster.getDataNodes().stream()
              .noneMatch(dn -> dn.getFSDataset().contains(original.getBlock()))
              && oldFiles.stream().noneMatch(java.nio.file.Files::exists);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      assertNull(cluster.getNamesystem(1).getBlockManager().getStoredBlock(original.getBlock()
          .getLocalBlock()));
      assertEquals(newLocations, uuids());
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
      fs.setStoragePolicy(file, "COLD");
      DatanodeInfo freshSource = Arrays.stream(block().getLocations())
          .filter(node -> sameDn ? node.getNetworkLocation().matches("/rack[12]")
            : node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
      DatanodeInfo freshTarget = sameDn ? freshSource : target;
      replaceUnaware(false, block().getBlock(), freshSource, freshTarget,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          LocatedBlock current = block();
          if (current.getLocations().length != 3) {
            return false;
          }
          for (int i = 0; i < current.getLocations().length; i++) {
            if (current.getLocations()[i].equals(freshTarget)
                && current.getStorageTypes()[i] == StorageType.ARCHIVE) {
              return sameDn || !uuids().contains(freshSource.getDatanodeUuid());
            }
          }
          return false;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      assertEquals(2, Arrays.stream(block().getLocations())
          .filter(node -> node.getNetworkLocation().matches("/rack[12]")).count());
      assertEquals(newInode, fs.getClient().getFileInfo(file.toString()).getFileId());
      assertEquals(recreated.getBlock(), block().getBlock());
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
      System.out.println("OLD_GRANT_RECREATE sameDN=" + sameDn + " oldInode=" + oldInode
          + " newInode=" + newInode + " oldBlock=" + original.getBlock().getBlockId()
          + " newBlock=" + recreated.getBlock().getBlockId()
          + " actualOrphanCopy=true orphanDiskCleanup=true newBytesVerified=true"
          + " replicas=3 primaryReplicas=2 freshTransfer=true");
    } finally {
      release.countDown();
      allowDeletion.countDown();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(20, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testPartialReceiverUnchangedAcrossFailover() throws Exception {
    assertPartialReceiverAcrossFailover(false);
  }

  @Test
  public void testPartialReceiverTruncatedAcrossFailover() throws Exception {
    assertPartialReceiverAcrossFailover(true);
  }

  private void assertPartialReceiverAcrossFailover(boolean truncate) throws Exception {
    int fileBytes = 1024 * 1024;
    start(false, false, true, fileBytes);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().get(3);
    org.apache.hadoop.hdfs.server.datanode.DataNode sourceDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(source.getDatanodeUuid())).findFirst()
        .orElseThrow();
    DatanodeInfo target = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(targetDn.getDatanodeId()).build();
    Set<String> before = uuids();
    CountDownLatch sent = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    java.util.concurrent.atomic.AtomicLong sentOffset =
        new java.util.concurrent.atomic.AtomicLong();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previous =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    java.util.concurrent.ExecutorService worker =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void afterGuardedCopyPacketSent(ExtendedBlock requested,
              long offset) throws IOException {
            // Several packets avoid assuming that one buffered write already reached the receiver.
            if (requested.getBlockId() != original.getBlock().getBlockId() || offset < 65536
                || !once.compareAndSet(true, false)) {
              return;
            }
            sentOffset.set(offset);
            sent.countDown();
            awaitMovementRelease(release);
          }
        });
    try {
      java.util.concurrent.Future<?> pending = worker.submit(() -> {
        try {
          replaceUnaware(false, original.getBlock(), source, target, truncate
              ? org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR
              : org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      });
      assertTrue(sent.await(10, TimeUnit.SECONDS));
      GenericTestUtils.waitFor(() -> {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
            FsDatasetTestUtil.fetchReplicaInfo(
                targetDn.getFSDataset(), original.getBlock().getBlockPoolId(),
                original.getBlock().getBlockId());
        return replica != null && replica.getBytesOnDisk() > 0
            && replica.getBytesOnDisk() < fileBytes;
      }, 10, 5000);
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo partial =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              targetDn.getFSDataset(), original.getBlock().getBlockPoolId(),
              original.getBlock().getBlockId());
      assertEquals(org.apache.hadoop.hdfs.server.common.HdfsServerConstants.ReplicaState.TEMPORARY,
          partial.getState());
      long partialBytes = partial.getBytesOnDisk();
      java.nio.file.Path partialFile = java.nio.file.Paths.get(partial.getBlockURI());
      java.nio.file.Path partialMeta = java.nio.file.Paths.get(partial.getMetadataURI());
      assertTrue(java.nio.file.Files.size(partialFile) > 0);
      assertTrue(sentOffset.get() < fileBytes);
      assertFalse(pending.isDone());
      assertEquals(before, uuids());
      org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
          cluster.getNameNode(0), cluster.getNameNode(1));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      fs.close();
      fs = cluster.getFileSystem(1);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      if (truncate) {
        fs.truncate(file, fileBytes / 2);
        GenericTestUtils.waitFor(() -> {
          try {
            return fs.isFileClosed(file) && fs.getFileStatus(file).getLen() == fileBytes / 2;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 50, 15000);
        assertEquals(original.getBlock().getBlockId(), block().getBlock().getBlockId());
        assertNotEquals(original.getBlock().getGenerationStamp(),
            block().getBlock().getGenerationStamp());
      }
      release.countDown();
      pending.get(20, TimeUnit.SECONDS);
      byte[] expected = DFSTestUtil.calculateFileContentsFromSeed(151, fileBytes);
      if (truncate) {
        expected = Arrays.copyOf(expected, fileBytes / 2);
        GenericTestUtils.waitFor(() ->
            !targetDn.getFSDataset().contains(original.getBlock())
                && !java.nio.file.Files.exists(partialFile)
                && !java.nio.file.Files.exists(partialMeta),
            50, 15000);
        cluster.triggerBlockReports();
        assertEquals(before, uuids());
        assertTrue(sourceDn.getFSDataset().isValidBlock(block().getBlock()));
        try (java.io.InputStream input =
            sourceDn.getFSDataset().getBlockInputStream(block().getBlock(), 0)) {
          assertArrayEquals(expected, input.readAllBytes());
        }
        assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
        replaceUnaware(false, block().getBlock(), source, target,
            org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
      }
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          return block().getLocations().length == 3 && uuids().contains(target.getDatanodeUuid())
              && !uuids().contains(source.getDatanodeUuid());
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      assertEquals(2, Arrays.stream(block().getLocations())
          .filter(node -> node.getNetworkLocation().matches("/rack[12]")).count());
      assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
      assertTrue(targetDn.getFSDataset().isValidBlock(block().getBlock()));
      System.out.println("PARTIAL_RECEIVER_FAILOVER truncate=" + truncate + " sentOffset="
          + sentOffset.get()
          + " targetPartialBytes=" + partialBytes + " targetPartialDisk=true"
          + " temporaryCleanup=" + truncate + " bytesVerified=true replicas=3 primaryReplicas=2");
    } finally {
      release.countDown();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(20, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testSnapshotOwnedTransferAcrossFailoverAndTruncate() throws Exception {
    assertSnapshotOwnedTransfer(false);
  }

  @Test
  public void testSnapshotOwnedTransferAcrossFailoverAndRecreate() throws Exception {
    assertSnapshotOwnedTransfer(true);
  }

  private void awaitProfiledReplicas(Path path) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        LocatedBlock current = block(path);
        return current.getLocations().length == 3 && Arrays.stream(current.getLocations())
            .filter(node -> node.getNetworkLocation().matches("/rack[12]")).count() == 2;
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 30000);
    assertTrue(block(path).isProfileMovementRequired());
  }

  private void captureReplicaFiles(ExtendedBlock requested,
      java.util.List<java.nio.file.Path> paths) {
    for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
      org.apache.hadoop.hdfs.server.datanode.ReplicaInfo replica =
          org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
              dn.getFSDataset(), requested.getBlockPoolId(), requested.getBlockId());
      if (replica != null) {
        paths.add(java.nio.file.Paths.get(replica.getBlockURI()));
        paths.add(java.nio.file.Paths.get(replica.getMetadataURI()));
      }
    }
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertSnapshotOwnedTransfer(boolean recreate) throws Exception {
    int fileBytes = 1024 * 1024;
    start(false, false, true, fileBytes);
    fs.setStoragePolicy(file, "COLD");
    Path root = new Path("/");
    fs.allowSnapshot(root);
    fs.createSnapshot(root, "first");
    fs.createSnapshot(root, "last");
    Path first = new Path("/.snapshot/first/profiled");
    Path last = new Path("/.snapshot/last/profiled");
    LocatedBlock original = block();
    long oldInode = fs.getClient().getFileInfo(file.toString()).getFileId();
    byte[] originalBytes = DFSTestUtil.calculateFileContentsFromSeed(151, fileBytes);
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().get(3);
    org.apache.hadoop.hdfs.server.datanode.DataNode sourceDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(source.getDatanodeUuid())).findFirst()
        .orElseThrow();
    DatanodeInfo target = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(targetDn.getDatanodeId()).build();
    java.util.List<java.nio.file.Path> oldFiles = new java.util.ArrayList<>();
    captureReplicaFiles(original.getBlock(), oldFiles);
    CountDownLatch sent = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previous =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    java.util.concurrent.ExecutorService worker =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void afterGuardedCopyPacketSent(ExtendedBlock requested,
              long offset) throws IOException {
            if (requested.getBlockId() != original.getBlock().getBlockId() || offset < 65536
                || !once.compareAndSet(true, false)) {
              return;
            }
            sent.countDown();
            awaitMovementRelease(release);
          }
        });
    try {
      java.util.concurrent.Future<?> pending = worker.submit(() -> {
        try {
          replaceUnaware(false, original.getBlock(), source, target,
              org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
        } catch (Exception failure) {
          throw new RuntimeException(failure);
        }
      });
      assertTrue(sent.await(10, TimeUnit.SECONDS));
      GenericTestUtils.waitFor(() -> {
        org.apache.hadoop.hdfs.server.datanode.ReplicaInfo partial =
            FsDatasetTestUtil.fetchReplicaInfo(
                targetDn.getFSDataset(), original.getBlock().getBlockPoolId(),
                original.getBlock().getBlockId());
        return partial != null && partial.getBytesOnDisk() > 0
            && partial.getBytesOnDisk() < fileBytes;
      }, 10, 5000);
      assertFalse(pending.isDone());
      org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
          cluster.getNameNode(0), cluster.getNameNode(1));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      fs.close();
      fs = cluster.getFileSystem(1);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      byte[] currentBytes;
      if (recreate) {
        assertTrue(fs.delete(file, false));
        DFSTestUtil.createFile(fs, file, fileBytes, (short) 3, 987);
        currentBytes = DFSTestUtil.calculateFileContentsFromSeed(987, fileBytes);
        assertNotEquals(oldInode, fs.getClient().getFileInfo(file.toString()).getFileId());
      } else {
        fs.truncate(file, fileBytes / 2);
        GenericTestUtils.waitFor(() -> {
          try {
            return fs.isFileClosed(file) && fs.getFileStatus(file).getLen() == fileBytes / 2;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 50, 15000);
        currentBytes = Arrays.copyOf(originalBytes, fileBytes / 2);
        assertEquals(oldInode, fs.getClient().getFileInfo(file.toString()).getFileId());
      }
      awaitProfiledReplicas(file);
      ExtendedBlock currentBlock = new ExtendedBlock(block().getBlock());
      assertNotEquals(original.getBlock().getBlockId(), currentBlock.getBlockId());
      assertEquals(original.getBlock(), block(last).getBlock());
      Set<String> currentLocations = uuids();
      release.countDown();
      pending.get(20, TimeUnit.SECONDS);
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          LocatedBlock snapshot = block(last);
          Set<String> ids = Arrays.stream(snapshot.getLocations())
              .map(DatanodeInfo::getDatanodeUuid)
              .collect(Collectors.toSet());
          return ids.size() == 3 && ids.contains(target.getDatanodeUuid())
              && !ids.contains(source.getDatanodeUuid());
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      awaitProfiledReplicas(last);
      assertArrayEquals(originalBytes, DFSTestUtil.readFileBuffer(fs, first));
      assertArrayEquals(originalBytes, DFSTestUtil.readFileBuffer(fs, last));
      assertArrayEquals(currentBytes, DFSTestUtil.readFileBuffer(fs, file));
      assertEquals(currentLocations, uuids());
      captureReplicaFiles(original.getBlock(), oldFiles);
      DatanodeInfo snapshotSource = Arrays.stream(block(last).getLocations())
          .filter(node -> node.getNetworkLocation().matches("/rack[12]")).findFirst().orElseThrow();
      org.apache.hadoop.hdfs.server.datanode.DataNode remoteDn = cluster.getDataNodes().get(5);
      DatanodeInfo remote = new DatanodeInfo.DatanodeInfoBuilder().setNodeID(remoteDn
          .getDatanodeId()).build();
      replaceUnaware(false, block(last).getBlock(), snapshotSource, remote,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
      assertFalse(remoteDn.getFSDataset().contains(original.getBlock()));
      fs.deleteSnapshot(root, "first");
      assertFalse(fs.exists(first));
      awaitProfiledReplicas(last);
      assertNotNull(cluster.getNamesystem(1).getBlockManager().getStoredBlock(original.getBlock()
          .getLocalBlock()));
      assertTrue(targetDn.getFSDataset().isValidBlock(original.getBlock()));
      assertArrayEquals(originalBytes, DFSTestUtil.readFileBuffer(fs, last));
      assertEquals(currentBlock, block().getBlock());
      assertEquals(currentLocations, uuids());
      fs.deleteSnapshot(root, "last");
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerBlockReports();
          org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.computeAllPendingWork(
              cluster.getNamesystem(1).getBlockManager());
          cluster.triggerHeartbeats();
          cluster.triggerDeletionReports();
          return cluster.getDataNodes().stream().noneMatch(dn ->
              dn.getFSDataset().contains(original.getBlock()))
              && oldFiles.stream().noneMatch(java.nio.file.Files::exists);
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      assertNull(cluster.getNamesystem(1).getBlockManager().getStoredBlock(original.getBlock()
          .getLocalBlock()));
      assertEquals(currentBlock, block().getBlock());
      assertEquals(currentLocations, uuids());
      assertTrue(sourceDn.getFSDataset().isValidBlock(currentBlock));
      try (java.io.InputStream input = sourceDn.getFSDataset().getBlockInputStream(currentBlock,
          0)) {
        assertArrayEquals(currentBytes, input.readAllBytes());
      }
      assertArrayEquals(currentBytes, DFSTestUtil.readFileBuffer(fs, file));
      fs.setStoragePolicy(file, "COLD");
      DatanodeInfo freshSource = Arrays.stream(block().getLocations())
          .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
      replaceUnaware(false, currentBlock, freshSource, target,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          return uuids().size() == 3 && uuids().contains(target.getDatanodeUuid())
              && !uuids().contains(freshSource.getDatanodeUuid());
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      awaitProfiledReplicas(file);
      assertArrayEquals(currentBytes, DFSTestUtil.readFileBuffer(fs, file));
      System.out.println("SNAPSHOT_OWNED_FAILOVER recreate=" + recreate
          + " oldBlock=" + original.getBlock().getBlockId() + " currentBlock="
              + currentBlock.getBlockId()
          + " partialTarget=true snapshotBytes=true currentBytes=true crossDcDenied=true"
          + " firstDeleteRetains=true lastDeleteDiskCleanup=true replicas=3 primaryReplicas=2 "
          + "freshTransfer=true");
    } finally {
      release.countDown();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(20, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testConcurrentGrantsDifferentTargetsAcrossFailover() throws Exception {
    assertConcurrentGrantsAcrossFailover(false);
  }

  @org.junit.jupiter.api.RepeatedTest(5)
  public void testConcurrentGrantsSameTargetAcrossFailover() throws Exception {
    assertConcurrentGrantsAcrossFailover(true);
  }

  private org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status replaceStatus(
      ExtendedBlock requested, DatanodeInfo source, DatanodeInfo target) throws IOException {
    try (java.net.Socket socket = new java.net.Socket()) {
      socket.connect(org.apache.hadoop.net.NetUtils.createSocketAddr(target.getXferAddr()), 5000);
      socket.setSoTimeout(45000);
      java.io.DataOutputStream out = new java.io.DataOutputStream(socket.getOutputStream());
      new org.apache.hadoop.hdfs.protocol.datatransfer.Sender(out).replaceBlock(requested,
          StorageType.ARCHIVE,
          org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager.DUMMY_TOKEN,
          source.getDatanodeUuid(), source, null);
      out.flush();
      java.io.DataInputStream in = new java.io.DataInputStream(socket.getInputStream());
      org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto response;
      do {
        response = org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto
            .parseDelimitedFrom(in);
        if (response == null) {
          throw new IOException("Replace stream ended without a final status");
        }
      } while (response.getStatus()
          == org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.IN_PROGRESS);
      return response.getStatus();
    }
  }

  @Test
  public void testConcurrentGrantsDifferentTargetsTruncatedAcrossFailover() throws Exception {
    assertConcurrentGrantsAcrossFailover(false, true);
  }

  @Test
  public void testConcurrentGrantsSameTargetTruncatedAcrossFailover() throws Exception {
    assertConcurrentGrantsAcrossFailover(true, true);
  }

  private boolean noReplicaFiles(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      ExtendedBlock requested) throws IOException {
    if (dn.getFSDataset().contains(requested)
        || org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetTestUtil.fetchReplicaInfo(
            dn.getFSDataset(), requested.getBlockPoolId(), requested.getBlockId()) != null) {
      return false;
    }
    String name = requested.getLocalBlock().getBlockName();
    try (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences volumes =
        dn.getFSDataset().getFsVolumeReferences()) {
      for (org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi volume : volumes) {
        try (java.util.stream.Stream<java.nio.file.Path> paths =
            java.nio.file.Files.walk(java.nio.file.Paths.get(volume.getBaseURI()))) {
          if (paths.anyMatch(path -> path.getFileName().toString().equals(name)
              || path.getFileName().toString().startsWith(name + "_"))) {
            return false;
          }
        }
      }
    }
    return true;
  }

  private void assertNoReplicaFiles(org.apache.hadoop.hdfs.server.datanode.DataNode dn,
      ExtendedBlock requested) throws Exception {
    GenericTestUtils.waitFor(() -> {
      try {
        return noReplicaFiles(dn, requested);
      } catch (IOException failure) {
        throw new RuntimeException(failure);
      }
    }, 50, 15000);
  }

  private void assertConcurrentGrantsAcrossFailover(boolean sameTarget) throws Exception {
    assertConcurrentGrantsAcrossFailover(sameTarget, false);
  }

  // Keep the ordered setup, fault injection, verification and teardown together.
  @SuppressWarnings("checkstyle:MethodLength")
  private void assertConcurrentGrantsAcrossFailover(boolean sameTarget,
      boolean truncate) throws Exception {
    // Same-target case retains two primary copies on distinct hosts in rack1;
    // both source -> target permissions must preserve native rack diversity.
    start(false, false, true, 1024, sameTarget
        ? new String[]{"/rack1", "/rack1", "/rack3", "/rack1", "/rack1", "/rack3"} : null);
    // Do not let automatic reconstruction hide an unsafe double deletion.
    for (int i = 0; i < 2; i++) {
      org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.stopRedundancyThread(
          cluster.getNamesystem(i).getBlockManager());
    }
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    java.util.List<DatanodeInfo> sources = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().matches("/rack[12]"))
        .sorted(java.util.Comparator.comparing(DatanodeInfo::getNetworkLocation)
            .thenComparing(DatanodeInfo::getDatanodeUuid)).collect(Collectors.toList());
    assertEquals(2, sources.size());
    DatanodeInfo firstTarget = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    DatanodeInfo secondTarget = sameTarget ? firstTarget : new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(4).getDatanodeId()).build();
    Set<String> before = uuids();
    CountDownLatch admitted = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger admissionCount =
        new java.util.concurrent.atomic.AtomicInteger();
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector previous =
        org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.get();
    java.util.concurrent.ExecutorService workers =
        java.util.concurrent.Executors.newFixedThreadPool(2);
    org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(
        new org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector() {
          @Override
          public void afterDatacenterMovementAdmission(ExtendedBlock requested) throws IOException {
            if (requested.getBlockId() != original.getBlock().getBlockId()
                || admissionCount.incrementAndGet() > 2) {
              return;
            }
            admitted.countDown();
            awaitMovementRelease(release);
          }
        });
    try {
      Future<DataTransferProtos.Status> first =
          workers.submit(() -> replaceStatus(original.getBlock(), sources.get(0), firstTarget));
      Future<DataTransferProtos.Status> second =
          workers.submit(() -> replaceStatus(original.getBlock(), sources.get(1), secondTarget));
      assertTrue(admitted.await(10, TimeUnit.SECONDS),
          "Both actual positive permissions must precede failover");
      assertFalse(first.isDone());
      assertFalse(second.isDone());
      assertEquals(before, uuids());
      assertFalse(cluster.getDataNodes().get(3).getFSDataset().contains(original.getBlock()));
      assertFalse(cluster.getDataNodes().get(4).getFSDataset().contains(original.getBlock()));
      org.apache.hadoop.hdfs.server.namenode.ha.HATestUtil.waitForStandbyToCatchUp(
          cluster.getNameNode(0), cluster.getNameNode(1));
      cluster.transitionToStandby(0);
      cluster.transitionToActive(1);
      fs.close();
      fs = cluster.getFileSystem(1);
      cluster.triggerHeartbeats();
      cluster.triggerBlockReports();
      if (truncate) {
        fs.truncate(file, 512);
        GenericTestUtils.waitFor(() -> {
          try {
            return fs.isFileClosed(file) && fs.getFileStatus(file).getLen() == 512;
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 50, 15000);
        assertEquals(original.getBlock().getBlockId(), block().getBlock().getBlockId());
        assertNotEquals(original.getBlock().getGenerationStamp(),
            block().getBlock().getGenerationStamp());
        assertEquals(before, uuids());
      }
      release.countDown();
      org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status firstStatus =
          first.get(30, TimeUnit.SECONDS);
      org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status secondStatus =
          second.get(30, TimeUnit.SECONDS);
      if (truncate) {
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR,
            firstStatus);
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR,
            secondStatus);
        byte[] expected = Arrays.copyOf(DFSTestUtil.calculateFileContentsFromSeed(151, 1024), 512);
        cluster.triggerBlockReports();
        assertEquals(before, uuids());
        for (org.apache.hadoop.hdfs.server.datanode.DataNode dn : cluster.getDataNodes()) {
          if (before.contains(dn.getDatanodeUuid())) {
            assertTrue(dn.getFSDataset().isValidBlock(block().getBlock()));
            try (java.io.InputStream in = dn.getFSDataset().getBlockInputStream(block().getBlock(),
                0)) {
              assertArrayEquals(expected, in.readAllBytes());
            }
          }
        }
        assertNoReplicaFiles(cluster.getDataNodes().get(3), original.getBlock());
        assertNoReplicaFiles(cluster.getDataNodes().get(4), original.getBlock());
        assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
        ExtendedBlock current = new ExtendedBlock(block().getBlock());
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
            replaceStatus(current, sources.get(0), firstTarget));
        GenericTestUtils.waitFor(() -> {
          try {
            cluster.triggerBlockReports();
            BlockManagerTestUtil.computeInvalidationWork(
                cluster.getNamesystem(1).getBlockManager());
            cluster.triggerHeartbeats();
            cluster.triggerDeletionReports();
            return uuids().size() == 3 && uuids().contains(firstTarget.getDatanodeUuid())
                && !uuids().contains(sources.get(0).getDatanodeUuid());
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 30000);
        awaitProfiledReplicas(file);
        assertEquals(current, block().getBlock());
        assertArrayEquals(expected, DFSTestUtil.readFileBuffer(fs, file));
        assertTrue(cluster.getDataNodes().get(3).getFSDataset().isValidBlock(current));
        System.out.println("CONCURRENT_GRANTS_TRUNCATE sameTarget=" + sameTarget
            + " first=" + firstStatus + " second=" + secondStatus
            + " oldGeneration=" + original.getBlock().getGenerationStamp()
            + " currentGeneration=" + current.getGenerationStamp()
            + " reconstructionDisabled=true oldSourcesIntact=true targetDiskClean=true"
            + " bytesVerified=true replicas=3 primaryReplicas=2 freshTransfer=true");
        return;
      }
      long successes = java.util.stream.Stream.of(firstStatus, secondStatus)
          .filter(status -> status
          == org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS)
          .count();
      if (sameTarget) {
        assertTrue(successes <= 1);
        for (org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status status
            : Arrays.asList(firstStatus, secondStatus)) {
          assertTrue(status == DataTransferProtos.Status.SUCCESS
              || status == org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
        }
      } else {
        assertEquals(2, successes);
      }
      if (sameTarget) {
        assertTrue(firstStatus
            == org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR
            || secondStatus == DataTransferProtos.Status.ERROR);
      }
      GenericTestUtils.waitFor(() -> {
        try {
          cluster.triggerHeartbeats();
          cluster.triggerBlockReports();
          BlockManagerTestUtil.computeInvalidationWork(
              cluster.getNamesystem(1).getBlockManager());
          cluster.triggerDeletionReports();
          Set<String> current = uuids();
          if (current.size() != 3) {
            return false;
          }
          boolean targetAccepted = current.contains(firstTarget.getDatanodeUuid());
          if (!sameTarget && (!targetAccepted
              || !current.contains(secondTarget.getDatanodeUuid()))) {
            return false;
          }
          if (sameTarget && successes > 0 && !targetAccepted) {
            return false;
          }
          if (targetAccepted
              != cluster.getDataNodes().get(3).getFSDataset().isValidBlock(original.getBlock())) {
            return false;
          }
          long expectedSources = sameTarget ? (targetAccepted ? 1 : 2) : 0;
          long oldPrimary = sources.stream().filter(source ->
              current.contains(source.getDatanodeUuid())).count();
          long physical = cluster.getDataNodes().stream()
              .filter(dn -> sources.stream().anyMatch(source ->
              source.getDatanodeUuid().equals(dn.getDatanodeUuid())))
              .filter(dn -> dn.getFSDataset().isValidBlock(original.getBlock())).count();
          return oldPrimary == expectedSources && physical == expectedSources;
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }, 100, 30000);
      awaitProfiledReplicas(file);
      assertBytesAndGeography();
      boolean targetInitiallyAccepted = uuids().contains(firstTarget.getDatanodeUuid());
      long retainedOldSources = sources.stream().filter(source -> {
        try {
          return uuids().contains(source.getDatanodeUuid());
        } catch (IOException failure) {
          throw new RuntimeException(failure);
        }
      }).count();
      assertTrue(cluster.getDataNodes().get(2).getFSDataset().isValidBlock(original.getBlock()));
      if (!targetInitiallyAccepted) {
        assertNoReplicaFiles(cluster.getDataNodes().get(3), original.getBlock());
        assertEquals(before, uuids());
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
            replaceStatus(block().getBlock(), sources.get(0), firstTarget));
        GenericTestUtils.waitFor(() -> {
          try {
            cluster.triggerBlockReports();
            BlockManagerTestUtil.computeInvalidationWork(
                cluster.getNamesystem(1).getBlockManager());
            cluster.triggerHeartbeats();
            return uuids().size() == 3 && uuids().contains(firstTarget.getDatanodeUuid())
                && !uuids().contains(sources.get(0).getDatanodeUuid());
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 30000);
        awaitProfiledReplicas(file);
        assertBytesAndGeography();
      }
      try (java.io.InputStream in = cluster.getDataNodes().get(3).getFSDataset()
          .getBlockInputStream(original.getBlock(), 0)) {
        assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(151, 1024), in.readAllBytes());
      }
      if (sameTarget) {
        DatanodeInfo remaining = Arrays.stream(block().getLocations())
            .filter(node -> sources.stream().anyMatch(source ->
            source.getDatanodeUuid().equals(node.getDatanodeUuid())))
            .findFirst().orElseThrow();
        DatanodeInfo vacant = new DatanodeInfo.DatanodeInfoBuilder()
            .setNodeID(cluster.getDataNodes().get(4).getDatanodeId()).build();
        assertEquals(org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS,
            replaceStatus(block().getBlock(), remaining, vacant));
        GenericTestUtils.waitFor(() -> {
          try {
            cluster.triggerHeartbeats();
            cluster.triggerBlockReports();
            BlockManagerTestUtil.computeInvalidationWork(
                cluster.getNamesystem(1).getBlockManager());
            return uuids().size() == 3 && uuids().contains(vacant.getDatanodeUuid())
                && !uuids().contains(remaining.getDatanodeUuid());
          } catch (IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 100, 30000);
        awaitProfiledReplicas(file);
        assertBytesAndGeography();
      }
      assertEquals(original.getBlock(), block().getBlock());
      System.out.println("CONCURRENT_GRANTS_FAILOVER sameTarget=" + sameTarget
          + " first=" + firstStatus + " second=" + secondStatus + " successes=" + successes
          + " positivePermissions=2 reconstructionDisabled=true retainedOldSources="
              + retainedOldSources
          + " targetInitiallyAccepted=" + targetInitiallyAccepted
          + " collisionRetry=" + !targetInitiallyAccepted
          + " safeSourceDeletion=true targetBytes=true replicas=3 primaryReplicas=2"
          + " freshVacantTargetTransfer=" + sameTarget);
    } finally {
      release.countDown();
      org.apache.hadoop.hdfs.server.datanode.DataNodeFaultInjector.set(previous);
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(20, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testGuardFailsClosedWhileNameNodeRpcUnavailableThenRetries() throws Exception {
    guardTimeoutMs = 500;
    start(false, false);
    fs.setStoragePolicy(file, "COLD");
    LocatedBlock original = block();
    DatanodeInfo source = Arrays.stream(original.getLocations())
        .filter(node -> node.getNetworkLocation().equals("/rack1")).findFirst().orElseThrow();
    DatanodeInfo target = new DatanodeInfo.DatanodeInfoBuilder()
        .setNodeID(cluster.getDataNodes().get(3).getDatanodeId()).build();
    org.apache.hadoop.hdfs.server.datanode.DataNode targetDn = cluster.getDataNodes().get(3);
    org.apache.hadoop.hdfs.server.datanode.DataNode sourceDn = cluster.getDataNodes().stream()
        .filter(node -> node.getDatanodeUuid().equals(source.getDatanodeUuid())).findFirst()
        .orElseThrow();
    Set<String> before = uuids();
    fs.close();
    fs = null;
    cluster.shutdownNameNode(0);
    for (int attempt = 1; attempt <= 3; attempt++) {
      long start = System.nanoTime();
      replaceUnaware(false, original.getBlock(), source, target,
          org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.ERROR);
      long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
      assertTrue(elapsed < 4000, "Unavailable NN guard wait took " + elapsed + " ms");
      assertFalse(targetDn.getFSDataset().contains(original.getBlock()));
      assertTrue(sourceDn.getFSDataset().isValidBlock(original.getBlock()));
      try (java.io.InputStream input =
          sourceDn.getFSDataset().getBlockInputStream(original.getBlock(), 0)) {
        assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(151, 1024),
            input.readAllBytes());
      }
      System.out.println("GUARD_UNAVAILABLE_NN_REJECTED attempt=" + attempt + " elapsedMs="
          + elapsed);
    }
    cluster.restartNameNode(0);
    cluster.waitActive();
    cluster.triggerHeartbeats();
    cluster.triggerBlockReports();
    fs = cluster.getFileSystem(0);
    assertEquals(before, uuids());
    assertBytesAndGeography();
    GenericTestUtils.waitFor(() ->
        org.apache.hadoop.ipc.RpcCallDeadline.getMetrics().getActiveWorkers() == 0,
        10, 15000);
    assertEquals(0, RpcCallDeadline.getMetrics().getPendingCancellationRegistrations());
    replaceUnaware(false, original.getBlock(), source, target,
        org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS);
    awaitReplaced(source, target);
  }

  private java.util.List<MiniDFSCluster.DataNodeProperties> stopPrimaryArchiveTargets()
      throws Exception {
    java.util.List<MiniDFSCluster.DataNodeProperties> stopped = new java.util.ArrayList<>();
    for (int i = 4; i >= 3; i--) {
      String uuid = cluster.getDataNodes().get(i).getDatanodeUuid();
      DatanodeInfo node = Arrays.stream(fs.getDataNodeStats())
          .filter(dn -> dn.getDatanodeUuid().equals(uuid)).findFirst().orElseThrow();
      stopped.add(cluster.stopDataNode(i));
      org.apache.hadoop.hdfs.server.blockmanagement.BlockManagerTestUtil.noticeDeadDatanode(
          cluster.getNameNode(), node.getXferAddr());
    }
    return stopped;
  }

  @Test
  public void testMoverCannotReplacePrimaryCopiesWithRemoteArchiveCopies() throws Exception {
    start(false, false);
    stopPrimaryArchiveTargets();
    fs.setStoragePolicy(file, "COLD");
    assertNotEquals(0, runMover(true));
    assertBytesAndGeography();
    LocatedBlock b = block();
    for (int i = 0; i < b.getLocations().length; i++) {
      if (b.getLocations()[i].getNetworkLocation().matches("/rack[12]")) {
        assertEquals(StorageType.DISK, b.getStorageTypes()[i]);
      }
    }
  }

  @Test
  public void testSpsRetriesWhenPrimaryArchiveTargetsReturn() throws Exception {
    start(false, true);
    java.util.List<MiniDFSCluster.DataNodeProperties> stopped = stopPrimaryArchiveTargets();
    fs.setStoragePolicy(file, "COLD");
    startSps(true);
    sps.start(StoragePolicySatisfierMode.EXTERNAL);
    fs.satisfyStoragePolicy(file);
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        LocatedBlock b = block();
        return b.getLocations().length == 3 && Arrays.stream(b.getStorageTypes())
            .filter(t -> t == StorageType.ARCHIVE).count() == 1;
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 30000);
    assertBytesAndGeography();
    assertTrue(fs.listXAttrs(file).contains(HdfsServerConstants.XATTR_SATISFY_STORAGE_POLICY));
    for (MiniDFSCluster.DataNodeProperties properties : stopped) {
      assertTrue(cluster.restartDataNode(properties, true));
    }
    cluster.waitActive();
    awaitArchive();
  }

  private ExternalSPSContext startSps(boolean enabled) throws Exception {
    conf.setBoolean(NameNodeConnector.SPS_PROFILE_MOVEMENT_ENABLED_KEY, enabled);
    Configuration client = new Configuration(cluster.getConfiguration(0));
    client.setBoolean("fs.hdfs.impl.disable.cache", true);
    connector = new NameNodeConnector("profile-sps", fs.getUri(), null,
        new Path("/test-profile-sps.id"), java.util.Collections.emptyList(), client, 5);
    sps = new StoragePolicySatisfier(conf);
    ExternalSPSContext context = spy(new ExternalSPSContext(sps, connector));
    sps.init(context);
    return context;
  }

  @Test
  public void testSpsRejectsWithoutOptInAndRetriesAfterEnabling() throws Exception {
    start(true, true);
    Set<String> before = uuids();
    fs.setStoragePolicy(file, "COLD");
    ExternalSPSContext context = startSps(false);
    CountDownLatch rejected = new CountDownLatch(1);
    doAnswer(call -> {
      try {
        return call.callRealMethod();
      } finally {
        rejected.countDown();
      }
    }).when(context).getMovementConstraint(any(), any());
    sps.start(StoragePolicySatisfierMode.EXTERNAL);
    fs.satisfyStoragePolicy(file);
    assertTrue(rejected.await(15, TimeUnit.SECONDS));
    assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(t -> t == StorageType.DISK));
    assertTrue(fs.listXAttrs(file).contains(HdfsServerConstants.XATTR_SATISFY_STORAGE_POLICY));
    conf.setBoolean(NameNodeConnector.SPS_PROFILE_MOVEMENT_ENABLED_KEY, true);
    awaitArchive();
    assertEquals(before, uuids());
  }

  @Test
  public void testSpsTransfersBetweenDataNodesPreservingDatacenters() throws Exception {
    start(false, true);
    Set<String> before = uuids();
    fs.setStoragePolicy(file, "COLD");
    startSps(true);
    sps.start(StoragePolicySatisfierMode.EXTERNAL);
    fs.satisfyStoragePolicy(file);
    awaitArchive();
    assertTrue(java.util.Collections.disjoint(before, uuids()));
  }

  @Test
  public void testSpsKeepsSubmittedBlocksTrackedWhenAnotherLookupFails() throws Exception {
    start(false, true);
    DFSTestUtil.createFile(fs, file, 2048, (short) 3, 151);
    long secondBlock = fs.getClient().getLocatedBlocks(file.toString(), 0)
        .getLocatedBlocks().get(1).getBlock().getBlockId();
    fs.setStoragePolicy(file, "COLD");
    ExternalSPSContext context = startSps(true);
    java.util.concurrent.atomic.AtomicBoolean inject =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    doAnswer(call -> {
      LocatedBlock requested = call.getArgument(0);
      if (requested.getBlock().getBlockId() == secondBlock && inject.getAndSet(false)) {
        throw new IOException("Injected transient movement lookup failure");
      }
      return call.callRealMethod();
    }).when(context).getMovementConstraint(any(), any());
    sps.start(StoragePolicySatisfierMode.EXTERNAL);
    fs.satisfyStoragePolicy(file);
    GenericTestUtils.waitFor(() -> {
      try {
        cluster.triggerHeartbeats();
        cluster.triggerBlockReports();
        return fs.getClient().getLocatedBlocks(file.toString(), 0).getLocatedBlocks().stream()
            .allMatch(b -> b.getLocations().length == 3 && Arrays.stream(b.getStorageTypes())
                .allMatch(type -> type == StorageType.ARCHIVE));
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, 100, 45000);
    assertFalse(inject.get());
    for (LocatedBlock b : fs.getClient().getLocatedBlocks(file.toString(), 0).getLocatedBlocks()) {
      assertEquals(2, Arrays.stream(b.getLocations())
          .filter(dn -> dn.getNetworkLocation().matches("/rack[12]")).count());
    }
    assertArrayEquals(DFSTestUtil.calculateFileContentsFromSeed(151, 2048),
        DFSTestUtil.readFileBuffer(fs, file));
    awaitSpsHintRemoved();
  }

  @Test
  public void testSpsDoesNotResetFailureBudgetWithoutStorageProgress() throws Exception {
    start(false, true);
    fs.setStoragePolicy(file, "COLD");
    ExternalSPSContext context = startSps(true);
    doThrow(new IOException("Injected persistent constraint lookup failure"))
        .when(context).getMovementConstraint(any(), any());
    GenericTestUtils.LogCapturer capture = GenericTestUtils.LogCapturer.captureLogs(
        org.slf4j.LoggerFactory.getLogger(StoragePolicySatisfier.class));
    try {
      sps.start(StoragePolicySatisfierMode.EXTERNAL);
      fs.satisfyStoragePolicy(file);
      GenericTestUtils.waitFor(() -> capture.getOutput()
          .contains("exhausted retries without storage progress"), 100, 20000);
      awaitSpsHintRemoved();
      assertTrue(Arrays.stream(block().getStorageTypes()).allMatch(type ->
          type == StorageType.DISK));
      assertBytesAndGeography();
    } finally {
      capture.stopCapturing();
    }
  }

  @Test
  public void testLookupChecksBlockIdentitySourceAndPermissions() throws Exception {
    start(true, false);
    LocatedBlock b = block();
    NamenodeProtocol proxy = NameNodeProxies.createProxy(conf, fs.getUri(),
        NamenodeProtocol.class).getProxy();
    DatanodeInfo source = b.getLocations()[0];
    assertNotNull(proxy.getBlockMovementInfo(b.getBlock(), source).getMovementConstraint());
    ExtendedBlock wrong = new ExtendedBlock(b.getBlock());
    wrong.setGenerationStamp(wrong.getGenerationStamp() + 1);
    assertThrows(IOException.class, () -> proxy.getBlockMovementInfo(wrong, source));
    ExtendedBlock pool = new ExtendedBlock("wrong-pool", b.getBlock().getLocalBlock());
    assertThrows(IOException.class, () -> proxy.getBlockMovementInfo(pool, source));
    DatanodeInfo absent = Arrays.stream(fs.getDataNodeStats()).filter(dn ->
        Arrays.stream(b.getLocations()).noneMatch(loc ->
        loc.getDatanodeUuid().equals(dn.getDatanodeUuid())))
        .findFirst().orElseThrow();
    assertThrows(IOException.class, () -> proxy.getBlockMovementInfo(b.getBlock(), absent));
    UserGroupInformation user = UserGroupInformation.createUserForTesting("movement-unprivileged",
        new String[]{"users"});
    user.doAs((java.security.PrivilegedExceptionAction<Void>) () -> {
      NamenodeProtocol denied = NameNodeProxies.createProxy(conf, fs.getUri(),
          NamenodeProtocol.class).getProxy();
      IOException failure = assertThrows(IOException.class,
          () -> denied.getBlockMovementInfo(b.getBlock(), source));
      if (failure instanceof org.apache.hadoop.ipc.RemoteException) {
        failure = ((org.apache.hadoop.ipc.RemoteException) failure).unwrapRemoteException();
      }
      assertInstanceOf(org.apache.hadoop.security.AccessControlException.class, failure);
      return null;
    });
  }

  @AfterEach
  public void stop() throws Exception {
    if (sps != null) {
      sps.stopGracefully();
    }
    if (connector != null) {
      connector.close();
    }
    if (fs != null) {
      fs.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
    StaticMapping.resetMap();
  }
}
