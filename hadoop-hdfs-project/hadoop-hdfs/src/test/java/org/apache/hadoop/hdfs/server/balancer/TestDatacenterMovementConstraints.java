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
package org.apache.hadoop.hdfs.server.balancer;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo.DatanodeInfoBuilder;
import org.apache.hadoop.hdfs.protocol.proto.HdfsServerProtos.BlockWithLocationsProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsServerProtos.BlockMovementConstraintProto;
import org.apache.hadoop.hdfs.protocol.proto.NamenodeProtocolProtos.GetBlocksRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.NamenodeProtocolProtos.GetBlocksResponseProto;
import org.apache.hadoop.hdfs.protocolPB.NamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.NamenodeProtocolTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.NamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.PBHelper;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicy;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDatacenter;
import org.apache.hadoop.hdfs.server.protocol.BlockMovementConstraint;
import org.apache.hadoop.hdfs.server.protocol.BlocksWithLocations;
import org.apache.hadoop.hdfs.server.protocol.BlocksWithLocations.BlockWithLocations;
import org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class TestDatacenterMovementConstraints {
  static DatanodeInfo node(String uuid, String rack, int port) {
    return new DatanodeInfoBuilder().setNodeID(new DatanodeID("127.0.0.1",
        uuid, uuid, port, 0, 0, 0)).setNetworkLocation(rack).build();
  }

  private BlockWithLocations block(BlockMovementConstraint constraint) {
    return new BlockWithLocations(new Block(1, 1024, 1), new String[]{"source"},
        new String[]{"storage"}, new StorageType[]{StorageType.DISK}, constraint);
  }

  @Test
  public void testRoundTripSourceBindingAndDefensiveRackSet() {
    List<String> racks = new java.util.ArrayList<>(Arrays.asList("/rack1", "/rack2"));
    BlockMovementConstraint constraint = new BlockMovementConstraint("source", racks);
    racks.clear();
    BlockWithLocations decoded = PBHelper.convert(PBHelper.convert(block(constraint)));
    assertEquals(constraint.getDestinationRacks(),
        decoded.getMovementConstraint().getDestinationRacks());
    assertTrue(decoded.getMovementConstraint().allows(node("source", "/rack1", 1),
        node("target", "/rack2", 2)));
    assertFalse(decoded.getMovementConstraint().allows(node("other-source", "/rack1", 3),
        node("target", "/rack2", 2)));
    assertFalse(decoded.getMovementConstraint().allows(node("source", "/rack1", 1),
        node("remote", "/rack3", 4)));
    assertThrows(UnsupportedOperationException.class,
        () -> decoded.getMovementConstraint().getDestinationRacks().clear());
    assertNull(PBHelper.convert(PBHelper.convert(block(null))).getMovementConstraint());
  }

  @Test
  public void testLocatedBlockProfileMarkerSurvivesWireAndDefaultsOff() {
    org.apache.hadoop.hdfs.protocol.LocatedBlock b =
        new org.apache.hadoop.hdfs.protocol.LocatedBlock(
            new org.apache.hadoop.hdfs.protocol.ExtendedBlock("pool", 1, 1024, 1),
            new DatanodeInfo[]{node("source", "/rack1", 1)});
    assertFalse(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convertLocatedBlock(b)
        .hasProfileMovementRequired());
    b.setProfileMovementRequired(true);
    assertTrue(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convertLocatedBlockProto(
        org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convertLocatedBlock(b))
        .isProfileMovementRequired());
  }

  @Test
  public void testIdentityLookupRoutesConstraintAndPropagatesFailure() throws Exception {
    NamenodeProtocol backend = mock(NamenodeProtocol.class);
    when(backend.getBlockMovementInfo(any(), any())).thenReturn(block(new BlockMovementConstraint(
        "source", Collections.singleton("/rack1"))));
    NamenodeProtocolServerSideTranslatorPB server =
        new NamenodeProtocolServerSideTranslatorPB(backend);
    NamenodeProtocolPB wire = mock(NamenodeProtocolPB.class);
    when(wire.getBlockMovementInfo(any(), any()))
        .thenAnswer(call -> server.getBlockMovementInfo(null, call.getArgument(1)));
    NamenodeProtocolTranslatorPB client = new NamenodeProtocolTranslatorPB(wire);
    assertNotNull(client.getBlockMovementInfo(new org.apache.hadoop.hdfs.protocol.ExtendedBlock(
        "pool", 1, 1024, 1), node("source", "/rack1", 1)).getMovementConstraint());
    when(backend.getBlockMovementInfo(any(), any())).thenThrow(new IOException("changed block"));
    assertThrows(IOException.class, () -> client.getBlockMovementInfo(
        new org.apache.hadoop.hdfs.protocol.ExtendedBlock("pool", 1, 1024, 1), node("source",
        "/rack1", 1)));
    verify(backend, never()).getBlocks(any(), anyLong(), anyLong(), anyLong(), any());
  }

  @Test
  public void testMalformedConstraintsAndStripedCombinationRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> new BlockMovementConstraint("", Collections.singleton("/rack1")));
    assertThrows(IllegalArgumentException.class,
        () -> new BlockMovementConstraint("source", Collections.singleton("rack1")));
    assertThrows(IllegalArgumentException.class,
        () -> block(new BlockMovementConstraint("other-source", Collections.singleton("/rack1"))));
    BlockWithLocationsProto wrongSource = PBHelper.convert(block(null)).toBuilder()
        .setMovementConstraint(BlockMovementConstraintProto.newBuilder().setSourceUuid("other")
        .setFormatVersion(1)
            .addDestinationRacks("/rack1")).build();
    assertThrows(IllegalArgumentException.class, () -> PBHelper.convert(wrongSource));
    BlockWithLocationsProto striped = PBHelper.convert(block(new BlockMovementConstraint(
        "source", Collections.singleton("/rack1")))).toBuilder()
        .setIndices(org.apache.hadoop.thirdparty.protobuf.ByteString.copyFrom(new byte[]{0}))
        .setDataBlockNum(1).setCellSize(1024).build();
    assertThrows(IllegalArgumentException.class, () -> PBHelper.convert(striped));
    BlockWithLocationsProto unknownVersion = PBHelper.convert(block(new BlockMovementConstraint(
        "source", Collections.singleton("/rack1")))).toBuilder().setMovementConstraint(
            BlockMovementConstraintProto.newBuilder().setSourceUuid("source")
                .addDestinationRacks("/rack1").setFormatVersion(2)).build();
    assertThrows(IllegalArgumentException.class, () -> PBHelper.convert(unknownVersion));
    assertThrows(IllegalArgumentException.class,
        () -> new BlocksWithLocations.StripedBlockWithLocations(block(new BlockMovementConstraint(
            "source", Collections.singleton("/rack1"))), new byte[]{0}, (short) 1, 1024));
  }

  @Test
  public void testOlderServerCannotSilentlyIgnoreAwareRequest() throws Exception {
    NamenodeProtocolPB wire = mock(NamenodeProtocolPB.class);
    when(wire.getBlocks(any(), any())).thenReturn(GetBlocksResponseProto.newBuilder()
        .setBlocks(PBHelper.convert(new BlocksWithLocations(new BlockWithLocations[]{block(null)})))
        .build());
    NamenodeProtocolTranslatorPB client = new NamenodeProtocolTranslatorPB(wire);
    IOException failure = assertThrows(IOException.class,
        () -> client.getBlocks(node("source", "/rack1", 1), 1024, 0, 0, null, true));
    assertTrue(failure.getMessage().contains("did not confirm"));
    assertEquals(1, client.getBlocks(node("source", "/rack1", 1), 1024, 0, 0, null)
        .getBlocks().length);
  }

  @Test
  public void testAwareTranslatorRoutesAndConfirmsCapability() throws Exception {
    NamenodeProtocol backend = mock(NamenodeProtocol.class);
    BlocksWithLocations blocks = new BlocksWithLocations(new BlockWithLocations[]{block(
        new BlockMovementConstraint("source", Collections.singleton("/rack1")))});
    when(backend.getBlocks(any(), anyLong(), anyLong(), anyLong(), any(), eq(true)))
        .thenReturn(blocks);
    NamenodeProtocolServerSideTranslatorPB server =
        new NamenodeProtocolServerSideTranslatorPB(backend);
    NamenodeProtocolPB wire = mock(NamenodeProtocolPB.class);
    when(wire.getBlocks(any(), any())).thenAnswer(call -> server.getBlocks(null,
        call.getArgument(1)));
    NamenodeProtocolTranslatorPB client = new NamenodeProtocolTranslatorPB(wire);
    assertNotNull(client.getBlocks(node("source", "/rack1", 1), 1024, 0, 0, null, true)
        .getBlocks()[0].getMovementConstraint());
    verify(backend).getBlocks(any(), eq(1024L), eq(0L), eq(0L), isNull(), eq(true));
    verify(backend, never()).getBlocks(any(), anyLong(), anyLong(), anyLong(), any());
  }

  @Test
  public void testLegacyTranslatorUsesLegacyBackend() throws Exception {
    NamenodeProtocol backend = mock(NamenodeProtocol.class);
    when(backend.getBlocks(any(), anyLong(), anyLong(), anyLong(), any()))
        .thenReturn(new BlocksWithLocations(new BlockWithLocations[0]));
    NamenodeProtocolServerSideTranslatorPB server =
        new NamenodeProtocolServerSideTranslatorPB(backend);
    GetBlocksResponseProto response = server.getBlocks(null, GetBlocksRequestProto.newBuilder()
        .setDatanode(org.apache.hadoop.hdfs.protocolPB.PBHelperClient.convert(
            (DatanodeID) node("source", "/rack1", 1))).setSize(1024).build());
    assertFalse(response.getProfileMovementSupported());
    verify(backend).getBlocks(any(), eq(1024L), anyLong(), anyLong(), any());
    verify(backend, never()).getBlocks(any(), anyLong(), anyLong(), anyLong(), any(), anyBoolean());
  }

  @Test
  public void testDispatcherAppliesSourceBoundRacksAndRetainsNativeRackChecks() {
    testDispatcher(new HdfsConfiguration());
  }

  @Test
  public void testDispatcherDoesNotReinterpretSavedProfileWithNewGlobalPrimary() {
    Configuration c = new HdfsConfiguration();
    c.setClass(DFSConfigKeys.DFS_BLOCK_REPLICATOR_CLASSNAME_KEY,
        BlockPlacementPolicyDatacenter.class, BlockPlacementPolicy.class);
    c.setBoolean(BlockPlacementPolicyDatacenter.ENABLED_KEY, true);
    c.set(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, "dc2");
    c.setInt(BlockPlacementPolicyDatacenter.LOCAL_MINIMUM_KEY, 2);
    c.set(BlockPlacementPolicyDatacenter.REMOTE_SITES_KEY, "dc1");
    c.set(BlockPlacementPolicyDatacenter.RACK_MAP_KEY,
        "/rack1=dc1,/rack2=dc1,/rack3=dc2,/rack4=dc2");
    testDispatcher(c);
  }

  private void testDispatcher(Configuration c) {
    Dispatcher d = new Dispatcher(mock(NameNodeConnector.class), Collections.emptySet(),
        Collections.emptySet(), 1000, 1, 0, 1, 1, c);
    try {
      DatanodeInfo source = node("source", "/rack1", 1);
      Dispatcher.DDatanode.StorageGroup from = d.newDatanode(source).addSource(StorageType.DISK,
          1024, d);
      Dispatcher.DDatanode.StorageGroup local = d.newDatanode(node("local", "/rack2", 4))
          .addTarget(StorageType.DISK, 1024);
      Dispatcher.DDatanode.StorageGroup remote = d.newDatanode(node("remote", "/rack4", 5))
          .addTarget(StorageType.DISK, 1024);
      Dispatcher.DBlock block = new Dispatcher.DBlock(new Block(1, 1024, 1));
      block.addLocation(from);
      block.addLocation(d.newDatanode(node("second", "/rack1", 2)).addTarget(StorageType.DISK,
          1024));
      block.addLocation(d.newDatanode(node("third", "/rack3", 3)).addTarget(StorageType.DISK,
          1024));
      block.setMovementConstraint(new BlockMovementConstraint("source", Arrays.asList("/rack1",
          "/rack2")));
      assertTrue(d.isGoodBlockCandidate(from, local, StorageType.DISK, block));
      Dispatcher.DDatanode.StorageGroup provided = d.newDatanode(node("provided", "/rack1", 7))
          .addTarget(StorageType.PROVIDED, 1024);
      assertFalse(d.isGoodBlockCandidate(from, provided, StorageType.PROVIDED, block));
      assertFalse(d.isGoodBlockCandidate(from, remote, StorageType.DISK, block));
      block.setMovementConstraint(new BlockMovementConstraint("other-source",
          Arrays.asList("/rack1", "/rack2")));
      assertFalse(d.isGoodBlockCandidate(from, local, StorageType.DISK, block));
      block.setMovementConstraint(new BlockMovementConstraint("source", Arrays.asList("/rack1",
          "/rack2", "/rack3")));
      block.clearLocations();
      block.addLocation(from);
      block.addLocation(local);
      block.addLocation(d.newDatanode(node("third", "/rack3", 3)).addTarget(StorageType.DISK,
          1024));
      Dispatcher.DDatanode.StorageGroup sameRack = d.newDatanode(node("rack2-extra", "/rack2", 6))
          .addTarget(StorageType.DISK, 1024);
      assertFalse(d.isGoodBlockCandidate(from, sameRack, StorageType.DISK, block),
          "Do not reduce three native racks to two even when the allowlist permits the target");
    } finally {
      d.shutdownNow();
    }
  }
}
