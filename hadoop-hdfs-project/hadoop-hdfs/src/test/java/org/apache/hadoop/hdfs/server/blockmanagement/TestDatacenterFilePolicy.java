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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterFilePolicyProto;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TestDatacenterFilePolicy {
  private DatacenterFilePolicy profile() throws IOException {
    return DatacenterFilePolicy.synchronous("dc1", 1, Arrays.asList("dc2"));
  }

  @Test
  public void testVersionedSynchronousRoundTrip() throws Exception {
    byte[] encoded = profile().toBytes();
    DatacenterFilePolicy decoded = DatacenterFilePolicy.fromBytes(encoded);
    assertEquals("dc1", decoded.getPrimaryDatacenter());
    assertEquals(1, decoded.getLocalMinimum());
    assertEquals(Arrays.asList("dc2"), decoded.getRemoteDatacenters());
    assertArrayEquals(encoded, decoded.toBytes());
    assertEquals(DatacenterFilePolicyProto.Mode.SYNCHRONOUS,
        DatacenterFilePolicyProto.parseFrom(encoded).getMode());
  }

  @Test
  public void testDefensiveCopiesAndImmutableViews() throws Exception {
    List<String> remotes = new ArrayList<>(Arrays.asList("dc2"));
    DatacenterFilePolicy p = DatacenterFilePolicy.synchronous("dc1", 1, remotes);
    byte[] before = p.toBytes();
    remotes.clear();
    assertArrayEquals(before, p.toBytes());
    assertThrows(UnsupportedOperationException.class, () -> p.getRemoteDatacenters().clear());
    before[0] = 0;
    assertNotEquals(0, p.toBytes()[0]);
  }

  @Test
  public void testCompactDescriptorDoesNotSerializeTopology() throws Exception {
    DatacenterFilePolicyProto p = DatacenterFilePolicyProto.parseFrom(profile().toBytes());
    assertTrue(p.getSerializedSize() < 128);
    assertEquals(5, p.getAllFields().size());
    assertFalse(p.getAllFields().keySet().stream()
        .anyMatch(f -> f.getName().toLowerCase().contains("rack")));
  }

  @Test
  public void testMissingTruncatedAndOversizedRejected() throws Exception {
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(null));
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(new byte[0]));
    byte[] full = profile().toBytes();
    assertThrows(IOException.class,
        () -> DatacenterFilePolicy.fromBytes(Arrays.copyOf(full, full.length - 1)));
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(
        new byte[DatacenterFilePolicy.MAX_ENCODED_LENGTH + 1]));
  }

  @Test
  public void testUnknownVersionAndAsyncModeRejected() throws Exception {
    byte[] version2 = DatacenterFilePolicyProto.parseFrom(profile().toBytes()).toBuilder()
        .setFormatVersion(2).build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(version2));
    byte[] unknownMode = profile().toBytes();
    assertEquals(0x10, unknownMode[2]);
    unknownMode[3] = 1; // No async enum exists in the implemented format.
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(unknownMode));
  }

  @Test
  public void testUnknownFieldsAndInvalidUtf8Rejected() throws Exception {
    byte[] full = profile().toBytes();
    byte[] extra = Arrays.copyOf(full, full.length + 2);
    extra[full.length] = 0x78; // unknown field 15, varint
    extra[full.length + 1] = 1;
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(extra));
    assertEquals(0x1a, full[4]);
    full[6] = (byte) 0xff; // primary string payload
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(full));
  }

  @Test
  public void testDuplicateRemoteSitesRejected() throws Exception {
    DatacenterFilePolicyProto parsed = DatacenterFilePolicyProto.parseFrom(profile().toBytes());
    byte[] duplicate = parsed.toBuilder().addRemoteDatacenters("dc2").build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(duplicate));
    byte[] blank = parsed.toBuilder().setRemoteDatacenters(0, " ").build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(blank));
  }

  @Test
  public void testInvalidRequirementsRejected() throws Exception {
    byte[] invalid = DatacenterFilePolicyProto.parseFrom(profile().toBytes()).toBuilder()
        .setLocalMinimum(0).build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(invalid));
    byte[] noRemote = DatacenterFilePolicyProto.parseFrom(profile().toBytes()).toBuilder()
        .clearRemoteDatacenters().build().toByteArray();
    assertThrows(IOException.class, () -> DatacenterFilePolicy.fromBytes(noRemote));
    assertThrows(IOException.class,
        () -> DatacenterFilePolicy.synchronous("dc1", 2, Arrays.asList("dc1")));
  }
}
