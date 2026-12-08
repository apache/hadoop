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
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.DatacenterFilePolicyProto;
import org.apache.hadoop.thirdparty.protobuf.ByteString;

/**
 * Immutable create-time descriptor; does not itself enforce a write/ACK contract.
 * Only synchronous placement can currently be recorded. No Java serialization.
 */
@InterfaceAudience.Private
public final class DatacenterFilePolicy {
  public static final String XATTR_NAME = "system.hdfs.multidc.file.policy";
  public static final int FORMAT_VERSION = 1;
  public static final int MAX_ENCODED_LENGTH = 65536;
  private final String primary;
  private final int localMinimum;
  private final List<String> remotes;

  private DatacenterFilePolicy(String primary, int localMinimum,
      List<String> remotes) {
    if (remotes == null || remotes.isEmpty()) {
      throw new IllegalArgumentException("Datacenter file profile requires a remote site");
    }
    DatacenterReplicaRequirements.minimums(primary, Short.MAX_VALUE, localMinimum, remotes);
    this.primary = primary.trim();
    this.localMinimum = localMinimum;
    List<String> remoteCopy = new ArrayList<>();
    for (String remote : remotes) {
      remoteCopy.add(remote.trim());
    }
    this.remotes = Collections.unmodifiableList(remoteCopy);
  }

  public static DatacenterFilePolicy synchronous(String primary, int localMinimum,
      List<String> remotes) throws IOException {
    try {
      DatacenterFilePolicy result = new DatacenterFilePolicy(primary, localMinimum, remotes);
      result.toBytes(); // Reject an oversized descriptor before mutating namespace.
      return result;
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid datacenter file profile", invalid);
    }
  }

  public byte[] toBytes() throws IOException {
    DatacenterFilePolicyProto.Builder builder = DatacenterFilePolicyProto.newBuilder()
        .setFormatVersion(FORMAT_VERSION).setMode(DatacenterFilePolicyProto.Mode.SYNCHRONOUS)
        .setPrimaryDatacenter(primary).setLocalMinimum(localMinimum)
        .addAllRemoteDatacenters(remotes);
    byte[] bytes = builder.build().toByteArray();
    if (bytes.length > MAX_ENCODED_LENGTH) {
      throw new IOException("Datacenter file profile exceeds " + MAX_ENCODED_LENGTH + " bytes");
    }
    return bytes;
  }

  public static DatacenterFilePolicy fromBytes(byte[] bytes) throws IOException {
    if (bytes == null || bytes.length == 0 || bytes.length > MAX_ENCODED_LENGTH) {
      throw new IOException("Missing or oversized datacenter file profile");
    }
    DatacenterFilePolicyProto proto = DatacenterFilePolicyProto.parseFrom(bytes);
    if (proto.getFormatVersion() != FORMAT_VERSION
        || proto.getMode() != DatacenterFilePolicyProto.Mode.SYNCHRONOUS
        || proto.hasLocalRackMinimum() || proto.hasDeliveryStrategy()
        || proto.hasRolloverBytes() || proto.hasRolloverMillis() || proto.hasHflushLocalSync()
        || !proto.getUnknownFields().asMap().isEmpty()) {
      throw new IOException("Unsupported datacenter file profile version/mode/fields");
    }
    validUtf8(proto.getPrimaryDatacenterBytes());
    List<String> remotes = new ArrayList<>();
    for (int i = 0; i < proto.getRemoteDatacentersCount(); i++) {
      validUtf8(proto.getRemoteDatacentersBytes(i));
      remotes.add(proto.getRemoteDatacenters(i));
    }
    return synchronous(proto.getPrimaryDatacenter(), proto.getLocalMinimum(), remotes);
  }

  private static void validUtf8(ByteString value) throws IOException {
    if (!value.isValidUtf8()) {
      throw new IOException("Invalid UTF-8 in datacenter file profile");
    }
  }

  public void validateReplication(int replication) throws IOException {
    try {
      DatacenterReplicaRequirements.minimums(primary, replication, localMinimum, remotes);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Replication violates recorded datacenter file profile", invalid);
    }
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof DatacenterFilePolicy)) {
      return false;
    }
    DatacenterFilePolicy p = (DatacenterFilePolicy) other;
    return localMinimum == p.localMinimum && primary.equals(p.primary) && remotes.equals(p.remotes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(primary, localMinimum, remotes);
  }

  public String getPrimaryDatacenter() {
    return primary;
  }
  public int getLocalMinimum() {
    return localMinimum;
  }
  public List<String> getRemoteDatacenters() {
    return remotes;
  }
}
