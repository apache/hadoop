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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.File;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.test.GenericTestUtils;
import org.slf4j.LoggerFactory;

/** Runs an unmodified pre-feature DataNode daemon in its own JVM and storage directory. */
public final class LegacyDatacenterDatanodeProbe {
  private LegacyDatacenterDatanodeProbe() {
  }

  public static void main(String[] args) {
    try {
      run(args);
      System.exit(0);
    } catch (Throwable failure) {
      failure.printStackTrace();
      System.exit(1);
    }
  }

  private static void run(String[] args) throws Exception {
    if (NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION != -67) {
      throw new AssertionError("Requires pre-feature layout -67");
    }
    java.nio.file.Path expected = java.nio.file.Paths.get(
        System.getProperty("hdfs.multidc.compat.expected.baseline"));
    for (Class<?> productionClass : new Class<?>[]{DataNode.class, DatanodeRegistration.class}) {
      java.nio.file.Path actual = java.nio.file.Paths.get(
          productionClass.getProtectionDomain().getCodeSource().getLocation().toURI());
      if (!actual.startsWith(expected)) {
        throw new AssertionError("DataNode production class is outside baseline: " + actual);
      }
      System.out.println("LEGACY_DATANODE_CODE=" + productionClass.getName() + " " + actual);
    }
    System.out.println("LEGACY_LAYOUT=" + NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    Configuration conf = new HdfsConfiguration();
    conf.addResource(new Path(new File(args[1]).toURI()));
    org.apache.hadoop.metrics2.lib.DefaultMetricsSystem.setMiniClusterMode(true);
    GenericTestUtils.LogCapturer capture = GenericTestUtils.LogCapturer.captureLogs(
        LoggerFactory.getLogger(DataNode.class));
    DataNode node = null;
    try {
      node = DataNode.createDataNode(new String[0], conf);
      if (node == null) {
        throw new AssertionError("Old DataNode did not instantiate");
      }
      final DataNode started = node;
      if (args[0].equals("reject")) {
        GenericTestUtils.waitFor(() -> capture.getOutput().contains(
            "Namespace requires datacenter movement guard"), 50, 15000);
        GenericTestUtils.waitFor(() -> !started.isBPServiceAlive(args[2]), 50, 15000);
        System.out.println("OLD_DATANODE_REJECTED_BY_MOVEMENT_GUARD");
        return;
      }
      if (!args[0].equals("accept")) {
        throw new AssertionError("Unknown mode");
      }
      GenericTestUtils.waitFor(started::isDatanodeFullyStarted, 50, 15000);
      try (DistributedFileSystem fs = (DistributedFileSystem) FileSystem.newInstance(conf)) {
        GenericTestUtils.waitFor(() -> {
          try {
            return fs.getDataNodeStats(DatanodeReportType.LIVE).length == 1;
          } catch (java.io.IOException failure) {
            throw new RuntimeException(failure);
          }
        }, 50, 15000);
        byte[] bytes = new byte[4096];
        for (int i = 0; i < bytes.length; i++) {
          bytes[i] = (byte) (i * 31 + 7);
        }
        Path file = new Path("/old-datanode-positive");
        try (FSDataOutputStream stream = fs.create(file, true, 4096, (short) 1, 1048576)) {
          stream.write(bytes);
          stream.hsync();
        }
        byte[] actual = new byte[bytes.length];
        try (FSDataInputStream stream = fs.open(file)) {
          stream.readFully(actual);
        }
        if (!Arrays.equals(bytes, actual)) {
          throw new AssertionError("Old DN byte mismatch");
        }
        if (fs.getClient().getLocatedBlocks(file.toString(), 0).getLocatedBlocks().get(0)
            .getLocations().length != 1) {
          throw new AssertionError("Expected RF=1 positive control");
        }
        System.out.println("OLD_DATANODE_ACCEPTED_AND_BYTES_VERIFIED=4096");
      }
    } finally {
      if (node != null) {
        node.shutdown();
      }
      capture.stopCapturing();
    }
  }
}
