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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.util.Base64;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.Sender;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.BlockOpResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenSecretManager;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.util.ToolRunner;

/** Runs with pre-feature production classes, independently of the new movement code. */
public final class LegacyDatacenterMovementProbe {
  private LegacyDatacenterMovementProbe() {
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
      throw new AssertionError("Probe requires the pre-feature -67 binary");
    }
    java.nio.file.Path expected = java.nio.file.Paths.get(
        System.getProperty("hdfs.multidc.compat.expected.baseline"));
    for (Class<?> productionClass : new Class<?>[]{Sender.class, Mover.class,
        PBHelperClient.class}) {
      java.nio.file.Path actual = java.nio.file.Paths.get(
          productionClass.getProtectionDomain().getCodeSource().getLocation().toURI());
      if (!actual.startsWith(expected)) {
        throw new AssertionError("Production class is outside baseline: " + actual);
      }
    }
    System.out.println("LEGACY_LAYOUT=" + NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    System.out.println("LEGACY_SENDER_CODE="
        + Sender.class.getProtectionDomain().getCodeSource().getLocation());
    System.out.println("LEGACY_MOVER_CODE="
        + Mover.class.getProtectionDomain().getCodeSource().getLocation());
    if (args[0].equals("mover")) {
      // Child JVM must use the same metrics naming mode as its MiniCluster fixture.
      org.apache.hadoop.metrics2.lib.DefaultMetricsSystem.setMiniClusterMode(true);
      Configuration conf = new HdfsConfiguration();
      conf.addResource(new org.apache.hadoop.fs.Path(new java.io.File(args[1]).toURI()));
      int status = ToolRunner.run(conf, new Mover.Cli(), new String[]{"-p", args[2]});
      System.out.println("OLD_MOVER_EXIT=" + status);
      if (status != Integer.parseInt(args[3])) {
        throw new AssertionError("Unexpected old mover exit " + status);
      }
      return;
    }
    if (!args[0].equals("wire")) {
      throw new AssertionError("Unknown probe mode");
    }
    Base64.Decoder decoder = Base64.getDecoder();
    ExtendedBlock block = PBHelperClient.convert(HdfsProtos.ExtendedBlockProto.parseFrom(decoder
        .decode(args[2])));
    DatanodeInfo source = PBHelperClient.convert(HdfsProtos.DatanodeInfoProto.parseFrom(decoder
        .decode(args[3])));
    DatanodeInfo target = PBHelperClient.convert(HdfsProtos.DatanodeInfoProto.parseFrom(decoder
        .decode(args[4])));
    try (Socket socket = new Socket()) {
      socket.connect(NetUtils.createSocketAddr(target.getXferAddr()), 5000);
      socket.setSoTimeout(15000);
      DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      new Sender(out).replaceBlock(block, StorageType.ARCHIVE, BlockTokenSecretManager.DUMMY_TOKEN,
          source.getDatanodeUuid(), source, null);
      out.flush();
      DataInputStream in = new DataInputStream(socket.getInputStream());
      BlockOpResponseProto reply = BlockOpResponseProto.parseDelimitedFrom(in);
      while (reply != null && reply.getStatus() == Status.IN_PROGRESS) {
        reply = BlockOpResponseProto.parseDelimitedFrom(in);
      }
      if (reply == null || reply.getStatus() != Status.valueOf(args[1])) {
        throw new AssertionError("Unexpected old Sender response " + reply);
      }
      System.out.println("OLD_REPLACE_STATUS=" + reply.getStatus());
    }
  }
}
