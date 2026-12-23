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

import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import java.io.File;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.HdfsConfiguration;

/** Run only in a separate JVM with an explicitly supplied pre-feature classpath. */
public final class LegacyDatacenterLayoutProbe {
  private LegacyDatacenterLayoutProbe() {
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
    System.out.println("LEGACY_LAYOUT=" + NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
    System.out.println("LEGACY_CODE=" + NameNodeLayoutVersion.class.getProtectionDomain()
        .getCodeSource().getLocation());
    File directory = new File(args[1]);
    if (args[0].startsWith("edits")) {
      try (EditLogFileInputStream in = new EditLogFileInputStream(directory)) {
        int version = in.getVersion(true);
        if (!args[0].equals("edits-accept") || version != -67) {
          throw new AssertionError("Old reader accepted future edit header " + version);
        }
        System.out.println("OLD_READER_ACCEPTED_OWN_EDITS");
      } catch (IOException expected) {
        if (args[0].equals("edits-accept") || !expected.getMessage().contains(args[2])) {
          throw expected;
        }
        System.out.println("OLD_READER_REJECTED_FUTURE_EDITS: " + expected.getMessage());
      }
      return;
    }
    Configuration conf = new HdfsConfiguration();
    conf.set("fs.defaultFS", "hdfs://127.0.0.1:0");
    conf.set("dfs.namenode.name.dir", directory.toURI().toString());
    conf.set("dfs.namenode.edits.dir", directory.toURI().toString());
    conf.set("dfs.namenode.rpc-address", "127.0.0.1:0");
    conf.set("dfs.namenode.http-address", "127.0.0.1:0");
    if (args[0].equals("format")) {
      directory.mkdirs();
      NameNode.format(conf);
      System.out.println("OLD_NN_FORMATTED_OWN_LAYOUT");
      return;
    }
    NameNode node = null;
    if (args[0].equals("positive") || args[0].equals("prepare-rolling")) {
      try {
        node = NameNode.createNameNode(new String[0], conf);
        if (args[0].equals("prepare-rolling")) {
          node.getNamesystem().setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);
          node.getNamesystem().startRollingUpgrade();
          System.out.println("OLD_NN_PREPARED_ROLLING_UPGRADE");
        } else {
          System.out.println("OLD_NN_ACCEPTED_OWN_LAYOUT");
        }
      } finally {
        if (node != null) {
          node.stop();
        }
      }
      return;
    }
    if (args[0].equals("rolling-accept")) {
      try {
        node = NameNode.createNameNode(new String[]{"-rollingUpgrade", "started"}, conf);
        if (node.getNamesystem().getFSDirectory().getINode("/ordinary-during-rolling") == null) {
          throw new AssertionError("Old NameNode did not recover the new writer's compatible edit");
        }
        INode open = node.getNamesystem().getFSDirectory()
            .getINode("/ordinary-open-during-rolling");
        if (open != null) {
          if (!open.isFile() || open.asFile().isUnderConstruction()) {
            throw new AssertionError("Old reader did not replay CLOSE of ordinary checkpointed UC");
          }
          System.out.println("OLD_READER_OPEN_UC_CHECKPOINT_AND_CLOSE_REPLAYED");
        }
        System.out.println("OLD_NN_ACCEPTED_COMPATIBLE_ROLLING_NAMESPACE");
      } finally {
        if (node != null) {
          node.stop();
        }
      }
      return;
    }
    try {
      node = NameNode.createNameNode(new String[0], conf);
      throw new AssertionError("Old NameNode accepted the future namespace");
    } catch (IOException expected) {
      String message = expected.toString();
      if (!message.contains(args[2])) {
        throw expected;
      }
      System.out.println("OLD_NN_REJECTED_FUTURE_LAYOUT: " + message);
    } finally {
      if (node != null) {
        node.stop();
      }
    }
  }
}
