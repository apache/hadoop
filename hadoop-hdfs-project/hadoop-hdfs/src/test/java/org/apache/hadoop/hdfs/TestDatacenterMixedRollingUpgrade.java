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
package org.apache.hadoop.hdfs;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

/** Real old NN/JN binaries with one current NN; no simulated layout mutation. */
@Timeout(180)
public class TestDatacenterMixedRollingUpgrade {
  @Test
  public void testActualMixedRollingHandoffAndRollbackAsync() throws Exception {
    run(true, "mixed");
  }

  @Test
  public void testActualMixedRollingHandoffAndRollbackSync() throws Exception {
    run(false, "mixed");
  }

  @Test
  public void testActualOldAsyncPrepareRollbackBoundaryControl() throws Exception {
    run(true, "old-control");
  }

  @Test
  public void testActualOldAsyncAlignedRollbackCacheControl() throws Exception {
    run(true, "old-cache-control");
  }

  private void run(boolean async, String mode) throws Exception {
    boolean control = !mode.equals("mixed");
    assertNotNull(System.getProperty("hdfs.multidc.compat.baseline.dir"),
        "Real old-binary baseline is required; do not silently skip");
    Path directory = Files.createTempDirectory(Paths.get("target"), "mixed-ha-")
        .toAbsolutePath();
    String cp = System.getProperty("surefire.test.class.path",
        System.getProperty("java.class.path"));
    String result = LegacyDatacenterProcess.run(LegacyDatacenterMixedRollingProbe.class,
        directory, Arrays.asList(directory.toString(), cp,
            CurrentNameNode.class.getName(), Boolean.toString(async),
            mode), 150);
    assertTrue(result.contains("LEGACY_LAYOUT=-67"), result);
    result.lines().filter(line -> line.startsWith("MIXED_HA_")).forEach(System.out::println);
    if (control) {
      assertTrue(result.contains(mode.equals("old-cache-control")
          ? "OLD_ASYNC_CACHE_CONTROL " : "OLD_ASYNC_PREPARE_CONTROL "), result);
      System.out.println("MIXED_HA_ARTIFACT async=true control=true directory=" + directory);
      return;
    }
    assertTrue(result.contains("MIXED_HA_DONE async=" + async), result);
    String current = Files.readString(directory.resolve("current-nn.log"));
    assertTrue(current.contains("MIXED_CURRENT_READY layout=-70 effective=-67"), current);
    assertTrue(current.contains("hadoop-multidc/hadoop-hdfs-project/hadoop-hdfs/target/classes"),
        current);
    System.out.println("MIXED_HA_ARTIFACT async=" + async + " directory=" + directory
        + " currentLog=" + directory.resolve("current-nn.log"));
  }

  /** Runs only with the current test classpath, separately from the old JVM. */
  public static final class CurrentNameNode {
    public static void main(String[] args) throws Exception {
      if (NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION != -70) {
        throw new AssertionError("Current child must use layout -70 binary");
      }
      Configuration conf = new Configuration(false);
      conf.addResource(new org.apache.hadoop.fs.Path(args[0]));
      NameNode node = NameNode.createNameNode(
          new String[]{"-rollingUpgrade", "started"}, conf);
      Thread watchdog = new Thread(() -> {
        try {
          long parent = Long.parseLong(args[1]);
          while (ProcessHandle.of(parent).map(ProcessHandle::isAlive).orElse(false)) {
            Thread.sleep(1000);
          }
          node.stop();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }, "mixed-test-parent-watchdog");
      watchdog.setDaemon(true);
      watchdog.start();
      Runtime.getRuntime().addShutdownHook(new Thread(node::stop));
      System.out.println("MIXED_CURRENT_READY layout="
          + NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION
          + " effective=" + node.getNamesystem().getEffectiveLayoutVersion()
          + " pid=" + ProcessHandle.current().pid() + " code="
          + NameNode.class.getProtectionDomain().getCodeSource().getLocation());
      node.join();
    }
  }
}
