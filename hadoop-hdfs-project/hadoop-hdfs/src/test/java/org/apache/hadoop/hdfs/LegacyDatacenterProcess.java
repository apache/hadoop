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

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Launch one injected probe class using only the separately built baseline Hadoop. */
public final class LegacyDatacenterProcess {
  private LegacyDatacenterProcess() {
  }

  public static Path baseline() {
    String property = System.getProperty("hdfs.multidc.compat.baseline.dir");
    String requirement = "Supply a separately built pre-feature baseline for old-binary probes";
    if (Boolean.getBoolean("hdfs.multidc.compat.required")) {
      assertNotNull(property, requirement);
    }
    assumeTrue(property != null, requirement);
    Path base = Paths.get(property).toAbsolutePath();
    assertTrue(Files.isDirectory(base.resolve("hadoop-hdfs-project/hadoop-hdfs/target/classes")));
    return base;
  }

  public static String run(Class<?> probe, Path directory, List<String> arguments,
      int timeoutSeconds) throws Exception {
    Path base = baseline();
    Path root = Paths.get(System.getProperty("basedir")).getParent().getParent();
    Path helper = directory.resolve("helper");
    String resource = probe.getName().replace('.', '/') + ".class";
    Path helperClass = helper.resolve(resource);
    Files.createDirectories(helperClass.getParent());
    try (InputStream input = probe.getClassLoader().getResourceAsStream(resource)) {
      assertNotNull(input);
      Files.copy(input, helperClass, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }
    List<String> classpath = new ArrayList<>();
    classpath.add(helper.toString());
    String original = System.getProperty("surefire.test.class.path",
        System.getProperty("java.class.path"));
    for (String entry : original.split(java.util.regex.Pattern.quote(File.pathSeparator))) {
      Path path = Paths.get(entry).toAbsolutePath();
      if (path.startsWith(root)) {
        if (!entry.endsWith("/target/classes") && !entry.endsWith("/target/test-classes")) {
          continue;
        }
        path = base.resolve(root.relativize(path));
        assertTrue(Files.isDirectory(path), path.toString());
      }
      classpath.add(path.toString());
    }
    List<String> command = new ArrayList<>();
    command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-Xmx512m");
    command.add("-Xss2m");
    command.add("-Dhdfs.multidc.compat.expected.baseline=" + base);
    command.add("-Djava.net.preferIPv4Stack=true");
    command.add("-cp");
    command.add(String.join(File.pathSeparator, classpath));
    command.add(probe.getName());
    command.addAll(arguments);
    Path log = Files.createTempFile(directory, "legacy-probe-", ".log");
    Process child = new ProcessBuilder(command).redirectErrorStream(true)
        .redirectOutput(log.toFile()).start();
    try {
      if (!child.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
        child.destroyForcibly();
        child.waitFor(5, TimeUnit.SECONDS);
        fail("Old-binary probe timed out: " + Files.readString(log));
      }
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly();
      }
    }
    String output = Files.readString(log);
    assertEquals(0, child.exitValue(), output);
    assertTrue(output.contains(base.toString()), output);
    output.lines().filter(line -> line.startsWith("LEGACY_") || line.startsWith("OLD_"))
        .forEach(System.out::println);
    return output;
  }
}
