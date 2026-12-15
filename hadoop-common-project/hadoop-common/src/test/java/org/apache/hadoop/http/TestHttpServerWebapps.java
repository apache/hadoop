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
package org.apache.hadoop.http;


import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

/**
 * Test webapp loading
 */
public class TestHttpServerWebapps extends HttpServerFunctionalTest {
  private static final Logger LOG =
      LoggerFactory.getLogger(TestHttpServerWebapps.class);

  @TempDir
  private Path tempDir;

  /**
   * Test that the test server is loadable on the classpath
   * @throws Throwable if something went wrong
   */
  @Test
  public void testValidServerResource() throws Throwable {
    HttpServer2 server = null;
    try {
      server = createServer("test");
    } finally {
      stop(server);
    }
  }

  /**
   * Test that an invalid webapp triggers an exception
   * @throws Throwable if something went wrong
   */
  @Test
  public void testMissingServerResource() throws Throwable {
    try {
      HttpServer2 server = createServer("NoSuchWebapp");
      //should not have got here.
      //close the server
      String serverDescription = server.toString();
      stop(server);
      fail("Expected an exception, got " + serverDescription);
    } catch (FileNotFoundException expected) {
      LOG.debug("Expected exception " + expected, expected);
    }
  }

  @Test
  public void testWebAppsPathInJar() throws Exception {
    assertWebAppsPathInJar(false);
  }

  @Test
  public void testWebAppsPathInMultiReleaseJar() throws Exception {
    assertWebAppsPathInJar(true);
  }

  @Test
  public void testWebAppsPathInSourceTree() throws Exception {
    Path webApps = tempDir.resolve("webapps");
    Files.createDirectories(webApps.resolve("test"));
    String parent = HttpServer2.getWebAppsPath("test", webApps.toFile(),
        getClass().getClassLoader());
    assertEquals(tempDir.toFile().toURI().toURL() + "webapps", parent);
  }

  private void assertWebAppsPathInJar(boolean multiRelease) throws Exception {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    if (multiRelease) {
      manifest.getMainAttributes().put(Attributes.Name.MULTI_RELEASE, "true");
    }
    Path jar = tempDir.resolve(multiRelease ? "multi-release.jar" : "single-release.jar");
    try (OutputStream os = Files.newOutputStream(jar);
         JarOutputStream out = new JarOutputStream(os, manifest)) {
      out.putNextEntry(new JarEntry("webapps/"));
      out.putNextEntry(new JarEntry("webapps/test/"));
      out.putNextEntry(new JarEntry("webapps/test/index.html"));
    }
    URL jarUrl = jar.toUri().toURL();
    try (URLClassLoader loader = new URLClassLoader(new URL[] {jarUrl}, null)) {
      String parent = HttpServer2.getWebAppsPath("test",
          tempDir.resolve("webapps").toFile(), loader);
      assertEquals("jar:" + jarUrl + "!/webapps", parent);
    }
  }

}
