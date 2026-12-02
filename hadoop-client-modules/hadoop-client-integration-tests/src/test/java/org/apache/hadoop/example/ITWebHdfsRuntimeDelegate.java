/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.hadoop.example;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.net.URLClassLoader;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import org.slf4j.LoggerFactory;

import org.apache.hadoop.hdfs.web.WebHdfsFileSystem;

/**
 * HADOOP-20034: the shaded client runtime must bundle a JAX-RS RuntimeDelegate
 * implementation so that WebHdfsFileSystem.jsonParse can parse Content-Type via
 * MediaType.valueOf. The minicluster jar also ships a shaded delegate, which masks
 * a missing one in the runtime jar when both are on the classpath. This test loads
 * only the api and runtime jars in an isolated classloader (no minicluster) and
 * exercises the same MediaType.valueOf call that jsonParse makes.
 */
public class ITWebHdfsRuntimeDelegate {

  private static URL codeSource(Class<?> clazz) {
    return clazz.getProtectionDomain().getCodeSource().getLocation();
  }

  @Test
  public void runtimeJarProvidesRuntimeDelegate() throws Exception {
    // api jar (WebHdfsFileSystem), runtime jar (shaded JAX-RS API and Jersey),
    // plus the unshaded slf4j API the runtime expects downstream to provide.
    List<URL> urls = new ArrayList<>();
    urls.add(codeSource(WebHdfsFileSystem.class));
    urls.add(codeSource(Class.forName(
        "org.apache.hadoop.shaded.javax.ws.rs.core.MediaType")));
    urls.add(codeSource(LoggerFactory.class));

    // null parent: only the jars above plus the bootstrap classes are visible,
    // so the minicluster jar cannot supply the delegate.
    try (URLClassLoader isolated =
        new URLClassLoader(urls.toArray(new URL[0]), null)) {
      // FactoryFinder may consult the thread context classloader; point it at
      // the isolated loader so minicluster cannot mask a missing delegate.
      ClassLoader previous = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(isolated);
      try {
        Class<?> mediaType = isolated.loadClass(
            "org.apache.hadoop.shaded.javax.ws.rs.core.MediaType");
        Method valueOf = mediaType.getMethod("valueOf", String.class);
        Object parsed = valueOf.invoke(null, "application/json; charset=UTF-8");
        assertNotNull(parsed, "MediaType.valueOf returned null");
        assertTrue(parsed.toString().contains("application/json"),
            "Unexpected MediaType: " + parsed);
      } finally {
        Thread.currentThread().setContextClassLoader(previous);
      }
    }
  }
}