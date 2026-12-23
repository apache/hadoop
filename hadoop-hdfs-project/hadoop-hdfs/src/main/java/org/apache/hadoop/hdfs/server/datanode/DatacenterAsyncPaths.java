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

import java.io.IOException;
import java.nio.file.Path;

import org.apache.hadoop.classification.InterfaceAudience;

/** Path components required to validate and publish native async replica files. */
@InterfaceAudience.Private
public final class DatacenterAsyncPaths {
  private DatacenterAsyncPaths() {
  }

  public static Path requireParent(Path path) throws IOException {
    Path parent = path.getParent();
    if (parent == null) {
      throw new IOException("Async replica path requires a parent directory: " + path);
    }
    return parent;
  }

  public static String requireFileName(Path path) throws IOException {
    Path name = path.getFileName();
    if (name == null) {
      throw new IOException("Async replica path requires a file name: " + path);
    }
    return name.toString();
  }
}
