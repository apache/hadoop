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

package org.apache.hadoop.fs.http.client;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests for the Content-Type check in
 * {@link HttpFSUtils#jsonParse(HttpURLConnection)}.
 */
public class TestHttpFSUtilsJsonParse {

  @Test
  public void testJsonParse() throws IOException {
    assertEquals("value", ((Map<?, ?>) HttpFSUtils.jsonParse(
        connection("application/json;charset=UTF-8"))).get("key"));
    assertEquals("value", ((Map<?, ?>) HttpFSUtils.jsonParse(
        connection(null))).get("key"));
    IOException e = assertThrows(IOException.class,
        () -> HttpFSUtils.jsonParse(connection("text/html")));
    assertEquals("Content-Type \"text/html\" is incompatible with"
        + " \"application/json\"", e.getMessage());
  }

  private static HttpURLConnection connection(String contentType)
      throws IOException {
    return new HttpURLConnection(URI.create("http://localhost/").toURL()) {
      @Override
      public void connect() {
        // no-op
      }

      @Override
      public void disconnect() {
        // no-op
      }

      @Override
      public boolean usingProxy() {
        return false;
      }

      @Override
      public String getContentType() {
        return contentType;
      }

      @Override
      public InputStream getInputStream() {
        return new ByteArrayInputStream(
            "{\"key\":\"value\"}".getBytes(StandardCharsets.UTF_8));
      }
    };
  }
}
