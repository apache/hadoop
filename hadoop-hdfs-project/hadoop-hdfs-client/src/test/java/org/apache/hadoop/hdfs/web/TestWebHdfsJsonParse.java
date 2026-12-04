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

package org.apache.hadoop.hdfs.web;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the Content-Type check in
 * {@link WebHdfsFileSystem#jsonParse(HttpURLConnection, boolean)}.
 */
public class TestWebHdfsJsonParse {

  private static final byte[] BODY =
      "{\"key\":\"value\"}".getBytes(StandardCharsets.UTF_8);

  @ParameterizedTest
  @ValueSource(strings = {"application/json",
      "application/json;charset=UTF-8", "Application/JSON",
      "application/*", "*/*"})
  public void testJsonCompatible(String contentType) {
    assertTrue(JsonUtilClient.isJsonCompatible(contentType));
  }

  @ParameterizedTest
  @ValueSource(strings = {"text/html", "text/plain", "application/xml",
      "application", ""})
  public void testNotJsonCompatible(String contentType) {
    assertFalse(JsonUtilClient.isJsonCompatible(contentType));
  }

  @Test
  public void testJsonParse() throws IOException {
    assertEquals("value", WebHdfsFileSystem.jsonParse(
        connection("application/json;charset=UTF-8"), false).get("key"));
    assertEquals("value", WebHdfsFileSystem.jsonParse(
        connection(null), true).get("key"));
    IOException e = assertThrows(IOException.class,
        () -> WebHdfsFileSystem.jsonParse(connection("text/html"), true));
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
      public int getContentLength() {
        return BODY.length;
      }

      @Override
      public String getContentType() {
        return contentType;
      }

      @Override
      public InputStream getInputStream() {
        return new ByteArrayInputStream(BODY);
      }

      @Override
      public InputStream getErrorStream() {
        return new ByteArrayInputStream(BODY);
      }
    };
  }
}
