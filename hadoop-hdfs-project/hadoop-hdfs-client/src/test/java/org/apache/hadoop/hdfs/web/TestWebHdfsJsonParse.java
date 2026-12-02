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
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link WebHdfsFileSystem#jsonParse(HttpURLConnection,
 * boolean)} content-type handling, which parses the response Content-Type
 * with plain string handling instead of JAX-RS.
 */
public class TestWebHdfsJsonParse {

  private static final String BODY = "{\"key\":\"value\"}";

  private static HttpURLConnection stubConnection(
      final String contentType, final String body,
      final boolean useErrorStream) {
    return new HttpURLConnection(url()) {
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
        return body.getBytes(StandardCharsets.UTF_8).length;
      }

      @Override
      public String getContentType() {
        return contentType;
      }

      @Override
      public InputStream getInputStream() {
        return new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
      }

      @Override
      public InputStream getErrorStream() {
        return new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
      }

      @Override
      public OutputStream getOutputStream() throws IOException {
        throw new IOException("not supported by this stub");
      }
    };
  }

  private static URL url() {
    try {
      return URI.create("http://localhost:1/webhdfs/v1/").toURL();
    } catch (IOException e) {
      throw new IllegalArgumentException(e);
    }
  }

  private static Map<?, ?> jsonParse(String contentType,
      boolean useErrorStream) throws IOException {
    return WebHdfsFileSystem.jsonParse(
        stubConnection(contentType, BODY, useErrorStream), useErrorStream);
  }

  @Test
  public void testPlainApplicationJsonAccepted() throws IOException {
    Map<?, ?> json = jsonParse("application/json", false);
    assertEquals("value", json.get("key"));
  }

  @Test
  public void testApplicationJsonWithParametersAccepted()
      throws IOException {
    Map<?, ?> json = jsonParse("application/json;charset=UTF-8", false);
    assertEquals("value", json.get("key"));
  }

  @Test
  public void testApplicationJsonCaseInsensitiveAccepted()
      throws IOException {
    Map<?, ?> json = jsonParse("Application/JSON", false);
    assertEquals("value", json.get("key"));
  }

  @Test
  public void testNullContentTypeAccepted() throws IOException {
    Map<?, ?> json = jsonParse(null, false);
    assertEquals("value", json.get("key"));
  }

  @Test
  public void testTextHtmlRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> jsonParse("text/html", false));
    assertEquals("Content-Type \"text/html\" is incompatible with"
        + " \"application/json\" (parsed=\"text/html\")",
        e.getMessage());
  }

  @Test
  public void testApplicationWildcardRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> jsonParse("application/*", false));
    assertEquals("Content-Type \"application/*\" is incompatible with"
        + " \"application/json\" (parsed=\"application/*\")",
        e.getMessage());
  }

  @Test
  public void testFullWildcardRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> jsonParse("*/*", false));
    assertEquals("Content-Type \"*/*\" is incompatible with"
        + " \"application/json\" (parsed=\"*/*\")",
        e.getMessage());
  }

  @Test
  public void testErrorStreamPathParsesJson() throws IOException {
    Map<?, ?> json = jsonParse("application/json;charset=UTF-8", true);
    assertTrue(json.containsKey("key"));
  }

  @Test
  public void testErrorStreamPathRejectsNonJson() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> jsonParse("text/plain", true));
    assertEquals("Content-Type \"text/plain\" is incompatible with"
        + " \"application/json\" (parsed=\"text/plain\")",
        e.getMessage());
  }
}
