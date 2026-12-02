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
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;

import org.json.simple.JSONObject;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link HttpFSUtils#jsonParse(HttpURLConnection)}
 * content-type handling, which parses the response Content-Type with
 * plain string handling instead of JAX-RS.
 */
public class TestHttpFSUtilsJsonParse {

  private static final String BODY = "{\"key\":\"value\"}";

  private static HttpURLConnection stubConnection(final String contentType) {
    try {
      return new HttpURLConnection(
          URI.create("http://localhost:1/webhdfs/v1/").toURL()) {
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
              BODY.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public OutputStream getOutputStream() throws IOException {
          throw new IOException("not supported by this stub");
        }
      };
    } catch (IOException e) {
      throw new IllegalArgumentException(e);
    }
  }

  @Test
  public void testApplicationJsonWithParametersAccepted()
      throws IOException {
    Object json = HttpFSUtils.jsonParse(
        stubConnection("application/json;charset=UTF-8"));
    assertEquals("value", ((JSONObject) json).get("key"));
  }

  @Test
  public void testApplicationJsonCaseInsensitiveAccepted()
      throws IOException {
    Object json = HttpFSUtils.jsonParse(
        stubConnection("Application/JSON"));
    assertEquals("value", ((JSONObject) json).get("key"));
  }

  @Test
  public void testTextHtmlRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> HttpFSUtils.jsonParse(stubConnection("text/html")));
    assertEquals("Content-Type \"text/html\" is incompatible with"
        + " \"application/json\" (parsed=\"text/html\")",
        e.getMessage());
  }

  @Test
  public void testNullContentTypeAccepted() throws IOException {
    Object json = HttpFSUtils.jsonParse(stubConnection(null));
    assertEquals("value", ((JSONObject) json).get("key"));
  }

  @Test
  public void testApplicationWildcardRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> HttpFSUtils.jsonParse(stubConnection("application/*")));
    assertEquals("Content-Type \"application/*\" is incompatible with"
        + " \"application/json\" (parsed=\"application/*\")",
        e.getMessage());
  }

  @Test
  public void testFullWildcardRejected() throws IOException {
    IOException e = assertThrows(IOException.class,
        () -> HttpFSUtils.jsonParse(stubConnection("*/*")));
    assertEquals("Content-Type \"*/*\" is incompatible with"
        + " \"application/json\" (parsed=\"*/*\")",
        e.getMessage());
  }
}
