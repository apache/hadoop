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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;

import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.http.HttpServer2;
import org.glassfish.jersey.server.ResourceConfig;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Unit tests for {@link QueryParamLowercaseFilter}, which restores
 * case-insensitive WebHDFS query parameter names (HDFS-18049).
 */
public class TestQueryParamLowercaseFilter {

  @Test
  public void testLowercaseParameterNames() {
    assertEquals("op=LISTSTATUS&permission=700",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "OP=LISTSTATUS&PERMISSION=700"));
    assertEquals("op=gethomedirectory",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "op=gethomedirectory"));
    assertEquals("recursive=true&op=DELETE",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "Recursive=true&op=DELETE"));
  }

  @Test
  public void testParameterValuesAreUntouched() {
    // Values keep their case and any percent encoding; only names change.
    assertEquals("op=LISTSTATUS&destination=%2Ftmp%2FupperCase",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "op=LISTSTATUS&DESTINATION=%2Ftmp%2FupperCase"));
    assertEquals("user.name=Alice&op=SETOWNER",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "user.name=Alice&OP=SETOWNER"));
  }

  @Test
  public void testParameterWithoutValue() {
    assertEquals("flag&op=LISTSTATUS",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "FLAG&OP=LISTSTATUS"));
  }

  /**
   * Pins the declared known limitation: parameter names are case-folded
   * only in their raw (still percent-encoded) form, so a percent-encoded
   * name such as {@code %4F%50} (which decodes to {@code OP}) keeps its
   * decoded spelling and is not rewritten to the lower-case name the
   * resources match on. The transform only folds the case of the raw
   * escape letters, which does not change what the name decodes to.
   */
  @Test
  public void testPercentEncodedParameterNameStaysAsIs() {
    // Raw transform: only the escape letters are folded, the escapes
    // themselves are neither decoded nor removed.
    assertEquals("%4f%50=GET",
        QueryParamLowercaseFilter.lowercaseParameterNames("%4F%50=GET"));

    // The plain name lowers as usual.
    assertEquals("op=X",
        QueryParamLowercaseFilter.lowercaseParameterNames("OP=X"));

    // And the limitation itself: the percent-encoded name still decodes
    // to the mixed-case "OP" after the transform, so such a request is
    // not matched by the lower-case @QueryParam names.
    assertEquals("OP", URLDecoder.decode("%4f%50", StandardCharsets.UTF_8));
  }

  @Test
  public void testDuplicateAndEmptyParameters() {
    assertEquals("op=LISTSTATUS&op=GETCONTENTSUMMARY&&x=1",
        QueryParamLowercaseFilter.lowercaseParameterNames(
            "op=LISTSTATUS&Op=GETCONTENTSUMMARY&&x=1"));
  }

  @Test
  public void testReplaceRawQueryPreservesPathAndFragment()
      throws Exception {
    URI uri = new URI("http://nn:9870/webhdfs/v1/tmp?OP=LISTSTATUS#frag");
    String newQuery = QueryParamLowercaseFilter.lowercaseParameterNames(
        uri.getRawQuery());
    URI rewritten = QueryParamLowercaseFilter.replaceRawQuery(uri, newQuery);
    assertEquals(new URI("http://nn:9870/webhdfs/v1/tmp?op=LISTSTATUS#frag"),
        rewritten);
    assertEquals("op=LISTSTATUS", rewritten.getRawQuery());
    assertEquals("/webhdfs/v1/tmp", rewritten.getRawPath());
    assertEquals("frag", rewritten.getRawFragment());
  }

  @Test
  public void testFilterRewritesNonStandardCaseParameterNames()
      throws Exception {
    // The JIRA scenario: OP, PERMISSION and Recursive with non-standard
    // case, sent through the Jersey 2 request filter itself.
    URI requestUri = new URI("http://nn:9870/webhdfs/v1/tmp"
        + "?OP=LISTSTATUS&PERMISSION=700&Recursive=true");
    ContainerRequestContext ctx = newMockRequestContext(requestUri);

    new QueryParamLowercaseFilter().filter(ctx);

    Mockito.verify(ctx).setRequestUri(new URI("http://nn:9870/webhdfs/v1/tmp"
        + "?op=LISTSTATUS&permission=700&recursive=true"));
  }

  @Test
  public void testFilterDoesNotRewriteAlreadyLowercaseQuery()
      throws Exception {
    URI requestUri = new URI("http://nn:9870/webhdfs/v1/tmp"
        + "?op=liststatus&permission=700&recursive=true");
    ContainerRequestContext ctx = newMockRequestContext(requestUri);

    new QueryParamLowercaseFilter().filter(ctx);

    Mockito.verify(ctx, Mockito.never()).setRequestUri(
        Mockito.any(URI.class));
  }

  @Test
  public void testFilterIsNoOpWithoutQuery() throws Exception {
    ContainerRequestContext ctx = newMockRequestContext(
        new URI("http://nn:9870/webhdfs/v1/tmp"));

    new QueryParamLowercaseFilter().filter(ctx);

    Mockito.verify(ctx, Mockito.never()).setRequestUri(
        Mockito.any(URI.class));
  }

  private static ContainerRequestContext newMockRequestContext(
      URI requestUri) {
    UriInfo uriInfo = Mockito.mock(UriInfo.class);
    Mockito.when(uriInfo.getRequestUri()).thenReturn(requestUri);
    ContainerRequestContext ctx =
        Mockito.mock(ContainerRequestContext.class);
    Mockito.when(ctx.getUriInfo()).thenReturn(uriInfo);
    // Sanity-check the mock wiring the filter relies on.
    assertSame(requestUri, ctx.getUriInfo().getRequestUri());
    return ctx;
  }

  /**
   * Minimal WebHDFS-shaped JAX-RS resource served through a live Jersey 2
   * {@link org.glassfish.jersey.servlet.ServletContainer}. Like the real
   * {@code NamenodeWebHdfsMethods}, the operation is resolved through
   * {@code @QueryParam("op")} and a missing operation fails with 400, while
   * PERMISSION and Recursive take effect only if they are injected.
   */
  @Path("/webhdfs/v1{path:.*}")
  public static class StubWebHdfsResource {

    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public String get(@QueryParam("op") String op) {
      requireOp(op);
      return "{\"op\":\"" + op + "\"}";
    }

    @POST
    @Produces(MediaType.APPLICATION_JSON)
    public String post(@QueryParam("op") String op,
        @QueryParam("permission") String permission) {
      requireOp(op);
      return "{\"op\":\"" + op + "\",\"permission\":\"" + permission + "\"}";
    }

    @DELETE
    @Produces(MediaType.APPLICATION_JSON)
    public String delete(@QueryParam("op") String op,
        @QueryParam("recursive") String recursive) {
      requireOp(op);
      return "{\"op\":\"" + op + "\",\"recursive\":\"" + recursive + "\"}";
    }

    private static void requireOp(String op) {
      if (op == null) {
        // Same failure shape as WebHDFS for a missing or unrecognized op.
        throw new WebApplicationException(
            Response.status(Response.Status.BAD_REQUEST).build());
      }
    }
  }

  private HttpServer2 server;

  private void startStubServer() throws IOException {
    ResourceConfig config = new ResourceConfig();
    // Registered exactly like NameNodeHttpServer registers it.
    config.register(QueryParamLowercaseFilter.class);
    config.register(StubWebHdfsResource.class);
    server = new HttpServer2.Builder()
        // "hdfs" has a webapps directory on the classpath, which
        // HttpServer2 requires (its static resources root).
        .setName("hdfs")
        .addEndpoint(URI.create("http://localhost:0"))
        .setFindPort(true)
        .setConf(new Configuration())
        .build();
    server.addJerseyResourceConfig(config, "/*", null);
    server.start();
  }

  private void stopStubServer() throws Exception {
    if (server != null) {
      server.stop();
      server = null;
    }
  }

  private String stubBaseUrl() {
    return "http://" + server.getConnectorAddress(0).getHostString() + ":"
        + server.getConnectorAddress(0).getPort();
  }

  /**
   * Issues a raw HTTP request against the stub server and asserts the
   * response code, returning the response body.
   */
  private String httpRequest(String method, String query, int expectedCode)
      throws IOException {
    return httpRequest(new URL(stubBaseUrl() + query), method, expectedCode);
  }

  /**
   * Issues a raw HTTP request against the given URL and asserts the
   * response code, returning the response body.
   */
  private String httpRequest(URL url, String method, int expectedCode)
      throws IOException {
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    try {
      assertEquals(expectedCode, conn.getResponseCode(),
          "Unexpected response code for " + method + " " + url);
      InputStream in = conn.getResponseCode() < 400
          ? conn.getInputStream() : conn.getErrorStream();
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      if (in != null) {
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) > 0) {
          out.write(buf, 0, n);
        }
        in.close();
      }
      return new String(out.toByteArray(), StandardCharsets.UTF_8);
    } finally {
      conn.disconnect();
    }
  }

  @Test
  public void testListStatusThroughLiveJerseyContainer() throws Exception {
    startStubServer();
    try {
      // HDFS-18049 failure shape 1: before the fix, OP=LISTSTATUS failed
      // with 400 because Jersey 2 only matched the lower-case parameter name.
      String body = httpRequest("GET", "/webhdfs/v1/tmp?OP=LISTSTATUS", 200);
      assertTrue(body.contains("\"op\":\"LISTSTATUS\""),
          "OP=LISTSTATUS should be honored through the rewritten URI: "
          + body);

      // Already standard-case requests keep working unchanged.
      body = httpRequest("GET", "/webhdfs/v1/tmp?op=LISTSTATUS", 200);
      assertTrue(body.contains("\"op\":\"LISTSTATUS\""), body);

      // A missing op parameter still fails with 400, pinning that the
      // 200 responses above come from real parameter injection and not
      // from the resource ignoring its parameters.
      httpRequest("GET", "/webhdfs/v1/tmp", 400);
    } finally {
      stopStubServer();
    }
  }

  @Test
  public void testPermissionAndRecursiveThroughLiveJerseyContainer()
      throws Exception {
    startStubServer();
    try {
      // HDFS-18049 failure shape 2: before the fix, PERMISSION=700 was
      // silently ignored (injected as null) on a POST.
      String body = httpRequest("POST",
          "/webhdfs/v1/tmp?OP=MKDIRS&PERMISSION=700", 200);
      assertTrue(body.contains("\"permission\":\"700\""),
          "PERMISSION=700 should take effect through the rewritten URI: "
          + body);

      // HDFS-18049 failure shape 2 continued: Recursive=true was silently
      // ignored on a DELETE, so a non-empty directory delete failed.
      body = httpRequest("DELETE",
          "/webhdfs/v1/tmp?OP=DELETE&Recursive=true", 200);
      assertTrue(body.contains("\"recursive\":\"true\""),
          "Recursive=true should take effect through the rewritten URI: "
          + body);

      // Standard-case parameters keep their values.
      body = httpRequest("DELETE",
          "/webhdfs/v1/tmp?op=DELETE&recursive=false", 200);
      assertTrue(body.contains("\"recursive\":\"false\""), body);
    } finally {
      stopStubServer();
    }
  }

  /**
   * HTTP-level case through the real production resource: a
   * {@link MiniDFSCluster} WebHDFS request with ?OP=LISTSTATUS is served by
   * {@code NamenodeWebHdfsMethods} itself (the NameNode HTTP server
   * registers {@link QueryParamLowercaseFilter} via
   * {@code NameNodeHttpServer}), so the rewritten URI must be honored end
   * to end by the NameNode's own Jersey 2 ServletContainer. Before the
   * fix, the non-standard-case op name failed with 400 because Jersey 2
   * only matched the lower-case parameter name.
   */
  @Test
  public void testListStatusThroughRealNamenodeWebHdfsMethods()
      throws Exception {
    final Configuration conf = new HdfsConfiguration();
    final MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf)
        .numDataNodes(1).build();
    try {
      cluster.waitActive();
      final DistributedFileSystem fs = cluster.getFileSystem();
      final org.apache.hadoop.fs.Path dir =
          new org.apache.hadoop.fs.Path("/querycase");
      assertTrue(fs.mkdirs(dir));
      DFSTestUtil.createFile(fs,
          new org.apache.hadoop.fs.Path(dir, "file.txt"), 1024, (short) 1,
          0);

      final InetSocketAddress addr = cluster.getNameNode().getHttpAddress();
      final String prefix = WebHdfsFileSystem.PATH_PREFIX + dir.toString();

      // HDFS-18049 failure shape: before the fix, OP=LISTSTATUS failed
      // with 400 through the real production resource, because Jersey 2
      // only injected the lower-case parameter name.
      String body = httpRequest(new URL("http", addr.getHostString(),
          addr.getPort(), prefix + "?OP=LISTSTATUS"), "GET", 200);
      assertTrue(body.contains("FileStatuses"),
          "OP=LISTSTATUS should return a listing through the rewritten "
          + "URI: " + body);
      assertTrue(body.contains("\"pathSuffix\":\"file.txt\""),
          "The listing should contain the created file: " + body);

      // Already standard-case requests keep working unchanged.
      body = httpRequest(new URL("http", addr.getHostString(),
          addr.getPort(), prefix + "?op=LISTSTATUS"), "GET", 200);
      assertTrue(body.contains("FileStatuses"), body);

      // A missing op parameter still fails with 400 through the real
      // resource, pinning that the 200 responses above come from real
      // parameter injection and not from the resource ignoring its
      // parameters.
      httpRequest(new URL("http", addr.getHostString(), addr.getPort(),
          prefix), "GET", 400);
    } finally {
      cluster.shutdown();
    }
  }
}
