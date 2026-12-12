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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configuration.IntegerRanges;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.http.HttpServer2.QuotingInputFilter.RequestQuoter;
import org.apache.hadoop.http.resource.JerseyResource;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.net.ServerSocketUtil;
import org.apache.hadoop.security.Groups;
import org.apache.hadoop.security.ShellBasedUnixGroupsMapping;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.server.AuthenticationFilter;
import org.apache.hadoop.security.authorize.AccessControlList;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.hadoop.util.JsonUtils;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.commons.io.IOUtils;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.ServerConnector;
import org.apache.hadoop.test.GenericTestUtils;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.handler.StatisticsHandler;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletContext;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletRequestWrapper;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.core.MediaType;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

public class TestHttpServer extends HttpServerFunctionalTest {
  static final Logger LOG = LoggerFactory.getLogger(TestHttpServer.class);
  private static HttpServer2 server;
  private static final int MAX_THREADS = 10;

  @SuppressWarnings("serial")
  public static class EchoMapServlet extends HttpServlet {
    @SuppressWarnings("unchecked")
    @Override
    public void doGet(HttpServletRequest request,
                      HttpServletResponse response
                      ) throws ServletException, IOException {
      response.setContentType(MediaType.TEXT_PLAIN + "; " + JettyUtils.UTF_8);
      PrintWriter out = response.getWriter();
      Map<String, String[]> params = request.getParameterMap();
      SortedSet<String> keys = new TreeSet<String>(params.keySet());
      for(String key: keys) {
        out.print(key);
        out.print(':');
        String[] values = params.get(key);
        if (values.length > 0) {
          out.print(values[0]);
          for(int i=1; i < values.length; ++i) {
            out.print(',');
            out.print(values[i]);
          }
        }
        out.print('\n');
      }
      out.close();
    }    
  }

  /** Writes back the path info exactly as the container parsed it. */
  @SuppressWarnings("serial")
  public static class PathInfoServlet extends HttpServlet {
    @Override
    public void doGet(HttpServletRequest request, HttpServletResponse response)
        throws IOException {
      response.setContentType("text/plain; charset=utf-8");
      response.setStatus(HttpServletResponse.SC_OK);
      try (PrintWriter out = response.getWriter()) {
        out.println(request.getPathInfo());
      }
    }
  }

  @SuppressWarnings("serial")
  public static class EchoServlet extends HttpServlet {
    @SuppressWarnings("unchecked")
    @Override
    public void doGet(HttpServletRequest request,
                      HttpServletResponse response
                      ) throws ServletException, IOException {
      response.setContentType(MediaType.TEXT_PLAIN + "; " + JettyUtils.UTF_8);
      PrintWriter out = response.getWriter();
      SortedSet<String> sortedKeys = new TreeSet<String>();
      Enumeration<String> keys = request.getParameterNames();
      while(keys.hasMoreElements()) {
        sortedKeys.add(keys.nextElement());
      }
      for(String key: sortedKeys) {
        out.print(key);
        out.print(':');
        out.print(request.getParameter(key));
        out.print('\n');
      }
      out.close();
    }    
  }

  @SuppressWarnings("serial")
  public static class HtmlContentServlet extends HttpServlet {
    @Override
    public void doGet(HttpServletRequest request,
                      HttpServletResponse response
                      ) throws ServletException, IOException {
      response.setContentType(MediaType.TEXT_HTML + "; " + JettyUtils.UTF_8);
      PrintWriter out = response.getWriter();
      out.print("hello world");
      out.close();
    }
  }

  /**
   * Stands in for a JAX-RS resource that picks its own content type: it drops
   * whatever QuotingInputFilter left on the response, then sets the type the
   * way Jersey does, through a header.
   */
  @SuppressWarnings("serial")
  public static class OwnContentTypeServlet extends HttpServlet {
    @Override
    public void doGet(HttpServletRequest request,
                      HttpServletResponse response
                      ) throws ServletException, IOException {
      JettyUtils.clearContentType(response);
      response.addHeader("Content-Type", request.getParameter("type"));
      response.setStatus(HttpServletResponse.SC_OK);
    }
  }

  /**
   * Refuses every request with a message, the way the authentication and CSRF
   * filters do; with ?mark=true it marks the refusal the way they mark theirs.
   */
  @SuppressWarnings("serial")
  public static class RefusingServlet extends HttpServlet {
    static final String DETAIL = "refused-for-a-reason";

    @Override
    protected void service(HttpServletRequest request,
        HttpServletResponse response) throws IOException {
      if (Boolean.parseBoolean(request.getParameter("mark"))) {
        request.setAttribute(
            AuthenticationFilter.ERROR_MESSAGE_FOR_ANY_METHOD_ATTRIBUTE,
            Boolean.TRUE);
      }
      response.sendError(HttpServletResponse.SC_FORBIDDEN, DETAIL);
    }
  }

  /**
   * Redirects with a context-absolute path, the way WebServlet, the webapp
   * Dispatcher and the YARN proxy redirect.
   */
  @SuppressWarnings("serial")
  public static class RedirectingServlet extends HttpServlet {
    static final String TARGET = "/echo?redirected=true";

    @Override
    protected void doGet(HttpServletRequest request,
        HttpServletResponse response) throws IOException {
      response.sendRedirect(TARGET);
    }
  }

  @BeforeAll
  public static void setup() throws Exception {
    Configuration conf = new Configuration();
    conf.setInt(HttpServer2.HTTP_MAX_THREADS_KEY, MAX_THREADS);
    conf.setBoolean(
        CommonConfigurationKeysPublic.HADOOP_HTTP_METRICS_ENABLED, true);
    server = createTestServer(conf);
    server.addServlet("echo", "/echo", EchoServlet.class);
    server.addServlet("pathinfo", "/pathinfo/*", PathInfoServlet.class);
    server.addServlet("echomap", "/echomap", EchoMapServlet.class);
    server.addServlet("htmlcontent", "/htmlcontent", HtmlContentServlet.class);
    server.addServlet("longheader", "/longheader", LongHeaderServlet.class);
    server.addServlet("owncontenttype", "/owncontenttype",
        OwnContentTypeServlet.class);
    server.addServlet("refusing", "/refusing", RefusingServlet.class);
    server.addServlet("redirecting", "/redirecting",
        RedirectingServlet.class);
    server.addJerseyResourcePackage(
        JerseyResource.class.getPackage().getName(), "/jersey/*");
    server.start();
    baseUrl = getServerURL(server);
    LOG.info("HTTP server started: "+ baseUrl);
  }
  
  @AfterAll
  public static void cleanup() throws Exception {
    server.stop();
  }
  
  /** Test the maximum number of threads cannot be exceeded. */
  @Test public void testMaxThreads() throws Exception {
    int clientThreads = MAX_THREADS * 10;
    Executor executor = Executors.newFixedThreadPool(clientThreads);
    // Run many clients to make server reach its maximum number of threads
    final CountDownLatch ready = new CountDownLatch(clientThreads);
    final CountDownLatch start = new CountDownLatch(1);
    for (int i = 0; i < clientThreads; i++) {
      executor.execute(new Runnable() {
        @Override
        public void run() {
          ready.countDown();
          try {
            start.await();
            assertEquals("a:b\nc:d\n",
                         readOutput(new URL(baseUrl, "/echo?a=b&c=d")));
            int serverThreads = server.webServer.getThreadPool().getThreads();
            assertTrue(serverThreads <= MAX_THREADS,
                "More threads are started than expected, Server Threads count: " + serverThreads);
            System.out.println("Number of threads = " + serverThreads +
                " which is less or equal than the max = " + MAX_THREADS);
          } catch (Exception e) {
            // do nothing
          }
        }
      });
    }
    // Start the client threads when they are all ready
    ready.await();
    start.countDown();
  }

  /**
   * Test that the number of acceptors and selectors can be configured by
   * trying to configure more of them than would be allowed based on the
   * maximum thread count.
   */
  @Test
  public void testAcceptorSelectorConfigurability() throws Exception {
    Configuration conf = new Configuration();
    conf.setInt(HttpServer2.HTTP_MAX_THREADS_KEY, MAX_THREADS);
    conf.setInt(HttpServer2.HTTP_ACCEPTOR_COUNT_KEY, MAX_THREADS - 2);
    conf.setInt(HttpServer2.HTTP_SELECTOR_COUNT_KEY, MAX_THREADS - 2);
    HttpServer2 badserver = createTestServer(conf);
    try {
      badserver.start();
      // Should not succeed
      fail();
    } catch (IOException ioe) {
      assertTrue(ioe.getCause() instanceof IllegalStateException);
    }
  }
  
  @Test public void testEcho() throws Exception {
    assertEquals("a:b\nc:d\n", 
                 readOutput(new URL(baseUrl, "/echo?a=b&c=d")));
    assertEquals("a:b\nc&lt;:d\ne:&gt;\n", 
                 readOutput(new URL(baseUrl, "/echo?a=b&c<=d&e=>")));    
  }
  
  /** Test the echo map servlet that uses getParameterMap. */
  @Test public void testEchoMap() throws Exception {
    assertEquals("a:b\nc:d\n", 
                 readOutput(new URL(baseUrl, "/echomap?a=b&c=d")));
    assertEquals("a:b,&gt;\nc&lt;:d\n", 
                 readOutput(new URL(baseUrl, "/echomap?a=b&c<=d&a=>")));
  }

  @Test public void testLongHeader() throws Exception {
    URL url = new URL(baseUrl, "/longheader");
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    testLongHeader(conn);
  }

  @Test public void testContentTypes() throws Exception {
    // Static CSS files should have text/css
    URL cssUrl = new URL(baseUrl, "/static/test.css");
    HttpURLConnection conn = (HttpURLConnection)cssUrl.openConnection();
    conn.connect();
    assertEquals(200, conn.getResponseCode());
    assertEquals("text/css", conn.getContentType());

    // Servlets should have text/plain with proper encoding by default
    URL servletUrl = new URL(baseUrl, "/echo?a=b");
    conn = (HttpURLConnection)servletUrl.openConnection();
    conn.connect();
    assertEquals(200, conn.getResponseCode());
    assertEquals(MediaType.TEXT_PLAIN + ";" + JettyUtils.UTF_8,
        conn.getContentType());

    // We should ignore parameters for mime types - ie a parameter
    // ending in .css should not change mime type
    servletUrl = new URL(baseUrl, "/echo?a=b.css");
    conn = (HttpURLConnection)servletUrl.openConnection();
    conn.connect();
    assertEquals(200, conn.getResponseCode());
    assertEquals(MediaType.TEXT_PLAIN + ";" + JettyUtils.UTF_8,
        conn.getContentType());

    // Servlets that specify text/html should get that content type
    servletUrl = new URL(baseUrl, "/htmlcontent");
    conn = (HttpURLConnection)servletUrl.openConnection();
    conn.connect();
    assertEquals(200, conn.getResponseCode());
    assertEquals(MediaType.TEXT_HTML + ";" + JettyUtils.UTF_8,
        conn.getContentType());
  }

  /**
   * A resource that clears the content type QuotingInputFilter set, then picks
   * its own, must not be given a charset back.
   * <p>
   * Jetty 12 remembers that a charset had been set explicitly even after the
   * content type carrying it is cleared, and appends that memory to the next
   * content type - as ";charset=null" for a type with no charset of its own.
   * Only types that assume a charset, application/json among them, escape it,
   * which is why octet-stream and xml are the ones asserted here.
   */
  @Test
  public void testClearedContentTypeCarriesNoCharset() throws Exception {
    for (String type : new String[] {MediaType.APPLICATION_OCTET_STREAM,
        MediaType.APPLICATION_XML, MediaType.APPLICATION_JSON}) {
      URL url = new URL(baseUrl, "/owncontenttype?type=" + type);
      HttpURLConnection conn = (HttpURLConnection) url.openConnection();
      conn.connect();
      assertEquals(HttpServletResponse.SC_OK, conn.getResponseCode());
      assertEquals(type, conn.getContentType(),
          "the cleared charset came back for " + type);
      conn.disconnect();
    }
  }

  /**
   * An error on a method Jetty writes no error page for goes back as it did on
   * Jetty 9.4 - with no body - unless it is marked as one whose message the
   * caller has to read. On 9.4 that message was in the reason phrase; Jetty 12
   * sends none, so a marked error gets the error page whatever the method.
   */
  @Test
  public void testErrorBodyOnlyForMarkedErrorsOnOtherMethods()
      throws Exception {
    for (String method : new String[] {"PUT", "DELETE"}) {
      HttpURLConnection conn = refusal(method, false);
      assertEquals(HttpServletResponse.SC_FORBIDDEN, conn.getResponseCode());
      assertEquals(0, conn.getContentLength(),
          "an unmarked " + method + " error grew a body");
      conn.disconnect();

      conn = refusal(method, true);
      assertEquals(HttpServletResponse.SC_FORBIDDEN, conn.getResponseCode());
      assertThat(errorBody(conn))
          .as("a marked " + method + " error lost its message")
          .contains(RefusingServlet.DETAIL);
      conn.disconnect();
    }
    // GET keeps the error page Jetty always wrote for it, marked or not.
    HttpURLConnection conn = refusal("GET", false);
    assertEquals(HttpServletResponse.SC_FORBIDDEN, conn.getResponseCode());
    assertThat(errorBody(conn)).contains(RefusingServlet.DETAIL);
    conn.disconnect();
  }

  /**
   * A redirect carries an absolute URI in Location, as it did on Jetty 9.4.
   * Jetty 12 defaults HttpConfiguration#relativeRedirectAllowed to true, which
   * leaves the bare path the servlet passed to sendRedirect in the header;
   * Hadoop reads that header back with new URL(...) - WebHdfsFileSystem does -
   * and a relative value does not parse.
   */
  @Test
  public void testRedirectLocationIsAbsolute() throws Exception {
    URL url = new URL(baseUrl, "/redirecting");
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setInstanceFollowRedirects(false);
    try {
      assertEquals(HttpURLConnection.HTTP_MOVED_TEMP, conn.getResponseCode());
      String location = conn.getHeaderField("Location");
      assertThat(location)
          .as("Location on a redirect")
          .isNotNull()
          .startsWith(baseUrl.toString());
      // What a Hadoop client does with the header it is handed.
      assertEquals("/echo", new URL(location).getPath());
    } finally {
      conn.disconnect();
    }
  }

  private static HttpURLConnection refusal(String method, boolean mark)
      throws IOException {
    URL url = new URL(baseUrl, "/refusing?mark=" + mark);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod(method);
    conn.connect();
    return conn;
  }

  private static String errorBody(HttpURLConnection conn) throws IOException {
    try (InputStream in = conn.getErrorStream()) {
      return in == null ? "" : IOUtils.toString(in, StandardCharsets.UTF_8);
    }
  }

  /**
   * /static must never list what is in it. The setting that stops it is a
   * context init parameter, which the DefaultServlet reads under a prefix of
   * its own choosing: get the prefix wrong and the parameter is not rejected,
   * it is ignored, and dirAllowed falls back to its default of true. That is
   * silent, so the endpoint is asserted rather than the setting.
   */
  @Test
  public void testStaticContextDoesNotListDirectories() throws Exception {
    URL staticUrl = new URL(baseUrl, "/static/");
    HttpURLConnection conn = (HttpURLConnection) staticUrl.openConnection();
    conn.connect();
    assertEquals(HttpServletResponse.SC_FORBIDDEN, conn.getResponseCode(),
        "/static served a directory listing");

    // The context is otherwise working, so the 403 above is dirAllowed doing
    // its job and not the whole context being broken.
    URL cssUrl = new URL(baseUrl, "/static/test.css");
    conn = (HttpURLConnection) cssUrl.openConnection();
    conn.connect();
    assertEquals(HttpServletResponse.SC_OK, conn.getResponseCode());
  }

  /**
   * A path with an empty segment has to reach the servlet, which is where
   * Hadoop decides what it means. Jetty 12 rejects one at the connector by
   * default, with a bare 400 and no body - WebHDFS clients parse a JSON
   * RemoteException out of that response, and there is nothing there to parse.
   * The ambiguities that actually matter stay rejected, so an encoded
   * separator is asserted here too.
   */
  @Test
  public void testHadoopPathsReachTheServlet() throws Exception {
    assertPathInfo("//tmp//file", "/pathinfo//tmp//file");
    // A file whose name contains a '%' arrives as %25.
    assertPathInfo("/a%b", "/pathinfo/a%25b");
    assertPathInfo("/@;%$", "/pathinfo/%40%3B%25%24");
    // A '\' is a path separator on Windows and just a character on HDFS.
    assertPathInfo("/a\\b", "/pathinfo/a%5Cb");
  }

  /**
   * The other half of the same setting: a path that would read as one thing
   * to a filter and another to a servlet still has to be refused.
   */
  @Test
  public void testAmbiguousPathsAreStillRejected() throws Exception {
    assertNotServed("an encoded path separator", "/pathinfo/tmp%2Ffile");
    assertNotServed("an encoded dot-segment", "/pathinfo/a%2E%2E%2Fb");
  }

  /**
   * The violations let through are configurable, so a deployment can refuse
   * at the connector what it has no use for. An empty value is Jetty's
   * DEFAULT mode, which refuses every path the default setting admits; taking
   * SUSPICIOUS_PATH_CHARACTERS out refuses an encoded backslash and nothing
   * else that Hadoop's paths need.
   */
  @Test
  public void testUriComplianceIsConfigurable() throws Exception {
    Configuration conf = new Configuration();
    conf.set(HttpServer2.HTTP_URI_COMPLIANCE_VIOLATIONS_KEY, "");
    HttpServer2 strict = createTestServer(conf);
    strict.addServlet("pathinfo", "/pathinfo/*", PathInfoServlet.class);
    try {
      strict.start();
      URL strictUrl = getServerURL(strict);
      assertStatus(HttpServletResponse.SC_BAD_REQUEST, strictUrl,
          "/pathinfo//tmp//file");
      assertStatus(HttpServletResponse.SC_BAD_REQUEST, strictUrl,
          "/pathinfo/a%25b");
      assertStatus(HttpServletResponse.SC_BAD_REQUEST, strictUrl,
          "/pathinfo/a%5Cb");
      assertStatus(HttpServletResponse.SC_OK, strictUrl, "/pathinfo/a/b");
    } finally {
      strict.stop();
    }

    conf.set(HttpServer2.HTTP_URI_COMPLIANCE_VIOLATIONS_KEY,
        "ambiguous_empty_segment, AMBIGUOUS_PATH_ENCODING");
    HttpServer2 noBackslash = createTestServer(conf);
    noBackslash.addServlet("pathinfo", "/pathinfo/*", PathInfoServlet.class);
    try {
      noBackslash.start();
      URL noBackslashUrl = getServerURL(noBackslash);
      assertStatus(HttpServletResponse.SC_OK, noBackslashUrl,
          "/pathinfo//tmp//file");
      assertStatus(HttpServletResponse.SC_OK, noBackslashUrl,
          "/pathinfo/a%25b");
      assertStatus(HttpServletResponse.SC_BAD_REQUEST, noBackslashUrl,
          "/pathinfo/a%5Cb");
    } finally {
      noBackslash.stop();
    }
  }

  /**
   * A Configuration built without core-default.xml, as MiniDFSCluster and
   * the Router and HttpFS tests build theirs, leaves the key unset. It must
   * get the same violations as one that loads core-default.xml.
   */
  @Test
  public void testUriComplianceDefaultWithoutCoreDefault() {
    Set<UriCompliance.Violation> expected = EnumSet.of(
        UriCompliance.Violation.AMBIGUOUS_EMPTY_SEGMENT,
        UriCompliance.Violation.AMBIGUOUS_PATH_ENCODING,
        UriCompliance.Violation.SUSPICIOUS_PATH_CHARACTERS);
    assertEquals(expected,
        HttpServer2.getUriCompliance(new Configuration(false)).getAllowed());
    assertEquals(expected,
        HttpServer2.getUriCompliance(new Configuration()).getAllowed());
  }

  @Test
  public void testUnknownUriComplianceViolationIsRefused() {
    Configuration conf = new Configuration();
    conf.set(HttpServer2.HTTP_URI_COMPLIANCE_VIOLATIONS_KEY,
        "AMBIGUOUS_EMPTY_SEGMENT,NOT_A_VIOLATION");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> HttpServer2.getUriCompliance(conf));
    assertThat(e.getMessage()).contains("NOT_A_VIOLATION")
        .contains(HttpServer2.HTTP_URI_COMPLIANCE_VIOLATIONS_KEY);
  }

  private static void assertStatus(int expected, URL base, String path)
      throws Exception {
    HttpURLConnection conn =
        (HttpURLConnection) new URL(base, path).openConnection();
    conn.connect();
    assertEquals(expected, conn.getResponseCode(), path);
  }

  private static void assertPathInfo(String expected, String path)
      throws Exception {
    URL url = new URL(baseUrl, path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.connect();
    assertEquals(HttpServletResponse.SC_OK, conn.getResponseCode(),
        path + " was rejected before the servlet ran");
    assertEquals(expected, readOutput(url).trim(),
        path + " did not reach the servlet as sent");
  }

  private static void assertNotServed(String what, String path)
      throws Exception {
    URL url = new URL(baseUrl, path);
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.connect();
    assertThat(conn.getResponseCode())
        .as(what + " must not be served")
        .isNotEqualTo(HttpServletResponse.SC_OK);
  }

  @Test
  public void testHttpServer2Metrics() throws Exception {
    final HttpServer2Metrics metrics = server.getMetrics();
    final int before = metrics.responses2xx();
    final URL servletUrl = new URL(baseUrl, "/echo?echo");
    final HttpURLConnection conn =
        (HttpURLConnection)servletUrl.openConnection();
    conn.connect();
    try {
      assertThat(conn.getResponseCode()).isEqualTo(200);
      // Drain the body so the exchange completes on the server side.
      try (InputStream in = conn.getInputStream()) {
        IOUtils.consume(in);
      }
    } finally {
      conn.disconnect();
    }
    // Jetty's StatisticsHandler records the response when the request
    // completes on the server, which can be after the client has read the
    // status line, so wait for the counter rather than reading it once.
    GenericTestUtils.waitFor(() -> metrics.responses2xx() > before, 10, 10000,
        "responses2xx did not increase above " + before);
  }

  @Test
  public void testHttpServer2ThreadPoolMetrics() throws Exception {
    final int maxThreads = 32;
    final int acceptorCount = 2;
    final int selectorCount = 4;
    final Configuration conf = new Configuration();
    conf.setInt(HttpServer2.HTTP_MAX_THREADS_KEY, maxThreads);
    conf.setInt(HttpServer2.HTTP_ACCEPTOR_COUNT_KEY, acceptorCount);
    conf.setInt(HttpServer2.HTTP_SELECTOR_COUNT_KEY, selectorCount);
    conf.setBoolean(
        CommonConfigurationKeysPublic.HADOOP_HTTP_METRICS_ENABLED, true);
    final HttpServer2 testServer = createTestServer(conf);
    try {
      testServer.start();
      final HttpServer2Metrics metrics = testServer.getMetrics();

      assertThat(metrics.maxThreads()).isEqualTo(maxThreads);
      assertThat(metrics.acceptorThreads()).isEqualTo(acceptorCount);
      assertThat(metrics.selectorThreads()).isEqualTo(selectorCount);

      // Worker gauges are defined as the pool counts minus acceptors+selectors.
      assertThat(metrics.maxWorkerThreads())
          .isEqualTo(maxThreads - acceptorCount - selectorCount);
      assertThat(metrics.workerThreads())
          .isEqualTo(metrics.threads() - acceptorCount - selectorCount);
      assertThat(metrics.busyWorkerThreads())
          .isEqualTo(metrics.busyThreads() - acceptorCount - selectorCount);
    } finally {
      testServer.stop();
    }
  }

  /**
   * Jetty StatisticsHandler must be inserted via Server#insertHandler instead
   * of Server#setHandler. On 9.4 the difference showed up as a server that
   * refused to start, so the test could assert the failure; Jetty 12 starts a
   * childless handler quite happily and serves 404s from it, which is worse.
   * So the assertion is that the server still serves after the handler goes
   * in - the reason to prefer insertHandler in the first place.
   */
  @Test
  public void testSetStatisticsHandler() throws Exception {
    final Configuration conf = new Configuration();
    // skip insert
    conf.setBoolean(
        CommonConfigurationKeysPublic.HADOOP_HTTP_METRICS_ENABLED, false);
    final HttpServer2 testServer = createTestServer(conf);
    testServer.addServlet("echo", "/echo", EchoServlet.class);

    final Handler tree = testServer.webServer.getHandler();
    assertThat(tree).isNotNull();
    final StatisticsHandler statistics = new StatisticsHandler();
    testServer.webServer.insertHandler(statistics);
    assertThat(statistics.getHandler())
        .as("insertHandler keeps the handler tree underneath")
        .isSameAs(tree);

    try {
      testServer.start();
      final URL echoUrl = new URL(getServerURL(testServer), "/echo?a=b");
      final HttpURLConnection conn =
          (HttpURLConnection) echoUrl.openConnection();
      conn.connect();
      assertThat(conn.getResponseCode())
          .as("the webapp stopped serving once StatisticsHandler was inserted")
          .isEqualTo(HttpServletResponse.SC_OK);
      // Booked when the exchange completes on the server, which can be after
      // the client has read the status line - see testHttpServer2Metrics.
      GenericTestUtils.waitFor(() -> statistics.getRequests() > 0, 50, 10000);
    } finally {
      testServer.stop();
    }
  }

  @Test
  public void testHttpResonseContainsXFrameOptions() throws Exception {
    validateXFrameOption(HttpServer2.XFrameOption.SAMEORIGIN);
  }

  @Test
  public void testHttpResonseContainsDeny() throws Exception {
    validateXFrameOption(HttpServer2.XFrameOption.DENY);
  }

  @Test
  public void testHttpResonseContainsAllowFrom() throws Exception {
    validateXFrameOption(HttpServer2.XFrameOption.ALLOWFROM);
  }

  private void validateXFrameOption(HttpServer2.XFrameOption option) throws
      Exception {
    Configuration conf = new Configuration();
    boolean xFrameEnabled = true;
    HttpServer2 httpServer = createServer(xFrameEnabled,
        option.toString(), conf);
    try {
      HttpURLConnection conn = getHttpURLConnection(httpServer);
      String xfoHeader = conn.getHeaderField("X-FRAME-OPTIONS");
      assertTrue(xfoHeader != null, "X-FRAME-OPTIONS is absent in the header");
      assertTrue(xfoHeader.endsWith(option.toString()));
    } finally {
      httpServer.stop();
    }
  }

  @Test
  public void testHttpResonseDoesNotContainXFrameOptions() throws Exception {
    Configuration conf = new Configuration();
    boolean xFrameEnabled = false;
    HttpServer2 httpServer = createServer(xFrameEnabled,
        HttpServer2.XFrameOption.SAMEORIGIN.toString(), conf);
    try {
      HttpURLConnection conn = getHttpURLConnection(httpServer);
      String xfoHeader = conn.getHeaderField("X-FRAME-OPTIONS");
      assertTrue(xfoHeader == null, "Unexpected X-FRAME-OPTIONS in header");
    } finally {
      httpServer.stop();
    }
  }

  private HttpURLConnection getHttpURLConnection(HttpServer2 httpServer)
      throws IOException {
    httpServer.start();
    URL newURL = getServerURL(httpServer);
    URL url = new URL(newURL, "");
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.connect();
    return conn;
  }

  @Test
  public void testHttpResonseInvalidValueType() {
    Configuration conf = new Configuration();
    boolean xFrameEnabled = true;
    assertThrows(IllegalArgumentException.class, () ->
        createServer(xFrameEnabled, "Hadoop", conf));
  }


  /**
   * Dummy filter that mimics as an authentication filter. Obtains user identity
   * from the request parameter user.name. Wraps around the request so that
   * request.getRemoteUser() returns the user identity.
   * 
   */
  public static class DummyServletFilter implements Filter {
    @Override
    public void destroy() { }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response,
        FilterChain filterChain) throws IOException, ServletException {
      final String userName = request.getParameter("user.name");
      ServletRequest requestModified =
        new HttpServletRequestWrapper((HttpServletRequest) request) {
        @Override
        public String getRemoteUser() {
          return userName;
        }
      };
      filterChain.doFilter(requestModified, response);
    }

    @Override
    public void init(FilterConfig arg0) throws ServletException { }
  }

  /**
   * FilterInitializer that initialized the DummyFilter.
   *
   */
  public static class DummyFilterInitializer extends FilterInitializer {
    public DummyFilterInitializer() {
    }

    @Override
    public void initFilter(FilterContainer container, Configuration conf) {
      container.addFilter("DummyFilter", DummyServletFilter.class.getName(), null);
    }
  }

  /**
   * Access a URL and get the corresponding return Http status code. The URL
   * will be accessed as the passed user, by sending user.name request
   * parameter.
   * 
   * @param urlstring web url.
   * @param userName userName.
   * @return http status code.
   * @throws IOException an I/O exception of some sort has occurred.
   */
  static int getHttpStatusCode(String urlstring, String userName)
      throws IOException {
    URL url = new URL(urlstring + "?user.name=" + userName);
    System.out.println("Accessing " + url + " as user " + userName);
    HttpURLConnection connection = (HttpURLConnection)url.openConnection();
    connection.connect();
    return connection.getResponseCode();
  }

  /**
   * Custom user->group mapping service.
   */
  public static class MyGroupsProvider extends ShellBasedUnixGroupsMapping {
    static Map<String, List<String>> mapping = new HashMap<String, List<String>>();

    static void clearMapping() {
      mapping.clear();
    }

    @Override
    public List<String> getGroups(String user) throws IOException {
      return mapping.get(user);
    }

    @Override
    public Set<String> getGroupsSet(String user) throws IOException {
      Set<String> result = new HashSet();
      result.addAll(mapping.get(user));
      return result;
    }
  }

  /**
   * Verify the access for /logs, /stacks, /conf, and /logLevel
   * servlets, when authentication filters are set, but authorization is not
   * enabled.
   * @throws Exception if there is an error during, an exception will be thrown.
   */
  @Test
  public void testDisabledAuthorizationOfDefaultServlets() throws Exception {

    Configuration conf = new Configuration();

    // Authorization is disabled by default
    conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
        DummyFilterInitializer.class.getName());
    conf.set(CommonConfigurationKeys.HADOOP_SECURITY_GROUP_MAPPING,
        MyGroupsProvider.class.getName());
    Groups.getUserToGroupsMappingService(conf);
    MyGroupsProvider.clearMapping();
    MyGroupsProvider.mapping.put("userA", Arrays.asList("groupA"));
    MyGroupsProvider.mapping.put("userB", Arrays.asList("groupB"));

    HttpServer2 myServer = new HttpServer2.Builder().setName("test")
        .addEndpoint(new URI("http://localhost:0")).setFindPort(true).build();
    myServer.setAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE, conf);
    myServer.start();
    String serverURL = "http://" + NetUtils.getHostPortString(myServer.getConnectorAddress(0)) + "/";
    for (String servlet : new String[] { "conf", "logs", "stacks",
        "logLevel" }) {
      for (String user : new String[] { "userA", "userB" }) {
        assertEquals(HttpURLConnection.HTTP_OK, getHttpStatusCode(serverURL
            + servlet, user));
      }
    }
    myServer.stop();
  }

  /**
   * Verify the administrator access for /logs, /stacks, /conf, and /logLevel
   * servlets.
   * 
   * @throws Exception if there is an error during, an exception will be thrown.
   */
  @Test
  public void testAuthorizationOfDefaultServlets() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION,
        true);
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_INSTRUMENTATION_REQUIRES_ADMIN,
        true);
    conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
        DummyFilterInitializer.class.getName());

    conf.set(CommonConfigurationKeys.HADOOP_SECURITY_GROUP_MAPPING,
        MyGroupsProvider.class.getName());
    Groups.getUserToGroupsMappingService(conf);
    MyGroupsProvider.clearMapping();
    MyGroupsProvider.mapping.put("userA", Arrays.asList("groupA"));
    MyGroupsProvider.mapping.put("userB", Arrays.asList("groupB"));
    MyGroupsProvider.mapping.put("userC", Arrays.asList("groupC"));
    MyGroupsProvider.mapping.put("userD", Arrays.asList("groupD"));
    MyGroupsProvider.mapping.put("userE", Arrays.asList("groupE"));

    HttpServer2 myServer = new HttpServer2.Builder().setName("test")
        .addEndpoint(new URI("http://localhost:0")).setFindPort(true).setConf(conf)
        .setACL(new AccessControlList("userA,userB groupC,groupD")).build();
    myServer.setAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE, conf);
    myServer.start();

    String serverURL = "http://"
        + NetUtils.getHostPortString(myServer.getConnectorAddress(0)) + "/";
    for (String servlet : new String[] { "conf", "logs", "stacks",
        "logLevel" }) {
      for (String user : new String[] { "userA", "userB", "userC", "userD" }) {
        assertEquals(HttpURLConnection.HTTP_OK, getHttpStatusCode(serverURL
            + servlet, user));
      }
      assertEquals(HttpURLConnection.HTTP_FORBIDDEN, getHttpStatusCode(
          serverURL + servlet, "userE"));
    }
    myServer.stop();
  }

  /**
   * With hadoop.log.dir pointing nowhere, /logs still sits behind the admin
   * check: a non-admin is refused and an admin is told there is nothing there,
   * which is what Jetty 9.4 answered. Jetty 12 will not start a context on a
   * missing base resource, and dropping the context instead would let the
   * request fall through to the root webapp without the check.
   */
  @Test
  public void testLogsWithMissingLogDirStillCheckAdminAccess()
      throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION,
        true);
    conf.set(HttpServer2.FILTER_INITIALIZER_PROPERTY,
        DummyFilterInitializer.class.getName());
    // The group mapping is a process-wide singleton, created by whichever
    // test gets there first; give it the mapping the other tests expect.
    conf.set(CommonConfigurationKeys.HADOOP_SECURITY_GROUP_MAPPING,
        MyGroupsProvider.class.getName());
    Groups.getUserToGroupsMappingService(conf);

    String savedLogDir = System.getProperty("hadoop.log.dir");
    System.setProperty("hadoop.log.dir",
        new File(GenericTestUtils.getTestDir(), "no-such-log-dir")
            .getAbsolutePath());
    HttpServer2 myServer;
    try {
      myServer = new HttpServer2.Builder().setName("test")
          .addEndpoint(new URI("http://localhost:0")).setFindPort(true)
          .setConf(conf).setACL(new AccessControlList("userA")).build();
    } finally {
      if (savedLogDir == null) {
        System.clearProperty("hadoop.log.dir");
      } else {
        System.setProperty("hadoop.log.dir", savedLogDir);
      }
    }
    myServer.setAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE, conf);
    myServer.start();
    try {
      String logsURL = "http://"
          + NetUtils.getHostPortString(myServer.getConnectorAddress(0))
          + "/logs/";
      assertEquals(HttpURLConnection.HTTP_NOT_FOUND,
          getHttpStatusCode(logsURL, "userA"));
      assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          getHttpStatusCode(logsURL, "userE"));
      // DefaultServlet answers a POST as a GET, so it gets the same answers.
      assertEquals(HttpURLConnection.HTTP_NOT_FOUND,
          postStatusCode(logsURL, "userA"));
      assertEquals(HttpURLConnection.HTTP_FORBIDDEN,
          postStatusCode(logsURL, "userE"));
    } finally {
      myServer.stop();
    }
  }

  private static int postStatusCode(String urlstring, String userName)
      throws IOException {
    URL url = new URL(urlstring + "?user.name=" + userName);
    HttpURLConnection connection = (HttpURLConnection) url.openConnection();
    connection.setRequestMethod("POST");
    connection.connect();
    return connection.getResponseCode();
  }

  @Test
  public void testRequestQuoterWithNull() throws Exception {
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.doReturn(null).when(request).getParameterValues("dummy");
    RequestQuoter requestQuoter = new RequestQuoter(request);
    String[] parameterValues = requestQuoter.getParameterValues("dummy");
    assertNull(parameterValues,
        "It should return null when there are no values for the parameter");
  }

  @Test
  public void testRequestQuoterWithNotNull() throws Exception {
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    String[] values = new String[] { "abc", "def" };
    Mockito.doReturn(values).when(request).getParameterValues("dummy");
    RequestQuoter requestQuoter = new RequestQuoter(request);
    String[] parameterValues = requestQuoter.getParameterValues("dummy");
    assertTrue(Arrays.equals(values, parameterValues),
        "It should return Parameter Values");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> parse(String jsonString) {
    return JsonUtils.parse(jsonString,
        new TypeReference<Map<String, Object>>() {});
  }

  @Test public void testJersey() throws Exception {
    LOG.info("BEGIN testJersey()");
    final String js = readOutput(new URL(baseUrl, "/jersey/foo?op=bar"));
    final Map<String, Object> m = parse(js);
    LOG.info("m=" + m);
    assertEquals("foo", m.get(JerseyResource.PATH));
    assertEquals("bar", m.get(JerseyResource.OP));
    LOG.info("END testJersey()");
  }

  @Test
  public void testHasAdministratorAccess() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION, false);
    ServletContext context = Mockito.mock(ServletContext.class);
    Mockito.when(context.getAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE)).thenReturn(conf);
    Mockito.when(context.getAttribute(HttpServer2.ADMINS_ACL)).thenReturn(null);
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    Mockito.when(request.getRemoteUser()).thenReturn(null);
    HttpServletResponse response = Mockito.mock(HttpServletResponse.class);

    //authorization OFF
    assertTrue(HttpServer2.hasAdministratorAccess(context, request, response));

    //authorization ON & user NULL
    response = Mockito.mock(HttpServletResponse.class);
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION, true);
    assertFalse(HttpServer2.hasAdministratorAccess(context, request, response));
    Mockito.verify(response).sendError(Mockito.eq(HttpServletResponse.SC_FORBIDDEN), Mockito.anyString());

    //authorization ON & user NOT NULL & ACLs NULL
    response = Mockito.mock(HttpServletResponse.class);
    Mockito.when(request.getRemoteUser()).thenReturn("foo");
    assertTrue(HttpServer2.hasAdministratorAccess(context, request, response));

    //authorization ON & user NOT NULL & ACLs NOT NULL & user not in ACLs
    response = Mockito.mock(HttpServletResponse.class);
    AccessControlList acls = Mockito.mock(AccessControlList.class);
    Mockito.when(acls.isUserAllowed(Mockito.<UserGroupInformation>any())).thenReturn(false);
    Mockito.when(context.getAttribute(HttpServer2.ADMINS_ACL)).thenReturn(acls);
    assertFalse(HttpServer2.hasAdministratorAccess(context, request, response));
    Mockito.verify(response).sendError(Mockito.eq(HttpServletResponse.SC_FORBIDDEN), Mockito.anyString());

    //authorization ON & user NOT NULL & ACLs NOT NULL & user in in ACLs
    response = Mockito.mock(HttpServletResponse.class);
    Mockito.when(acls.isUserAllowed(Mockito.<UserGroupInformation>any())).thenReturn(true);
    Mockito.when(context.getAttribute(HttpServer2.ADMINS_ACL)).thenReturn(acls);
    assertTrue(HttpServer2.hasAdministratorAccess(context, request, response));

  }

  @Test
  public void testRequiresAuthorizationAccess() throws Exception {
    Configuration conf = new Configuration();
    ServletContext context = Mockito.mock(ServletContext.class);
    Mockito.when(context.getAttribute(HttpServer2.CONF_CONTEXT_ATTRIBUTE)).thenReturn(conf);
    HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
    HttpServletResponse response = Mockito.mock(HttpServletResponse.class);

    //requires admin access to instrumentation, FALSE by default
    assertTrue(HttpServer2.isInstrumentationAccessAllowed(context, request, response));

    //requires admin access to instrumentation, TRUE
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_INSTRUMENTATION_REQUIRES_ADMIN, true);
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION, true);
    AccessControlList acls = Mockito.mock(AccessControlList.class);
    Mockito.when(acls.isUserAllowed(Mockito.<UserGroupInformation>any())).thenReturn(false);
    Mockito.when(context.getAttribute(HttpServer2.ADMINS_ACL)).thenReturn(acls);
    assertFalse(HttpServer2.isInstrumentationAccessAllowed(context, request, response));
  }

  @Test
  public void testAddConnectors() throws Exception {
    HttpServer2.Builder builder = new HttpServer2.Builder()
        .setName("test").setConf(new Configuration()).setFindPort(false);
    URI endpoint = URI.create("http://testaddress.com:8080/my-app");
    InetAddress[] addresses = new InetAddress[2];
    // IPv4 test address
    addresses[0] = InetAddress.getByName("192.168.1.100");
    // IPv6 test address
    addresses[1] = InetAddress.getByName("fd00::1");
    HttpConfiguration httpConfig = new HttpConfiguration();
    final int backlogSize = 2048;
    final int idleTimeout = 1000;

    server = builder.addConnectors(
        endpoint, addresses, server, httpConfig, backlogSize, idleTimeout);
    //the expected value is 3: the loopback address and the two addresses
    assertEquals(server.getListeners().toArray().length, 3);
  }

  @Test public void testBindAddress() throws Exception {
    checkBindAddress("localhost", 0, false).stop();
    // hang onto this one for a bit more testing
    HttpServer2 myServer = checkBindAddress("localhost", 0, false);
    HttpServer2 myServer2 = null;
    try { 
      int port = myServer.getConnectorAddress(0).getPort();
      // it's already in use, true = expect a higher port
      myServer2 = checkBindAddress("localhost", port, true);
      // try to reuse the port
      port = myServer2.getConnectorAddress(0).getPort();
      myServer2.stop();
      assertNull(myServer2.getConnectorAddress(0)); // not bound
      myServer2.openListeners();
      assertEquals(port, myServer2.getConnectorAddress(0).getPort()); // expect same port
    } finally {
      myServer.stop();
      if (myServer2 != null) {
        myServer2.stop();
      }
    }
  }
  
  private HttpServer2 checkBindAddress(String host, int port, boolean findPort)
      throws Exception {
    HttpServer2 server = createServer(host, port);
    try {
      // not bound, ephemeral should return requested port (0 for ephemeral)
      List<ServerConnector> listeners = server.getListeners();
      ServerConnector listener = (ServerConnector)listeners.get(0);

      assertEquals(port, listener.getPort());
      // verify hostname is what was given
      server.openListeners();
      assertEquals(host, server.getConnectorAddress(0).getHostName());

      int boundPort = server.getConnectorAddress(0).getPort();
      if (port == 0) {
        assertTrue(boundPort != 0); // ephemeral should now return bound port
      } else if (findPort) {
        assertTrue(boundPort > port);
      }
    } catch (Exception e) {
      server.stop();
      throw e;
    }
    return server;
  }

  @Test
  public void testNoCacheHeader() throws Exception {
    URL url = new URL(baseUrl, "/echo?a=b&c=d");
    HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    assertEquals(HttpURLConnection.HTTP_OK, conn.getResponseCode());
    assertEquals("no-cache", conn.getHeaderField("Cache-Control"));
    assertEquals("no-cache", conn.getHeaderField("Pragma"));
    assertNotNull(conn.getHeaderField("Expires"));
    assertNotNull(conn.getHeaderField("Date"));
    assertEquals(conn.getHeaderField("Expires"), conn.getHeaderField("Date"));
  }

  private static void stopHttpServer(HttpServer2 server) throws Exception {
    if (server != null) {
      server.stop();
    }
  }

  @Test
  public void testPortRanges() throws Exception {
    Configuration conf = new Configuration();
    int port =  ServerSocketUtil.waitForPort(49000, 60);
    int endPort = 49500;
    conf.set("abc", "49000-49500");
    HttpServer2.Builder builder = new HttpServer2.Builder()
        .setName("test").setConf(new Configuration()).setFindPort(false);
    IntegerRanges ranges = conf.getRange("abc", "");
    int startPort = 0;
    if (ranges != null && !ranges.isEmpty()) {
       startPort = ranges.getRangeStart();
       builder.setPortRanges(ranges);
    }
    builder.addEndpoint(URI.create("http://localhost:" + startPort));
    HttpServer2 myServer = builder.build();
    HttpServer2 myServer2 = null;
    try {
      myServer.start();
      assertEquals(port, myServer.getConnectorAddress(0).getPort());
      myServer2 = builder.build();
      myServer2.start();
      assertTrue(myServer2.getConnectorAddress(0).getPort() > port &&
          myServer2.getConnectorAddress(0).getPort() <= endPort);
    } finally {
      stopHttpServer(myServer);
      stopHttpServer(myServer2);
    }
  }

  @Test
  public void testBacklogSize() throws Exception
  {
    final int backlogSize = 2048;
    Configuration conf = new Configuration();
    conf.setInt(HttpServer2.HTTP_SOCKET_BACKLOG_SIZE_KEY, backlogSize);
    HttpServer2 srv = createServer("test", conf);
    List<ServerConnector> listeners = srv.getListeners();
    ServerConnector listener = (ServerConnector)listeners.get(0);
    assertEquals(backlogSize, listener.getAcceptQueueSize());
  }

  @Test
  public void testBacklogSize2() throws Exception
  {
    Configuration conf = new Configuration();
    HttpServer2 srv = createServer("test", conf);
    List<ServerConnector> listeners = srv.getListeners();
    ServerConnector listener = (ServerConnector)listeners.get(0);
    assertEquals(500, listener.getAcceptQueueSize());
  }

  @Test
  public void testIdleTimeout() throws Exception {
    final int idleTimeout = 1000;
    Configuration conf = new Configuration();
    conf.setInt(HttpServer2.HTTP_IDLE_TIMEOUT_MS_KEY, idleTimeout);
    HttpServer2 srv = createServer("test", conf);
    Field f = HttpServer2.class.getDeclaredField("listeners");
    f.setAccessible(true);
    List<?> listeners = (List<?>) f.get(srv);
    ServerConnector listener = (ServerConnector)listeners.get(0);
    assertEquals(idleTimeout, listener.getIdleTimeout());
  }

  @Test
  public void testHttpResponseDefaultHeaders() throws Exception {
    Configuration conf = new Configuration();
    HttpServer2  httpServer = createTestServer(conf);
    try {
      HttpURLConnection conn = getHttpURLConnection(httpServer);
      assertEquals(HttpServer2.X_XSS_PROTECTION.split(":")[1],
              conn.getHeaderField(
              HttpServer2.X_XSS_PROTECTION.split(":")[0]));
      assertEquals(HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[1],
              conn.getHeaderField(
              HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[0]));
    } finally {
      httpServer.stop();
    }
  }

  @Test
  public void testHttpResponseOverrideDefaultHeaders() throws Exception {
    Configuration conf = new Configuration();
    conf.set(HttpServer2.HTTP_HEADER_PREFIX+
            HttpServer2.X_XSS_PROTECTION.split(":")[0], "customXssValue");
    HttpServer2  httpServer = createTestServer(conf);
    try {
      HttpURLConnection conn = getHttpURLConnection(httpServer);
      assertEquals("customXssValue",
              conn.getHeaderField(
              HttpServer2.X_XSS_PROTECTION.split(":")[0])
      );
      assertEquals(HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[1],
              conn.getHeaderField(
              HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[0])
      );
    } finally {
      httpServer.stop();
    }
  }

  @Test
  public void testHttpResponseCustomHeaders() throws Exception {
    Configuration conf = new Configuration();
    String key = "customKey";
    String value = "customValue";
    conf.set(HttpServer2.HTTP_HEADER_PREFIX+key, value);
    HttpServer2  httpServer = createTestServer(conf);
    try {
      HttpURLConnection conn = getHttpURLConnection(httpServer);
      assertEquals(HttpServer2.X_XSS_PROTECTION.split(":")[1],
              conn.getHeaderField(
              HttpServer2.X_XSS_PROTECTION.split(":")[0]));
      assertEquals(HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[1],
              conn.getHeaderField(
              HttpServer2.X_CONTENT_TYPE_OPTIONS.split(":")[0]));
      assertEquals(value, conn.getHeaderField(
              key));
    } finally {
      httpServer.stop();
    }
  }

}
