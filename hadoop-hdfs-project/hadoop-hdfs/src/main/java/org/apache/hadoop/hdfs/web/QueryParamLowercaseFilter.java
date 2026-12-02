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

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;

import javax.ws.rs.ProcessingException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerRequestFilter;
import javax.ws.rs.container.PreMatching;
import javax.ws.rs.ext.Provider;

import org.apache.hadoop.classification.InterfaceAudience;

/**
 * A Jersey 2 request filter that changes WebHDFS query parameter names to
 * lower case so that parameter names are considered case insensitive.
 *
 * Before Jersey 2 (HADOOP-15984), the servlet {@link ParamFilter} served all
 * parameter lookups from a lower-cased copy of the servlet parameter map.
 * The Jersey 2 resources resolve {@code @QueryParam} values from the parsed
 * request URI instead, which bypasses the servlet wrapper, so non-standard
 * parameter casing (e.g. {@code OP=LISTSTATUS}) fails or is silently
 * ignored. This filter restores the previous behavior by rewriting the raw
 * query string of the request URI with lower-cased parameter names before
 * request matching and parameter injection.
 */
@Provider
@PreMatching
@InterfaceAudience.Private
public class QueryParamLowercaseFilter implements ContainerRequestFilter {

  @Override
  public void filter(ContainerRequestContext requestContext) {
    URI requestUri = requestContext.getUriInfo().getRequestUri();
    String rawQuery = requestUri.getRawQuery();
    if (rawQuery == null || rawQuery.isEmpty()) {
      return;
    }
    String newQuery = lowercaseParameterNames(rawQuery);
    if (newQuery.equals(rawQuery)) {
      return;
    }
    try {
      requestContext.setRequestUri(replaceRawQuery(requestUri, newQuery));
    } catch (URISyntaxException e) {
      // Cannot happen: the new query string is derived from the already
      // valid raw query by case folding only.
      throw new ProcessingException(e);
    }
  }

  /**
   * Lower-cases the name of every query parameter in a raw (still
   * percent-encoded) query string, leaving values untouched.
   *
   * @param rawQuery the raw query string of a request URI
   * @return the query string with all parameter names lower-cased
   */
  static String lowercaseParameterNames(String rawQuery) {
    String[] params = rawQuery.split("&", -1);
    StringBuilder sb = new StringBuilder(rawQuery.length());
    for (int i = 0; i < params.length; i++) {
      if (i > 0) {
        sb.append('&');
      }
      String param = params[i];
      int eq = param.indexOf('=');
      if (eq < 0) {
        sb.append(param.toLowerCase(Locale.ROOT));
      } else {
        sb.append(param.substring(0, eq).toLowerCase(Locale.ROOT));
        sb.append(param.substring(eq));
      }
    }
    return sb.toString();
  }

  /**
   * Returns a URI equal to the given one but with the raw query string
   * replaced. Everything up to the question mark and any fragment is kept
   * verbatim, so no additional percent-encoding is applied.
   */
  static URI replaceRawQuery(URI uri, String newRawQuery)
      throws URISyntaxException {
    String s = uri.toString();
    int queryStart = s.indexOf('?');
    int fragmentStart = s.indexOf('#');
    if (queryStart < 0) {
      throw new IllegalArgumentException("URI without a query: " + uri);
    }
    StringBuilder sb = new StringBuilder(
        queryStart + 1 + newRawQuery.length()
        + (fragmentStart < 0 ? 0 : s.length() - fragmentStart));
    sb.append(s, 0, queryStart).append('?').append(newRawQuery);
    if (fragmentStart >= 0) {
      sb.append(s, fragmentStart, s.length());
    }
    return new URI(sb.toString());
  }
}
