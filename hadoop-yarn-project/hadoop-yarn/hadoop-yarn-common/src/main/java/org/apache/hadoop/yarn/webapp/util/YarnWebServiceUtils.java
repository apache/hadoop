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
package org.apache.hadoop.yarn.webapp.util;

import java.io.StringWriter;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import javax.ws.rs.ProcessingException;
import javax.ws.rs.client.Client;
import javax.ws.rs.client.ClientBuilder;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import javax.xml.bind.Marshaller;

import org.eclipse.persistence.jaxb.JAXBContextFactory;
import org.eclipse.persistence.jaxb.MarshallerProperties;
import org.apache.hadoop.conf.Configuration;
import org.codehaus.jettison.json.JSONObject;
import org.codehaus.jettison.json.JSONException;

/**
 * This class contains several utility function which could be used to generate
 * Restful calls to RM/NM/AHS.
 *
 */
public final class YarnWebServiceUtils {

  private YarnWebServiceUtils() {}

  /**
   * JAXB contexts are expensive to build (reflection/metadata scan), so they
   * are cached per class. Marshalling into a {@code Marshaller} remains
   * per-call, as marshallers are not thread-safe.
   */
  private static final Map<Class<?>, JAXBContext> JAXB_CONTEXTS =
      new ConcurrentHashMap<>();

  /**
   * Utility function to get NodeInfo by calling RM WebService.
   * @param conf the configuration
   * @param nodeId the node
   * @return a JSONObject which contains the NodeInfo
   */
  public static JSONObject getNodeInfoFromRMWebService(Configuration conf,
      String nodeId) throws ProcessingException, IllegalStateException {
    try {
      return WebAppUtils.execOnActiveRM(conf, YarnWebServiceUtils::getNodeInfoFromRM, nodeId);
    } catch (ProcessingException | IllegalStateException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static JSONObject getNodeInfoFromRM(String webAppAddress,
      String nodeId) {
    Client webServiceClient = ClientBuilder.newClient();
    try (Response response = webServiceClient.target(webAppAddress).
         path("ws").
         path("v1").
         path("cluster")
        .path("nodes").path(nodeId)
        .request(MediaType.APPLICATION_JSON)
        .get(Response.class)) {
      String s = response.readEntity(String.class);
      return new JSONObject(s);
    } catch (JSONException e) {
      throw new RuntimeException(e);
    } finally {
      webServiceClient.close();
    }
  }

  /**
   * Serializes the given JAXB bean as JSON in the JAXB element-name notation.
   *
   * The request bodies consumed by the RM web services endpoints are
   * deserialized with the MOXy/JAXB resolver (see RMWebApp and
   * JAXBContextResolver), so they expect JAXB element names (for example
   * {@code add-queue}) and the JAXB map entry notation. Serializing with a
   * plain Jackson {@code ObjectMapper} emits bean names instead, which the RM
   * parses into an empty mutation while still answering HTTP 200 (YARN-12082),
   * hence the MOXy marshaller is used here.
   *
   * @param obj the JAXB bean to serialize.
   * @param klass the JAXB class of the bean.
   * @return the JSON representation without a root wrapper element.
   * @throws Exception if the bean cannot be serialized.
   */
  public static String toJson(Object obj, Class<?> klass) throws Exception {
    JAXBContext context = JAXB_CONTEXTS.get(klass);
    if (context == null) {
      JAXBContext created = JAXBContextFactory.createContext(
          new Class<?>[]{klass},
          Collections.singletonMap(MarshallerProperties.JSON_INCLUDE_ROOT,
              false));
      JAXBContext previous = JAXB_CONTEXTS.putIfAbsent(klass, created);
      context = (previous != null) ? previous : created;
    }
    Marshaller marshaller = context.createMarshaller();
    marshaller.setProperty(MarshallerProperties.MEDIA_TYPE,
        MediaType.APPLICATION_JSON);
    marshaller.setProperty(MarshallerProperties.JSON_INCLUDE_ROOT, false);
    StringWriter writer = new StringWriter();
    marshaller.marshal(obj, writer);
    return writer.toString();
  }
}
