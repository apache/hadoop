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
package org.apache.hadoop.yarn.server.timelineservice.collector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineEntity;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineMetric;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineMetricOperation;
import org.apache.hadoop.yarn.api.records.timelineservice.reader.TimelineEntitiesReader;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineEntitySetWriter;
import org.apache.hadoop.yarn.webapp.GenericExceptionHandler;
import org.apache.hadoop.yarn.webapp.JerseyTestBase;
import org.apache.hadoop.yarn.webapp.YarnJacksonJaxbJsonProvider;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Set;

/**
 * Web-service-level tests for the YARN-12078 collector write path: real HTTP
 * PUTs through the Jersey resource pin the 200 happy path of putEntities.
 */
public class TestTimelineCollectorWebService extends JerseyTestBase {

  private static final ApplicationId APP_ID =
      ApplicationId.newInstance(1425016501000L, 2002);

  @Override
  protected Application configure() {
    ResourceConfig config = new ResourceConfig();
    config.register(new JerseyBinder());
    config.register(TimelineCollectorWebService.class);
    config.register(TimelineEntitiesReader.class);
    config.register(GenericExceptionHandler.class);
    config.register(YarnJacksonJaxbJsonProvider.class);
    forceSet(TestProperties.CONTAINER_PORT, JERSEY_RANDOM_PORT);
    return config;
  }

  private static class JerseyBinder extends AbstractBinder {

    @Override
    protected void configure() {
      NodeTimelineCollectorManager collectorManager =
          mock(NodeTimelineCollectorManager.class);
      when(collectorManager.get(APP_ID))
          .thenReturn(mock(TimelineCollector.class));

      ServletContext servletContext = mock(ServletContext.class);
      when(servletContext.getAttribute(
          NodeTimelineCollectorManager.COLLECTOR_MANAGER_ATTR_KEY))
          .thenReturn(collectorManager);

      HttpServletRequest request = mock(HttpServletRequest.class);
      when(request.getRemoteUser()).thenReturn("tester");

      bind(servletContext).to(ServletContext.class);
      bind(request).to(HttpServletRequest.class);
      bind(mock(HttpServletResponse.class)).to(HttpServletResponse.class);
    }
  }

  private Response putEntities(String jsonBody) {
    return target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity(jsonBody, MediaType.APPLICATION_JSON));
  }

  @Test
  void putEntitiesAcceptsCompleteEntityWith200() {
    Response response = putEntities("{\"entities\":[{"
        + "\"id\":\"container_1425016501000_2002_01\","
        + "\"type\":\"YARN_CONTAINER\"}]}");

    assertEquals(200, response.getStatus(),
        "A batch whose entities all carry id and type must be accepted");
  }

  @Test
  void putEntitiesAcceptsIdLessEntityWith200() {
    Response response = putEntities("{\"entities\":[{"
        + "\"type\":\"YARN_CONTAINER\"}]}");

    assertEquals(200, response.getStatus(),
        "An id-less entity in a posted batch must be accepted with 200, "
            + "matching the 3.4 behavior after the removed 400 check");
  }

  @Test
  void entitySetWriterEmitsDocumentedTopLevelFieldNames() throws IOException {
    TimelineEntity entity = new TimelineEntity();
    entity.setId("test_entity_1");
    entity.setType("TEST");
    TimelineMetric metric = new TimelineMetric();
    metric.setId("test_metric_1");
    metric.setRealtimeAggregationOp(TimelineMetricOperation.NOP);
    metric.setValues(Collections.singletonMap(1425016501000L, 10));
    entity.addMetric(metric);
    Set<TimelineEntity> entities = Collections.singleton(entity);

    TimelineEntitySetWriter writer = new TimelineEntitySetWriter();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    writer.writeTo(entities, Set.class, null, null, null, null, out);

    JsonNode entityNode = new ObjectMapper()
        .readTree(new String(out.toByteArray(), StandardCharsets.UTF_8))
        .get(0);
    assertEquals("test_entity_1", entityNode.get("id").asText(),
        "Entity id must be serialized at the top level under 'id'");
    assertEquals("NOP",
        entityNode.get("metrics").get(0).get("aggregationOp").asText(),
        "Metrics must serialize the aggregation operation under the "
            + "documented 'aggregationOp' name");
  }
}
