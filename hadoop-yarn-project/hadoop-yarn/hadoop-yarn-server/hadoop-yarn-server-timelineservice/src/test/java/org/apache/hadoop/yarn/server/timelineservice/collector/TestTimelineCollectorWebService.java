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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;

import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineEntities;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineEntity;
import org.apache.hadoop.yarn.api.records.timelineservice.TimelineMetricOperation;
import org.apache.hadoop.yarn.api.records.timelineservice.reader.TimelineEntitiesReader;
import org.apache.hadoop.yarn.webapp.GenericExceptionHandler;
import org.apache.hadoop.yarn.webapp.JerseyTestBase;
import org.apache.hadoop.yarn.webapp.YarnJacksonJaxbJsonProvider;

/**
 * Tests the collector's putEntities over HTTP.
 */
public class TestTimelineCollectorWebService extends JerseyTestBase {

  private static final ApplicationId APP_ID =
      ApplicationId.newInstance(1425016501000L, 2002);

  private static final TimelineCollector COLLECTOR =
      mock(TimelineCollector.class);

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
      when(collectorManager.get(APP_ID)).thenReturn(COLLECTOR);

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

  @BeforeEach
  void resetCollectorMock() {
    reset(COLLECTOR);
  }

  @Test
  void putEntitiesReads34Shape() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{\"entities\":[{"
            + "\"type\":\"YARN_CONTAINER\","
            + "\"id\":\"container_1425016501000_2002_01_000001\","
            + "\"metrics\":[{\"id\":\"MEMORY\",\"type\":\"TIME_SERIES\","
            + "\"aggregationOp\":\"SUM\",\"values\":{\"1425016501001\":42}}]}]}",
            MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR).putEntities(captor.capture(),
        any(UserGroupInformation.class));
    TimelineEntity entity = captor.getValue().getEntities().get(0);
    assertEquals("container_1425016501000_2002_01_000001", entity.getId());
    assertEquals("YARN_CONTAINER", entity.getType());
    assertEquals(TimelineMetricOperation.SUM,
        entity.getMetrics().iterator().next().getRealtimeAggregationOp());
  }

  @Test
  void putEntitiesSkipsNullEntityInBatch() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{\"entities\":[null,{\"type\":\"YARN_CONTAINER\","
            + "\"id\":\"container_1425016501000_2002_01_000001\"}]}",
            MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR, times(1)).putEntities(captor.capture(),
        any(UserGroupInformation.class));
    assertEquals(1, captor.getValue().getEntities().size());
    assertEquals("container_1425016501000_2002_01_000001",
        captor.getValue().getEntities().get(0).getId());
    String body = response.readEntity(String.class);
    assertTrue(body.contains("\"errorcode\":2"));
  }

  @Test
  void putEntitiesSkipsEntitiesWithoutIdOrType() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{\"entities\":[{\"type\":\"YARN_CONTAINER\"},"
            + "{\"id\":\"container_1425016501000_2002_01_000002\"},"
            + "{\"type\":\"YARN_CONTAINER\","
            + "\"id\":\"container_1425016501000_2002_01_000001\"}]}",
            MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR, times(1)).putEntities(captor.capture(),
        any(UserGroupInformation.class));
    assertEquals(1, captor.getValue().getEntities().size());
    assertEquals("container_1425016501000_2002_01_000001",
        captor.getValue().getEntities().get(0).getId());
    String body = response.readEntity(String.class);
    assertTrue(body.contains("\"errorcode\":2"));
  }

  @Test
  void putEntitiesAcceptsBatchWithOnlyInvalidEntities() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{\"entities\":[null]}",
            MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR, times(1)).putEntities(captor.capture(),
        any(UserGroupInformation.class));
    assertTrue(captor.getValue().getEntities().isEmpty());
    String body = response.readEntity(String.class);
    assertTrue(body.contains("\"errorcode\":2"));
  }

  @Test
  void putEntitiesAcceptsBodyWithoutEntitiesList() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{}", MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR, times(1)).putEntities(captor.capture(),
        any(UserGroupInformation.class));
    assertTrue(captor.getValue().getEntities().isEmpty());
  }

  @Test
  void putEntitiesAsyncSkipsInvalidEntities() throws Exception {
    Response response = target().path("ws/v2/timeline").path("entities")
        .queryParam("appid", APP_ID.toString())
        .queryParam("async", "true")
        .request(MediaType.APPLICATION_JSON)
        .put(Entity.entity("{\"entities\":[null,{\"type\":\"YARN_CONTAINER\","
            + "\"id\":\"container_1425016501000_2002_01_000001\"}]}",
            MediaType.APPLICATION_JSON));
    assertEquals(200, response.getStatus());

    ArgumentCaptor<TimelineEntities> captor =
        ArgumentCaptor.forClass(TimelineEntities.class);
    verify(COLLECTOR, times(1)).putEntitiesAsync(captor.capture(),
        any(UserGroupInformation.class));
    assertEquals(1, captor.getValue().getEntities().size());
    assertEquals("container_1425016501000_2002_01_000001",
        captor.getValue().getEntities().get(0).getId());
    String body = response.readEntity(String.class);
    assertTrue(body.contains("\"errorcode\":2"));
  }
}
