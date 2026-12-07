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
package org.apache.hadoop.yarn.api.records.timelineservice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.fasterxml.jackson.module.jaxb.JaxbAnnotationIntrospector;
import org.apache.hadoop.yarn.api.records.timelineservice.reader.TimelineEntitiesReader;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineEntitiesWriter;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineEntitySetWriter;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineEntityWriter;
import org.junit.jupiter.api.Test;

/**
 * Pins the v2 readers and writers to the 3.4 JSON: JAXB field names, nulls
 * omitted, unknown fields rejected.
 */
public class TestTimelineEntitiesJson {

  /**
   * Reads like a 3.4 client, whose YarnJacksonJaxbJsonProvider takes JAXB
   * names and fails on unknown properties.
   */
  private static final ObjectMapper MAPPER_34 = new ObjectMapper()
      .setAnnotationIntrospector(
          new JaxbAnnotationIntrospector(TypeFactory.defaultInstance()));

  /**
   * The shape a 3.4-era publisher posts: flat {@code id} and {@code type} on
   * the entity, {@code aggregationOp} on the metric.
   */
  private static final String PRE_JERSEY2_SHAPE = "{\"entities\":[{"
      + "\"type\":\"YARN_APPLICATION_ATTEMPT\",\"id\":\"app_attempt_1\","
      + "\"createdtime\":1700000000000,"
      + "\"metrics\":[{\"id\":\"HDFS_BYTES_READ\",\"type\":\"TIME_SERIES\","
      + "\"aggregationOp\":\"SUM\",\"values\":{\"1700000000001\":42}}]}]}";

  @Test
  void readerParsesDocumentedFieldNames() throws Exception {
    TimelineEntities entities = readEntities(PRE_JERSEY2_SHAPE);
    assertEquals(1, entities.getEntities().size());
    TimelineEntity entity = entities.getEntities().get(0);
    assertEquals("app_attempt_1", entity.getId());
    assertEquals("YARN_APPLICATION_ATTEMPT", entity.getType());
    assertTrue(entity.isValid());
    assertEquals(1, entity.getMetrics().size());
    TimelineMetric metric = entity.getMetrics().iterator().next();
    assertEquals("HDFS_BYTES_READ", metric.getId());
    assertEquals(TimelineMetric.Type.TIME_SERIES, metric.getType());
    assertEquals(TimelineMetricOperation.SUM, metric.getRealtimeAggregationOp());
    assertEquals(1, metric.getValues().size());
    assertEquals(42, metric.getValues().get(1700000000001L).intValue());
  }

  @Test
  void readerRejects350Shape() {
    // Strict as in 3.4: a 3.5.0 client sends id and type in identifier.
    String shape350 = "{\"entities\":[{"
        + "\"identifier\":{\"type\":\"YARN_APPLICATION_ATTEMPT\","
        + "\"id\":\"app_attempt_1\"},"
        + "\"type\":\"YARN_APPLICATION_ATTEMPT\"}]}";
    assertThrows(UnrecognizedPropertyException.class,
        () -> readEntities(shape350));
  }

  @Test
  void entitiesWriterOutputParsesAs34() throws Exception {
    TimelineEntity entity = new TimelineEntity();
    entity.setType("YARN_APPLICATION_ATTEMPT");
    entity.setId("app_attempt_1");
    TimelineMetric metric = new TimelineMetric(TimelineMetric.Type.TIME_SERIES);
    metric.setId("HDFS_BYTES_READ");
    metric.setRealtimeAggregationOp(TimelineMetricOperation.SUM);
    metric.addValue(1700000000001L, 42);
    entity.addMetric(metric);
    TimelineEntities entities = new TimelineEntities();
    entities.addEntity(entity);

    TimelineEntity parsed = MAPPER_34.readValue(writeEntities(entities),
        TimelineEntities.class).getEntities().get(0);
    assertEquals("app_attempt_1", parsed.getId());
    assertEquals("YARN_APPLICATION_ATTEMPT", parsed.getType());
    TimelineMetric parsedMetric = parsed.getMetrics().iterator().next();
    assertEquals("HDFS_BYTES_READ", parsedMetric.getId());
    assertEquals(TimelineMetricOperation.SUM,
        parsedMetric.getRealtimeAggregationOp());
    assertEquals(42, parsedMetric.getValues().get(1700000000001L).intValue());
  }

  @Test
  void writerOmitsNullFields() throws Exception {
    TimelineEntity entity = new TimelineEntity("YARN_APPLICATION_ATTEMPT");
    entity.setId("app_attempt_1");
    TimelineEntities entities = new TimelineEntities();
    entities.addEntity(entity);

    String json = writeEntities(entities);
    assertFalse(json.contains(":null"),
        "null fields must be omitted, got: " + json);
  }

  @Test
  void entitySetWriterOutputParsesAs34() throws Exception {
    TimelineEntity entity = new TimelineEntity();
    entity.setType("YARN_APPLICATION_ATTEMPT");
    entity.setId("app_attempt_1");
    TimelineMetric metric = new TimelineMetric(TimelineMetric.Type.TIME_SERIES);
    metric.setId("HDFS_BYTES_READ");
    metric.setRealtimeAggregationOp(TimelineMetricOperation.SUM);
    metric.addValue(1700000000001L, 42);
    entity.addMetric(metric);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new TimelineEntitySetWriter().writeTo(Collections.singleton(entity),
        Set.class, null, null, null, null, out);

    TimelineEntity[] parsed =
        MAPPER_34.readValue(out.toByteArray(), TimelineEntity[].class);
    assertEquals(1, parsed.length);
    assertEquals("app_attempt_1", parsed[0].getId());
    assertEquals("YARN_APPLICATION_ATTEMPT", parsed[0].getType());
    assertEquals(TimelineMetricOperation.SUM,
        parsed[0].getMetrics().iterator().next().getRealtimeAggregationOp());
  }

  @Test
  void entitySetWriterOutputParsesAs34ForFlowActivity() throws Exception {
    FlowActivityEntity activity =
        new FlowActivityEntity("cluster1", 1700000000000L, "user1", "flow1");
    FlowRunEntity run = new FlowRunEntity();
    run.setUser("user1");
    run.setName("flow1");
    run.setRunId(1L);
    activity.addFlowRun(run);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new TimelineEntitySetWriter().writeTo(
        Collections.<TimelineEntity>singleton(activity),
        Set.class, null, null, null, null, out);

    FlowActivityEntity[] parsed =
        MAPPER_34.readValue(out.toByteArray(), FlowActivityEntity[].class);
    assertEquals(1, parsed.length);
    assertEquals(activity.getId(), parsed[0].getId());
    assertEquals(1, parsed[0].getFlowRuns().size());
    assertEquals(run.getId(), parsed[0].getFlowRuns().first().getId());
  }

  @Test
  void entityWriterOutputParsesAs34() throws Exception {
    TimelineEntity entity = new TimelineEntity();
    entity.setType("YARN_APPLICATION_ATTEMPT");
    entity.setId("app_attempt_1");
    TimelineMetric metric = new TimelineMetric(TimelineMetric.Type.TIME_SERIES);
    metric.setId("HDFS_BYTES_READ");
    metric.setRealtimeAggregationOp(TimelineMetricOperation.SUM);
    metric.addValue(1700000000001L, 42);
    entity.addMetric(metric);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new TimelineEntityWriter().writeTo(entity, TimelineEntity.class, null,
        null, null, null, out);

    TimelineEntity parsed =
        MAPPER_34.readValue(out.toByteArray(), TimelineEntity.class);
    assertEquals("app_attempt_1", parsed.getId());
    assertEquals("YARN_APPLICATION_ATTEMPT", parsed.getType());
    assertEquals(TimelineMetricOperation.SUM,
        parsed.getMetrics().iterator().next().getRealtimeAggregationOp());
  }

  private static TimelineEntities readEntities(String json) throws Exception {
    TimelineEntitiesReader reader = new TimelineEntitiesReader();
    return reader.readFrom(TimelineEntities.class, null, null, null, null,
        new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }

  private static String writeEntities(TimelineEntities entities)
      throws Exception {
    TimelineEntitiesWriter writer = new TimelineEntitiesWriter();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    writer.writeTo(entities, TimelineEntities.class, null, null, null, null,
        out);
    return new String(out.toByteArray(), StandardCharsets.UTF_8);
  }
}
