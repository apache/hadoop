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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.yarn.api.records.timelineservice.reader.TimelineEntitiesReader;
import org.apache.hadoop.yarn.api.records.timelineservice.writer.TimelineEntitiesWriter;
import org.junit.jupiter.api.Test;

/**
 * Pins the collector write-path JSON contract restored by YARN-12078: the
 * documented field names (id, type, aggregationOp) must survive a round trip
 * in both directions, matching the pre-Jersey-2 wire format, and the writer
 * must omit null fields as the pre-Jersey-2 output did.
 */
public class TestTimelineEntitiesJson {

  private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
      new com.fasterxml.jackson.databind.ObjectMapper();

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
  void readerAcceptsCamelCaseAggregationOp() throws Exception {
    String camelCase = "{\"entities\":[{"
        + "\"type\":\"YARN_APPLICATION_ATTEMPT\",\"id\":\"app_attempt_1\","
        + "\"metrics\":[{\"id\":\"HDFS_BYTES_READ\",\"type\":\"TIME_SERIES\","
        + "\"realtimeAggregationOp\":\"SUM\",\"values\":{\"1\":1}}]}]}";
    TimelineEntities entities = readEntities(camelCase);
    TimelineMetric metric = entities.getEntities().get(0).getMetrics()
        .iterator().next();
    assertEquals(TimelineMetricOperation.SUM, metric.getRealtimeAggregationOp());
  }

  @Test
  void writerEmitsDocumentedFieldNames() throws Exception {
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

    String json = writeEntities(entities);
    // Position-aware assertions: the flat documented properties must be
    // DIRECT members of the entity/metric objects — a nested identifier
    // object carrying the same values must not satisfy them (a plain
    // string contains-check would pass on the pre-YARN-12078 tree, where
    // the identifier object was the only carrier of the id).
    com.fasterxml.jackson.databind.JsonNode entityNode =
        JSON.readTree(json).path("entities").get(0);
    assertEquals("app_attempt_1", entityNode.path("id").asText(null),
        "flat documented id must be a direct entity property");
    assertEquals("YARN_APPLICATION_ATTEMPT",
        entityNode.path("type").asText(null));
    com.fasterxml.jackson.databind.JsonNode metricNode =
        entityNode.path("metrics").get(0);
    assertEquals("SUM", metricNode.path("aggregationOp").asText(null),
        "documented aggregationOp must be a direct metric property");
    assertTrue(metricNode.path("realtimeAggregationOp").isMissingNode(),
        "the bean-name property must not be emitted");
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
  void writerOutputRoundTripsThrough34StyleStrictMapper() throws Exception {
    // Discriminates the writer fix (YARN-12078): the writer must emit exactly
    // the 3.4 wire shape — flat id/type on the entity and aggregationOp on the
    // metric, with no nested identifier object and no bean-name extras — so a
    // 3.4.3 collector, which parses with a JaxbAnnotationIntrospector mapper
    // that FAILS on unknown properties, accepts the body and restores id,
    // type and SUM. The pre-fix writer emitted identifier (and other extras),
    // which both trips the tree assertions below and makes the strict-mapper
    // parse fail with UnrecognizedPropertyException.
    TimelineEntity entity = new TimelineEntity("YARN_APPLICATION_ATTEMPT");
    entity.setId("app_attempt_1");
    TimelineMetric metric = new TimelineMetric(TimelineMetric.Type.TIME_SERIES);
    metric.setId("HDFS_BYTES_READ");
    metric.setRealtimeAggregationOp(TimelineMetricOperation.SUM);
    metric.addValue(1700000000001L, 42);
    entity.addMetric(metric);
    TimelineEntities entities = new TimelineEntities();
    entities.addEntity(entity);

    String json = writeEntities(entities);

    // Position-aware assertions: the flat documented properties must be
    // DIRECT members of the entity/metric objects, and no identifier object
    // or bean-name property may be emitted.
    com.fasterxml.jackson.databind.JsonNode entityNode =
        JSON.readTree(json).path("entities").get(0);
    assertTrue(entityNode.path("identifier").isMissingNode(),
        "identifier object must not be emitted, got: " + json);
    assertEquals("app_attempt_1", entityNode.path("id").asText(null),
        "flat documented id must be a direct entity property");
    assertEquals("YARN_APPLICATION_ATTEMPT",
        entityNode.path("type").asText(null));
    com.fasterxml.jackson.databind.JsonNode metricNode =
        entityNode.path("metrics").get(0);
    assertEquals("HDFS_BYTES_READ", metricNode.path("id").asText(null));
    assertEquals("SUM", metricNode.path("aggregationOp").asText(null),
        "documented aggregationOp must be a direct metric property");
    assertTrue(metricNode.path("realtimeAggregationOp").isMissingNode(),
        "the bean-name property must not be emitted");

    // Parse with a mapper configured like the 3.4 collector's
    // YarnJacksonJaxbJsonProvider.configObjectMapper:
    // JaxbAnnotationIntrospector + NON_NULL, with
    // FAIL_ON_UNKNOWN_PROPERTIES left at its default (true), i.e. the
    // no-tolerance reader a 3.4.3 collector uses.
    com.fasterxml.jackson.databind.ObjectMapper mapper34 =
        new com.fasterxml.jackson.databind.ObjectMapper();
    mapper34.setAnnotationIntrospector(
        new com.fasterxml.jackson.module.jaxb.JaxbAnnotationIntrospector(
            com.fasterxml.jackson.databind.type.TypeFactory
                .defaultInstance()));
    mapper34.setSerializationInclusion(
        com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL);
    TimelineEntities parsed = mapper34.readValue(json, TimelineEntities.class);
    TimelineEntity roundTripped = parsed.getEntities().get(0);
    assertEquals("app_attempt_1", roundTripped.getId());
    assertEquals("YARN_APPLICATION_ATTEMPT", roundTripped.getType());
    assertTrue(roundTripped.isValid());
    assertEquals(1, roundTripped.getMetrics().size());
    TimelineMetric roundTrippedMetric =
        roundTripped.getMetrics().iterator().next();
    assertEquals("HDFS_BYTES_READ", roundTrippedMetric.getId());
    assertEquals(TimelineMetricOperation.SUM,
        roundTrippedMetric.getRealtimeAggregationOp());
    assertEquals(42,
        roundTrippedMetric.getValues().get(1700000000001L).intValue());
  }

  @Test
  void payloadWithFlatIdAndNestedIdentifierParsesCleanly() throws Exception {
    // A payload carrying BOTH the flat documented id and the nested
    // identifier object (possible while trunk-era clients and fixed
    // clients coexist) must deserialize without exception and leave both
    // accessors populated.
    String both = "{\"entities\":[{"
        + "\"type\":\"YARN_APPLICATION_ATTEMPT\",\"id\":\"app_attempt_1\","
        + "\"identifier\":{\"type\":\"YARN_APPLICATION_ATTEMPT\","
        + "\"id\":\"app_attempt_1\"}}]}";
    TimelineEntities entities = readEntities(both);
    TimelineEntity entity = entities.getEntities().get(0);
    assertNotNull(entity.getIdentifier());
    assertNotNull(entity.getIdentifier().getId());
    assertNotNull(entity.getId());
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
