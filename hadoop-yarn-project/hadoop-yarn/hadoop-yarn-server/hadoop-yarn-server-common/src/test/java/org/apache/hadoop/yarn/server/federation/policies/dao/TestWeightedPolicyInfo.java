/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership.  The ASF
 * licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.hadoop.yarn.server.federation.policies.dao;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.hadoop.yarn.server.federation.policies.exceptions.FederationPolicyInitializationException;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterId;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the wire format of {@link WeightedPolicyInfo}: trunk must write the
 * weight maps in the Jersey 1 JAXB mapped notation (JSONConfiguration.DEFAULT)
 * that Hadoop 3.4 readers understand (YARN-12080), while still parsing both
 * the 3.4 notation and the plain map notation written by trunk since
 * HADOOP-15984.
 */
public class TestWeightedPolicyInfo {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /**
   * Exact output of the 3.4 writer (jersey-json 1.19 + jackson-asl 1.9.13):
   * an entry array for multi-entry maps, a bare entry object for
   * single-entry maps, and quoted values.
   */
  private static final String MAPPED_NOTATION_34 =
      "{\"routerPolicyWeights\":{\"entry\":["
          + "{\"key\":{\"id\":\"SC-2\"},\"value\":\"0.3\"},"
          + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"0.7\"}]},"
          + "\"amrmPolicyWeights\":{\"entry\":"
          + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"1.0\"}},"
          + "\"headroomAlpha\":\"1.0\"}";

  /** Plain map notation written by trunk since HADOOP-15984. */
  private static final String PLAIN_NOTATION_TRUNK =
      "{\"routerPolicyWeights\":{\"SC-1\":0.7,\"SC-2\":0.3},"
          + "\"amrmPolicyWeights\":{\"SC-1\":1.0},\"headroomAlpha\":1.0}";

  private static WeightedPolicyInfo createWeightedPolicyInfo() {
    SubClusterId subClusterId1 = SubClusterId.newInstance("SC-1");
    SubClusterId subClusterId2 = SubClusterId.newInstance("SC-2");
    WeightedPolicyInfo policyInfo = new WeightedPolicyInfo();
    Map<SubClusterIdInfo, Float> routerWeights = new HashMap<>();
    routerWeights.put(new SubClusterIdInfo(subClusterId1), 0.7f);
    routerWeights.put(new SubClusterIdInfo(subClusterId2), 0.3f);
    policyInfo.setRouterPolicyWeights(routerWeights);
    Map<SubClusterIdInfo, Float> amrmWeights = new HashMap<>();
    amrmWeights.put(new SubClusterIdInfo(subClusterId1), 1.0f);
    policyInfo.setAMRMPolicyWeights(amrmWeights);
    policyInfo.setHeadroomAlpha(1.0f);
    return policyInfo;
  }

  @Test
  public void testRoundTrip() throws Exception {
    WeightedPolicyInfo policyInfo = createWeightedPolicyInfo();
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        policyInfo.toByteBuffer());
    assertEquals(policyInfo, parsed);
    assertEquals(1.0f, parsed.getHeadroomAlpha(), 0.000001f);
  }

  @Test
  public void testToByteBufferWritesJersey1MappedNotation() throws Exception {
    WeightedPolicyInfo policyInfo = createWeightedPolicyInfo();
    String json = new String(policyInfo.toByteBuffer().array(),
        StandardCharsets.UTF_8);
    JsonNode root = MAPPER.readTree(json);

    // the weight maps must be wrapped in an entry array with key/value
    // pairs, the only shape the 3.4 mapped notation reader populates
    Map<String, Float> routerEntries =
        entryMapToIdValues(root.get("routerPolicyWeights"));
    assertEquals(2, routerEntries.size());
    assertEquals(0.7f, routerEntries.get("SC-1"), 0.000001f);
    assertEquals(0.3f, routerEntries.get("SC-2"), 0.000001f);
    Map<String, Float> amrmEntries =
        entryMapToIdValues(root.get("amrmPolicyWeights"));
    assertEquals(1, amrmEntries.size());
    assertEquals(1.0f, amrmEntries.get("SC-1"), 0.000001f);
    assertEquals(1.0f, root.get("headroomAlpha").floatValue(), 0.000001f);
  }

  private static Map<String, Float> entryMapToIdValues(JsonNode weightMap) {
    assertTrue(weightMap.isObject());
    JsonNode entry = weightMap.get("entry");
    assertTrue(entry.isArray());
    Map<String, Float> values = new HashMap<>();
    for (JsonNode element : entry) {
      assertTrue(element.has("key") && element.has("value"));
      values.put(element.get("key").get("id").asText(),
          element.get("value").floatValue());
    }
    return values;
  }

  @Test
  public void testParseNullWeightMapsToEmptyMaps() throws Exception {
    // 3.4 writes an empty weight map as JSON null and reads it back as an
    // empty map; the field must not stay null, or callers such as
    // GPGPoliciesBlock.policyWeight2String NPE (YARN-12080)
    String json =
        "{\"routerPolicyWeights\":null,\"amrmPolicyWeights\":null,"
            + "\"headroomAlpha\":1.0}";
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
    assertNotNull(parsed.getRouterPolicyWeights());
    assertTrue(parsed.getRouterPolicyWeights().isEmpty());
    assertNotNull(parsed.getAMRMPolicyWeights());
    assertTrue(parsed.getAMRMPolicyWeights().isEmpty());
    assertEquals(1.0f, parsed.getHeadroomAlpha(), 0.000001f);
  }

  @Test
  public void testParseMappedNotationWrittenBy34() throws Exception {
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(MAPPED_NOTATION_34.getBytes(StandardCharsets.UTF_8)));
    assertEquals(2, parsed.getRouterPolicyWeights().size());
    assertEquals(0.7f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("SC-1")),
        0.000001f);
    assertEquals(0.3f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("SC-2")),
        0.000001f);
    assertEquals(1, parsed.getAMRMPolicyWeights().size());
    assertEquals(1.0f,
        parsed.getAMRMPolicyWeights().get(new SubClusterIdInfo("SC-1")),
        0.000001f);
    assertEquals(1.0f, parsed.getHeadroomAlpha(), 0.000001f);
  }

  @Test
  public void testParsePlainNotationWrittenByTrunk() throws Exception {
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(PLAIN_NOTATION_TRUNK.getBytes(StandardCharsets.UTF_8)));
    assertEquals(2, parsed.getRouterPolicyWeights().size());
    assertEquals(0.7f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("SC-1")),
        0.000001f);
    assertEquals(0.3f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("SC-2")),
        0.000001f);
    assertEquals(1, parsed.getAMRMPolicyWeights().size());
    assertEquals(1.0f, parsed.getHeadroomAlpha(), 0.000001f);
  }

  @Test
  public void testParsePlainNotationWithEntryAsSubClusterId()
      throws Exception {
    // a sub-cluster id that literally equals "entry" must not be mistaken
    // for the mapped notation wrapper, whose entry value is an array or
    // an object, never a number
    String json =
        "{\"routerPolicyWeights\":{\"entry\":0.7},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
    assertEquals(1, parsed.getRouterPolicyWeights().size());
    assertEquals(0.7f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("entry")),
        0.000001f);
  }

  @Test
  public void testParseMalformedWeightValue() {
    String json =
        "{\"routerPolicyWeights\":{\"SC-1\":\"not-a-number\"},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testParseMappedNotationNonNumericWeightValue() {
    // a quoted non-numeric weight in a 3.4-notation entry must fail to parse
    // instead of yielding a meaningless weight (coverage folded in from
    // YARN-12079, whose PR #9082 was closed in favor of this PR)
    String json =
        "{\"routerPolicyWeights\":{\"entry\":["
            + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"abc\"}]},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testParseUnrecognizedNotationRejected() {
    // a payload that is neither the mapped nor the plain notation must fail
    // to parse instead of silently yielding empty weights (YARN-12080)
    String stringPayload =
        "{\"routerPolicyWeights\":\"SC-1=0.7\","
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(stringPayload.getBytes(StandardCharsets.UTF_8))));
    String arrayPayload =
        "{\"routerPolicyWeights\":[{\"SC-1\":0.7}],"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(arrayPayload.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testParseMappedNotationMissingWeightValue() {
    // a 3.4-notation entry without a value must fail to parse instead of
    // yielding a meaningless weight
    String json =
        "{\"routerPolicyWeights\":{\"entry\":[{\"key\":{\"id\":\"SC-1\"}}]},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testParseMappedNotationMissingKey() {
    // a 3.4-notation entry without a key must fail to parse instead of
    // yielding a null-id entry in the weights map
    String json =
        "{\"routerPolicyWeights\":{\"entry\":[{\"value\":0.7}]},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testParseMappedNotationKeyWithoutId() {
    // a key object without an id field is treated like a missing key
    String json =
        "{\"routerPolicyWeights\":{\"entry\":[{\"key\":{},\"value\":0.7}]},"
            + "\"amrmPolicyWeights\":{},\"headroomAlpha\":1.0}";
    assertThrows(FederationPolicyInitializationException.class,
        () -> WeightedPolicyInfo.fromByteBuffer(
            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8))));
  }

  @Test
  public void testToByteBufferSkipsNullIdAndNullValueEntries() throws Exception {
    // the serializer must omit entries the 3.4 reader would reject: a
    // no-arg-constructed SubClusterIdInfo has a null id and a null Float
    // value has no wire representation in the mapped notation
    Map<SubClusterIdInfo, Float> routerWeights = new HashMap<>();
    routerWeights.put(new SubClusterIdInfo(), 0.5f);
    routerWeights.put(new SubClusterIdInfo("SC-1"), null);
    routerWeights.put(new SubClusterIdInfo("SC-2"), 0.3f);
    WeightedPolicyInfo policyInfo = new WeightedPolicyInfo();
    policyInfo.setRouterPolicyWeights(routerWeights);
    policyInfo.setAMRMPolicyWeights(new HashMap<>());
    policyInfo.setHeadroomAlpha(1.0f);

    String json = new String(policyInfo.toByteBuffer().array(),
        StandardCharsets.UTF_8);
    Map<String, Float> routerEntries =
        entryMapToIdValues(MAPPER.readTree(json).get("routerPolicyWeights"));
    assertEquals(1, routerEntries.size());
    assertEquals(0.3f, routerEntries.get("SC-2"), 0.000001f);

    // the skipped entries must not silently reappear when the payload is
    // parsed back
    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
    assertEquals(1, parsed.getRouterPolicyWeights().size());
    assertEquals(0.3f,
        parsed.getRouterPolicyWeights().get(new SubClusterIdInfo("SC-2")),
        0.000001f);
  }

  @Test
  public void testToByteBufferWritesEmptyWeightMapAsEmptyEntryArray()
      throws Exception {
    // an empty weight map must be written as an entry array and read back
    // as an empty map, not as JSON null
    WeightedPolicyInfo policyInfo = new WeightedPolicyInfo();
    policyInfo.setRouterPolicyWeights(new HashMap<>());
    policyInfo.setAMRMPolicyWeights(new HashMap<>());
    policyInfo.setHeadroomAlpha(1.0f);

    String json = new String(policyInfo.toByteBuffer().array(),
        StandardCharsets.UTF_8);
    JsonNode root = MAPPER.readTree(json);
    assertTrue(root.get("routerPolicyWeights").get("entry").isArray());
    assertEquals(0, root.get("routerPolicyWeights").get("entry").size());
    assertTrue(root.get("amrmPolicyWeights").get("entry").isArray());
    assertEquals(0, root.get("amrmPolicyWeights").get("entry").size());

    WeightedPolicyInfo parsed = WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
    assertNotNull(parsed.getRouterPolicyWeights());
    assertTrue(parsed.getRouterPolicyWeights().isEmpty());
    assertNotNull(parsed.getAMRMPolicyWeights());
    assertTrue(parsed.getAMRMPolicyWeights().isEmpty());
  }
}
