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
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.apache.hadoop.yarn.server.federation.policies.exceptions
    .FederationPolicyInitializationException;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link WeightedPolicyInfo} JSON (de)serialization, covering
 * both the native Jackson notation written by trunk and the Jersey 1 natural
 * notation written by 3.4 (HADOOP-15984 / YARN-12079).
 */
public class TestWeightedPolicyInfo {

  private static final String TRUNK_PAYLOAD =
      "{\"routerPolicyWeights\":{\"SC-1\":0.7,\"SC-2\":0.3},"
          + "\"amrmPolicyWeights\":{\"SC-1\":0.5,\"SC-2\":0.5},"
          + "\"headroomAlpha\":1.0}";

  private static final String JERSEY1_PAYLOAD =
      "{\"routerPolicyWeights\":{\"entry\":["
          + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"0.7\"},"
          + "{\"key\":{\"id\":\"SC-2\"},\"value\":\"0.3\"}]},"
          + "\"amrmPolicyWeights\":{\"entry\":["
          + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"0.5\"},"
          + "{\"key\":{\"id\":\"SC-2\"},\"value\":\"0.5\"}]},"
          + "\"headroomAlpha\":\"1.0\"}";

  private static WeightedPolicyInfo parse(String payload) throws Exception {
    return WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void testParseTrunkNativePayload() throws Exception {
    WeightedPolicyInfo info = parse(TRUNK_PAYLOAD);
    Map<SubClusterIdInfo, Float> routerWeights =
        info.getRouterPolicyWeights();
    assertEquals(2, routerWeights.size());
    assertEquals(0.7f, routerWeights.get(new SubClusterIdInfo("SC-1")), 1e-6);
    assertEquals(0.3f, routerWeights.get(new SubClusterIdInfo("SC-2")), 1e-6);
    Map<SubClusterIdInfo, Float> amrmWeights =
        info.getAMRMPolicyWeights();
    assertEquals(2, amrmWeights.size());
    assertEquals(0.5f, amrmWeights.get(new SubClusterIdInfo("SC-1")), 1e-6);
    assertEquals(0.5f, amrmWeights.get(new SubClusterIdInfo("SC-2")), 1e-6);
    assertEquals(1.0f, info.getHeadroomAlpha(), 1e-6);
  }

  @Test
  public void testParseJersey1NaturalNotationPayload() throws Exception {
    WeightedPolicyInfo info = parse(JERSEY1_PAYLOAD);
    Map<SubClusterIdInfo, Float> routerWeights =
        info.getRouterPolicyWeights();
    assertEquals(2, routerWeights.size());
    assertEquals(0.7f, routerWeights.get(new SubClusterIdInfo("SC-1")), 1e-6);
    assertEquals(0.3f, routerWeights.get(new SubClusterIdInfo("SC-2")), 1e-6);
    Map<SubClusterIdInfo, Float> amrmWeights =
        info.getAMRMPolicyWeights();
    assertEquals(2, amrmWeights.size());
    assertEquals(0.5f, amrmWeights.get(new SubClusterIdInfo("SC-1")), 1e-6);
    assertEquals(0.5f, amrmWeights.get(new SubClusterIdInfo("SC-2")), 1e-6);
    assertEquals(1.0f, info.getHeadroomAlpha(), 1e-6);
  }

  @Test
  public void testRoundTripTrunkNotation() throws Exception {
    WeightedPolicyInfo parsed = parse(TRUNK_PAYLOAD);
    WeightedPolicyInfo reparsed =
        parse(new String(parsed.toByteBuffer().array(),
            StandardCharsets.UTF_8));
    assertEquals(parsed, reparsed);
  }

  @Test
  public void testParseNativePayloadWithReservedEntryId() throws Exception {
    // A sub-cluster literally named "entry" must parse as a native map key,
    // not as a Jersey 1 natural notation marker.
    WeightedPolicyInfo info = parse(
        "{\"routerPolicyWeights\":{\"entry\":0.3,\"SC-1\":0.7},"
            + "\"headroomAlpha\":1.0}");
    Map<SubClusterIdInfo, Float> routerWeights =
        info.getRouterPolicyWeights();
    assertEquals(2, routerWeights.size());
    assertEquals(0.3f, routerWeights.get(new SubClusterIdInfo("entry")),
        1e-6);
    assertEquals(0.7f, routerWeights.get(new SubClusterIdInfo("SC-1")), 1e-6);
    assertEquals(1.0f, info.getHeadroomAlpha(), 1e-6);
    assertNotNull(info);
  }

  @Test
  public void testFromByteBufferRejectsNonNumericWeight() {
    // A corrupt weight value in a 3.4-style quoted payload must surface as the
    // documented FederationPolicyInitializationException, not as a raw
    // NumberFormatException.
    assertThrows(FederationPolicyInitializationException.class, () -> parse(
        "{\"routerPolicyWeights\":{\"entry\":["
            + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"abc\"}]},"
            + "\"headroomAlpha\":\"1.0\"}"));
    // The same contract holds for the native notation, where a corrupt weight
    // already failed through Jackson's own InvalidFormatException path.
    assertThrows(FederationPolicyInitializationException.class, () -> parse(
        "{\"routerPolicyWeights\":{\"SC-1\":\"abc\"},"
            + "\"headroomAlpha\":1.0}"));
  }
}
