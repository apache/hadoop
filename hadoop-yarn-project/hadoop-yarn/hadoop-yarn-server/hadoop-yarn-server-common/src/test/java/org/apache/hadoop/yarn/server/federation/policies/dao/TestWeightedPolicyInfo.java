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

import org.apache.hadoop.yarn.server.federation.policies.exceptions.FederationPolicyInitializationException;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests the JSON format of {@link WeightedPolicyInfo}.
 */
public class TestWeightedPolicyInfo {

  private static WeightedPolicyInfo parse(String json)
      throws FederationPolicyInitializationException {
    return WeightedPolicyInfo.fromByteBuffer(
        ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
  }

  private static Map<SubClusterIdInfo, Float> weights(Object... idAndWeight) {
    Map<SubClusterIdInfo, Float> weights = new HashMap<>();
    for (int i = 0; i < idAndWeight.length; i += 2) {
      weights.put(new SubClusterIdInfo((String) idAndWeight[i]),
          (Float) idAndWeight[i + 1]);
    }
    return weights;
  }

  @Test
  public void testReadJsonWrittenBy34() throws Exception {
    // Written by 3.4.3: quoted values, and a one-entry map as a bare object.
    WeightedPolicyInfo policy = parse("{\"routerPolicyWeights\":{\"entry\":["
        + "{\"key\":{\"id\":\"SC-2\"},\"value\":\"0.3\"},"
        + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"0.7\"}]},"
        + "\"amrmPolicyWeights\":{\"entry\":"
        + "{\"key\":{\"id\":\"SC-1\"},\"value\":\"1.0\"}},"
        + "\"headroomAlpha\":\"0.5\"}");
    assertEquals(weights("SC-1", 0.7f, "SC-2", 0.3f),
        policy.getRouterPolicyWeights());
    assertEquals(weights("SC-1", 1.0f), policy.getAMRMPolicyWeights());
    assertEquals(0.5f, policy.getHeadroomAlpha());

    // Written by 3.4.3 for HomePolicyManager.
    policy = parse("{\"routerPolicyWeights\":{\"entry\":"
        + "{\"key\":{\"id\":\"\"},\"value\":\"1.0\"}},"
        + "\"amrmPolicyWeights\":{\"entry\":"
        + "{\"key\":{\"id\":\"\"},\"value\":\"1.0\"}},"
        + "\"headroomAlpha\":\"1.0\"}");
    assertEquals(weights("", 1.0f), policy.getRouterPolicyWeights());
    assertEquals(weights("", 1.0f), policy.getAMRMPolicyWeights());

    // Written by 3.4.3 for empty weight maps.
    policy = parse("{\"routerPolicyWeights\":null,"
        + "\"amrmPolicyWeights\":null,\"headroomAlpha\":\"1.0\"}");
    assertEquals(weights(), policy.getRouterPolicyWeights());
    assertEquals(weights(), policy.getAMRMPolicyWeights());
  }

  @Test
  public void testReadJsonWrittenBy350() throws Exception {
    // Written by 3.5.0: plain maps, plus amrmpolicyWeights from the getter.
    WeightedPolicyInfo policy = parse("{\"amrmpolicyWeights\":{\"SC-1\":1.0},"
        + "\"routerPolicyWeights\":{\"SC-2\":0.3,\"SC-1\":0.7},"
        + "\"amrmPolicyWeights\":{\"SC-1\":1.0},\"headroomAlpha\":0.5}");
    assertEquals(weights("SC-1", 0.7f, "SC-2", 0.3f),
        policy.getRouterPolicyWeights());
    assertEquals(weights("SC-1", 1.0f), policy.getAMRMPolicyWeights());
    assertEquals(0.5f, policy.getHeadroomAlpha());
  }

  @Test
  public void testWriteJsonReadableBy34() throws Exception {
    WeightedPolicyInfo policy = new WeightedPolicyInfo();
    policy.setRouterPolicyWeights(weights("SC-1", 1.0f));
    policy.setAMRMPolicyWeights(weights());
    policy.setHeadroomAlpha(0.5f);
    // The entry form 3.4 reads, without the amrmpolicyWeights 3.5.0 added.
    assertEquals("{\"routerPolicyWeights\":{\"entry\":["
        + "{\"key\":{\"id\":\"SC-1\"},\"value\":1.0}]},"
        + "\"amrmPolicyWeights\":{\"entry\":[]},\"headroomAlpha\":0.5}",
        new String(policy.toByteBuffer().array(), StandardCharsets.UTF_8));
  }

  @Test
  public void testRoundTrip() throws Exception {
    WeightedPolicyInfo policy = new WeightedPolicyInfo();
    policy.setRouterPolicyWeights(weights("SC-1", 0.7f, "SC-2", 0.3f));
    policy.setAMRMPolicyWeights(weights("SC-1", 0.6f, "SC-2", 0.4f));
    policy.setHeadroomAlpha(0.5f);
    WeightedPolicyInfo parsed =
        WeightedPolicyInfo.fromByteBuffer(policy.toByteBuffer());
    assertEquals(policy, parsed);
    assertEquals(0.5f, parsed.getHeadroomAlpha());
  }

  @Test
  public void testRejectMalformedJson() {
    assertThrows(FederationPolicyInitializationException.class,
        () -> parse("{\"routerPolicyWeights\":\"SC-1=0.7\"}"));
    assertThrows(FederationPolicyInitializationException.class,
        () -> parse("{\"routerPolicyWeights\":{\"SC-1\":\"not-a-number\"}}"));
  }
}
