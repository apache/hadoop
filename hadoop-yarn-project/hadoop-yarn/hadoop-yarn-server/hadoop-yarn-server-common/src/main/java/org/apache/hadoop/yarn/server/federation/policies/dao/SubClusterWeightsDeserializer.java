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

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.DeserializationContext;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;

/**
 * Jackson deserializer that reads a sub-cluster weight map in both notations
 * that exist in federation state stores:
 * <ul>
 * <li>the Jersey 1 JAXB mapped notation ({@code JSONConfiguration.DEFAULT})
 * written by Hadoop 3.4 and by {@link WeightedPolicyInfo#toByteBuffer()}, e.g.
 * {@code {"entry":[{"key":{"id":"SC-1"},"value":0.7}]}} (a single-entry map
 * may also appear as a bare object, as the 3.4 writer emits it);</li>
 * <li>the plain map notation written by trunk between HADOOP-15984 and
 * YARN-12080, e.g. {@code {"SC-1":0.7}}.</li>
 * </ul>
 * The notation is detected from the payload shape, not from key names, so a
 * sub-cluster id that literally equals "entry" in plain notation is still
 * parsed correctly.
 */
@InterfaceAudience.Private
@InterfaceStability.Evolving
public class SubClusterWeightsDeserializer
    extends JsonDeserializer<Map<SubClusterIdInfo, Float>> {

  @Override
  public Map<SubClusterIdInfo, Float> getNullValue(
      DeserializationContext context) {
    // Hadoop 3.4 writes an empty weight map as JSON null and reads it back
    // as an empty map, so a null weight map must deserialize to an empty
    // map rather than stay null (YARN-12080); a null field would NPE
    // callers such as GPGPoliciesBlock.policyWeight2String.
    return new HashMap<>();
  }

  @Override
  public Map<SubClusterIdInfo, Float> deserialize(JsonParser parser,
      DeserializationContext context) throws IOException {
    JsonNode node = parser.getCodec().readTree(parser);
    Map<SubClusterIdInfo, Float> weights = new HashMap<>();
    JsonNode entry = node.get("entry");
    if (entry != null && (entry.isArray() || entry.isObject())) {
      deserializeMappedNotation(parser, entry, weights);
    } else if (node.isObject()) {
      deserializePlainNotation(parser, node, weights);
    } else {
      throw new JsonMappingException(parser,
          "Unrecognized notation for sub-cluster weights.");
    }
    return weights;
  }

  /**
   * Parses the mapped notation, where the {@code entry} field is either an
   * array of {@code {"key":...,"value":...}} pairs or (as the 3.4 writer
   * emits for single-entry maps) one such pair directly.
   */
  private void deserializeMappedNotation(JsonParser parser, JsonNode entry,
      Map<SubClusterIdInfo, Float> weights) throws IOException {
    Iterator<JsonNode> entries =
        entry.isArray() ? entry.elements()
            : java.util.Collections.singletonList(entry).iterator();
    while (entries.hasNext()) {
      JsonNode element = entries.next();
      weights.put(deserializeKey(parser, element.get("key")),
          deserializeWeight(parser, element.get("value")));
    }
  }

  /**
   * Parses the plain map notation, where the fields are sub-cluster ids
   * mapped to their weights.
   */
  private void deserializePlainNotation(JsonParser parser, JsonNode node,
      Map<SubClusterIdInfo, Float> weights) throws IOException {
    Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> field = fields.next();
      weights.put(new SubClusterIdInfo(field.getKey()),
          deserializeWeight(parser, field.getValue()));
    }
  }

  private SubClusterIdInfo deserializeKey(JsonParser parser, JsonNode keyNode)
      throws IOException {
    if (keyNode == null || keyNode.isNull()) {
      throw new JsonMappingException(parser,
          "Sub-cluster key missing in sub-cluster weights.");
    }
    if (keyNode.isTextual()) {
      return new SubClusterIdInfo(keyNode.asText());
    }
    JsonNode idNode = keyNode.get("id");
    if (idNode == null || idNode.isNull()) {
      throw new JsonMappingException(parser,
          "Sub-cluster key missing in sub-cluster weights.");
    }
    return new SubClusterIdInfo(idNode.asText());
  }

  private float deserializeWeight(JsonParser parser, JsonNode valueNode)
      throws IOException {
    if (valueNode == null || valueNode.isNull()) {
      throw new JsonMappingException(parser,
          "Weight value missing in sub-cluster weights.");
    }
    if (valueNode.isNumber()) {
      return valueNode.floatValue();
    }
    try {
      return Float.parseFloat(valueNode.asText());
    } catch (NumberFormatException e) {
      throw new JsonMappingException(parser,
          "Cannot parse weight value " + valueNode.asText()
              + " as a float.");
    }
  }
}
