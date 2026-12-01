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
import java.util.Map;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;

import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;

/**
 * Jackson deserializer for the {@code Map<SubClusterIdInfo, Float>} weight
 * maps of {@link WeightedPolicyInfo}.
 *
 * Before HADOOP-15984, the weights were persisted with the Jersey 1 JAXB
 * stack using the JSON "natural" notation, which stores each map as an
 * {@code entry} array of {@code {"key":{"id":"..."},"value":"..."}} objects
 * with the weights quoted as strings. Trunk persists the same maps in plain
 * Jackson map notation, with the sub-cluster id as the key and the weight as
 * a number.
 *
 * The two shapes are detected structurally, not by key name: a field whose
 * value is an array is parsed as Jersey 1 natural notation, any other field
 * is parsed as a native {@code <subClusterId, weight>} map entry. This keeps
 * a sub-cluster literally named {@code entry} parsing correctly in native
 * notation.
 */
public class SubClusterWeightsDeserializer
    extends JsonDeserializer<Map<SubClusterIdInfo, Float>> {

  private static final String ENTRY_FIELD = "entry";
  private static final String KEY_FIELD = "key";
  private static final String ID_FIELD = "id";
  private static final String VALUE_FIELD = "value";

  @Override
  public Map<SubClusterIdInfo, Float> deserialize(JsonParser p,
      DeserializationContext ctxt) throws IOException {
    Map<SubClusterIdInfo, Float> weights = new HashMap<>();

    if (p.currentToken() == null) {
      p.nextToken();
    }
    if (p.currentToken() != JsonToken.START_OBJECT) {
      return (Map) ctxt.handleUnexpectedToken(Map.class, p);
    }

    JsonToken token = p.nextToken();
    while (token != JsonToken.END_OBJECT) {
      // token is FIELD_NAME here.
      String fieldName = p.currentName();
      JsonToken valueToken = p.nextToken();
      if (ENTRY_FIELD.equals(fieldName) && valueToken == JsonToken.START_ARRAY) {
        // Jersey 1 natural notation: an entry array of key/value pairs.
        parseEntryArray(p, ctxt, weights);
      } else {
        // Native Jackson notation: the field name is the sub-cluster id.
        weights.put(new SubClusterIdInfo(fieldName), parseWeight(p, ctxt));
      }
      token = p.nextToken();
    }
    return weights;
  }

  /**
   * Parses a Jersey 1 natural notation entry array:
   * {@code [{"key":{"id":"SC-1"},"value":"0.3"},...]}.
   */
  private void parseEntryArray(JsonParser p, DeserializationContext ctxt,
      Map<SubClusterIdInfo, Float> weights) throws IOException {
    while (p.nextToken() != JsonToken.END_ARRAY) {
      SubClusterIdInfo key = null;
      Float value = null;
      while (p.nextToken() != JsonToken.END_OBJECT) {
        String fieldName = p.currentName();
        JsonToken valueToken = p.nextToken();
        if (KEY_FIELD.equals(fieldName) && valueToken == JsonToken.START_OBJECT) {
          key = parseEntryKey(p, ctxt);
        } else if (VALUE_FIELD.equals(fieldName)) {
          value = parseWeight(p, ctxt);
        } else {
          if (valueToken == JsonToken.START_OBJECT
              || valueToken == JsonToken.START_ARRAY) {
            p.skipChildren();
          }
        }
      }
      if (key != null) {
        weights.put(key, value == null ? 0f : value);
      }
    }
  }

  /**
   * Parses an entry key object: {@code {"id":"SC-1"}}.
   */
  private SubClusterIdInfo parseEntryKey(JsonParser p,
      DeserializationContext ctxt) throws IOException {
    String id = null;
    while (p.nextToken() != JsonToken.END_OBJECT) {
      String fieldName = p.currentName();
      JsonToken valueToken = p.nextToken();
      if (ID_FIELD.equals(fieldName) && valueToken == JsonToken.VALUE_STRING) {
        id = p.getText();
      } else {
        if (valueToken == JsonToken.START_OBJECT
            || valueToken == JsonToken.START_ARRAY) {
          p.skipChildren();
        }
      }
    }
    return new SubClusterIdInfo(id);
  }

  /**
   * Parses a weight value, accepting both the native numeric form and the
   * quoted string form used by the Jersey 1 natural notation.
   */
  private Float parseWeight(JsonParser p, DeserializationContext ctxt)
      throws IOException {
    JsonToken token = p.currentToken();
    if (token == JsonToken.VALUE_NUMBER_INT
        || token == JsonToken.VALUE_NUMBER_FLOAT) {
      return p.getFloatValue();
    }
    if (token == JsonToken.VALUE_STRING) {
      String text = p.getText().trim();
      try {
        return Float.parseFloat(text);
      } catch (NumberFormatException e) {
        // Surface the failure through Jackson so that
        // WeightedPolicyInfo.fromByteBuffer wraps it in its documented
        // FederationPolicyInitializationException instead of letting a raw
        // NumberFormatException escape.
        throw ctxt.weirdStringException(text, Float.class,
            "federation policy weight");
      }
    }
    return (Float) ctxt.handleUnexpectedToken(Float.class, p);
  }
}
