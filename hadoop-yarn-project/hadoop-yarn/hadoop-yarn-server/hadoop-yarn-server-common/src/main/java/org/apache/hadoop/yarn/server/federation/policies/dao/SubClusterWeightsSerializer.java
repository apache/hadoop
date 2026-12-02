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
import java.util.Map;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;

/**
 * Jackson serializer that writes a sub-cluster weight map in the Jersey 1
 * JAXB mapped notation ({@code JSONConfiguration.DEFAULT}) still read by
 * Hadoop 3.4 components during a federation rolling upgrade:
 * <pre>
 * {"entry":[{"key":{"id":"SC-1"},"value":0.7},...]}
 * </pre>
 * The 3.4 reader ({@code JSONJAXBContext} with mapped notation) silently
 * parses the plain map notation into an empty map, so weighted policy
 * parameters written by trunk must use this shape to remain readable
 * across the upgrade (YARN-12080).
 */
@InterfaceAudience.Private
@InterfaceStability.Evolving
public class SubClusterWeightsSerializer
    extends JsonSerializer<Map<SubClusterIdInfo, Float>> {

  @Override
  public void serialize(Map<SubClusterIdInfo, Float> weights,
      JsonGenerator gen, SerializerProvider serializers) throws IOException {
    gen.writeStartObject();
    gen.writeArrayFieldStart("entry");
    if (weights != null) {
      for (Map.Entry<SubClusterIdInfo, Float> weight : weights.entrySet()) {
        SubClusterIdInfo subClusterId = weight.getKey();
        Float value = weight.getValue();
        // Skip entries the 3.4 reader would reject: a key without an id or a
        // key without a value must never be written.
        if (subClusterId == null || subClusterId.toString() == null
            || value == null) {
          continue;
        }
        gen.writeStartObject();
        gen.writeObjectFieldStart("key");
        gen.writeStringField("id", subClusterId.toString());
        gen.writeEndObject();
        gen.writeNumberField("value", value);
        gen.writeEndObject();
      }
    }
    gen.writeEndArray();
    gen.writeEndObject();
  }
}
