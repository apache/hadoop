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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.adapters.XmlAdapter;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.yarn.server.federation.store.records.SubClusterIdInfo;

/**
 * Binds a sub-cluster weight map as a list of key/value entries, the form
 * the JAXB runtime gives a {@link Map} property, e.g.
 * {@code {"entry":[{"key":{"id":"SC-1"},"value":0.7}]}}. Jackson does not
 * apply that JAXB built-in mapping, so this adapter spells it out.
 */
@InterfaceAudience.Private
@InterfaceStability.Evolving
public class SubClusterWeightsAdapter extends
    XmlAdapter<SubClusterWeightsAdapter.Weights, Map<SubClusterIdInfo, Float>> {

  /** The entries of a weight map. */
  @XmlAccessorType(XmlAccessType.FIELD)
  public static class Weights {
    private List<Entry> entry = new ArrayList<>();
  }

  /** One sub-cluster and its weight. */
  @XmlAccessorType(XmlAccessType.FIELD)
  public static class Entry {
    private SubClusterIdInfo key;
    private Float value;
  }

  @Override
  public Map<SubClusterIdInfo, Float> unmarshal(Weights weights) {
    Map<SubClusterIdInfo, Float> map = new HashMap<>();
    if (weights != null && weights.entry != null) {
      for (Entry e : weights.entry) {
        map.put(e.key, e.value);
      }
    }
    return map;
  }

  @Override
  public Weights marshal(Map<SubClusterIdInfo, Float> map) {
    Weights weights = new Weights();
    for (Map.Entry<SubClusterIdInfo, Float> e : map.entrySet()) {
      Entry entry = new Entry();
      entry.key = e.getKey();
      entry.value = e.getValue();
      weights.entry.add(entry);
    }
    return weights;
  }
}
