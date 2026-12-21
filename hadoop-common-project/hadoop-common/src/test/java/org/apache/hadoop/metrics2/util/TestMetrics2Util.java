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

package org.apache.hadoop.metrics2.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.metrics2.util.Metrics2Util.NameValuePair;
import org.apache.hadoop.metrics2.util.Metrics2Util.TopN;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test {@link Metrics2Util}.
 */
public class TestMetrics2Util {

  @Test
  public void testNameValuePairCompareToLargeValues() {
    NameValuePair small = new NameValuePair("small", 1L);
    NameValuePair large = new NameValuePair("large", 3_000_000_000L);
    assertTrue(small.compareTo(large) < 0);
    assertTrue(large.compareTo(small) > 0);

    NameValuePair zero = new NameValuePair("zero", 0L);
    NameValuePair max = new NameValuePair("max", Long.MAX_VALUE);
    assertTrue(zero.compareTo(max) < 0);
    assertTrue(max.compareTo(zero) > 0);

    // Values whose difference is a multiple of 2^32 must not compare equal.
    NameValuePair twoPow32 = new NameValuePair("twoPow32", 1L << 32);
    assertTrue(zero.compareTo(twoPow32) < 0);
    assertNotEquals(zero, twoPow32);
  }

  @Test
  public void testTopNWithValuesDifferingByMoreThanIntRange() {
    TopN topN = new TopN(2);
    topN.offer(new NameValuePair("a", 1L));
    topN.offer(new NameValuePair("b", 3_000_000_000L));
    topN.offer(new NameValuePair("c", 2L));
    topN.offer(new NameValuePair("d", 3L));
    assertEquals(3_000_000_006L, topN.getTotal());

    List<String> names = new ArrayList<>();
    List<Long> values = new ArrayList<>();
    while (!topN.isEmpty()) {
      NameValuePair entry = topN.poll();
      names.add(entry.getName());
      values.add(entry.getValue());
    }
    // TopN keeps the n largest entries and polls them in ascending order.
    assertEquals(Arrays.asList("d", "b"), names);
    assertEquals(Arrays.asList(3L, 3_000_000_000L), values);
  }
}
