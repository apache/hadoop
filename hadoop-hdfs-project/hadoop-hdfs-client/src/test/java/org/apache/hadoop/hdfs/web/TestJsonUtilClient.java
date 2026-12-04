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

package org.apache.hadoop.hdfs.web;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link JsonUtilClient#isJsonCompatible(String)}.
 */
public class TestJsonUtilClient {

  @ParameterizedTest
  @ValueSource(strings = {"application/json",
      "application/json;charset=UTF-8", "Application/JSON",
      "application/*", "*/*"})
  public void testJsonCompatible(String contentType) {
    assertTrue(JsonUtilClient.isJsonCompatible(contentType));
  }

  @ParameterizedTest
  @ValueSource(strings = {"text/html", "text/plain", "application/xml",
      "application", ""})
  public void testNotJsonCompatible(String contentType) {
    assertFalse(JsonUtilClient.isJsonCompatible(contentType));
  }
}
