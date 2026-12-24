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

package org.apache.hadoop.yarn.logaggregation;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link LogAggregationUtils}.
 */
public class TestLogAggregationUtils {

  private static final String NODE_STRING = "nm1.example.com_8041";

  @Test
  void testIsNodeLogFileMatchesFilesOfTheNode() {
    assertTrue(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041", NODE_STRING));
    assertTrue(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041_1000", NODE_STRING));
  }

  @Test
  void testIsNodeLogFileIgnoresFilesOfOtherNodes() {
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "dev-nm1.example.com_8041_1000", NODE_STRING));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_80410_1", NODE_STRING));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_804", NODE_STRING));
  }

  @Test
  void testIsNodeLogFileIgnoresTmpAndChecksumFiles() {
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041.tmp", NODE_STRING));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041-checksum", NODE_STRING));
  }

  @Test
  void testIsNodeLogFileWithPortPrefixOfAnotherPort() {
    assertTrue(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_804", "nm1.example.com_804"));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041_1", "nm1.example.com_804"));
  }

  @Test
  void testIsNodeLogFileWithHostOnlyNodeString() {
    assertTrue(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041", "nm1.example.com"));
    assertTrue(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041_1000", "nm1.example.com"));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "dev-nm1.example.com_8041_1000", "nm1.example.com"));
    assertFalse(LogAggregationUtils.isNodeLogFile(
        "nm1.example.com_8041_1000", "nm1"));
  }
}
