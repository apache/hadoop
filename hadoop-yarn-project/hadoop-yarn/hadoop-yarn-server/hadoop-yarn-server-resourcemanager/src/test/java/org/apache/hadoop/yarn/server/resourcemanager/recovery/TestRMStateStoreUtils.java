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

package org.apache.hadoop.yarn.server.resourcemanager.recovery;

import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.Credentials;
import org.apache.hadoop.yarn.security.client.RMDelegationTokenIdentifier;
import org.apache.hadoop.yarn.server.resourcemanager.recovery.records.RMDelegationTokenIdentifierData;
import org.apache.hadoop.yarn.server.resourcemanager.recovery.records.impl.pb.ApplicationAttemptStateDataPBImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TestRMStateStoreUtils {

  @Test
  public void testApplicationAttemptUsageMapsRoundTrip() {
    Map<String, Long> usage = Map.of("memory-mb", 1024L, "vcores", 20L);
    Map<String, Long> preempted = Map.of("memory-mb", 256L, "vcores", 2L);
    ApplicationAttemptStateDataPBImpl record = new ApplicationAttemptStateDataPBImpl();
    record.setResourceSecondsMap(usage);
    record.setPreemptedResourceSecondsMap(preempted);
    ApplicationAttemptStateDataPBImpl restored =
        new ApplicationAttemptStateDataPBImpl(record.getProto());

    assertEquals(usage, restored.getResourceSecondsMap());
    assertEquals(preempted, restored.getPreemptedResourceSecondsMap());
  }

  @Test
  public void testReadRMDelegationTokenIdentifierData()
      throws Exception {
    testReadRMDelegationTokenIdentifierData(false);
  }

  @Test
  public void testReadRMDelegationTokenIdentifierDataOldFormat()
      throws Exception {
    testReadRMDelegationTokenIdentifierData(true);
  }

  public void testReadRMDelegationTokenIdentifierData(boolean oldFormat)
      throws Exception {
    RMDelegationTokenIdentifier token = new RMDelegationTokenIdentifier(
        new Text("alice"), new Text("bob"), new Text("colin"));
    token.setIssueDate(123);
    token.setMasterKeyId(321);
    token.setMaxDate(314);
    token.setSequenceNumber(12345);
    DataInputBuffer inBuf = new DataInputBuffer();
    if (oldFormat) {
      DataOutputBuffer outBuf = new DataOutputBuffer();
      token.writeInOldFormat(outBuf);
      outBuf.writeLong(42);   // renewDate
      inBuf.reset(outBuf.getData(), 0, outBuf.getLength());
    } else {
      RMDelegationTokenIdentifierData tokenIdentifierData
          = new RMDelegationTokenIdentifierData(token, 42);
      byte[] data = tokenIdentifierData.toByteArray();
      inBuf.reset(data, 0, data.length);
    }

    RMDelegationTokenIdentifierData identifierData
        = RMStateStoreUtils.readRMDelegationTokenIdentifierData(inBuf);
    assertEquals(-1, inBuf.read(),
        "Found unexpected data still in the InputStream");

    RMDelegationTokenIdentifier identifier
        = identifierData.getTokenIdentifier();
    assertEquals("alice", identifier.getUser().getUserName());
    assertEquals(new Text("bob"), identifier.getRenewer());
    assertEquals("colin", identifier.getUser().getRealUser().getUserName());
    assertEquals(123, identifier.getIssueDate());
    assertEquals(321, identifier.getMasterKeyId());
    assertEquals(314, identifier.getMaxDate());
    assertEquals(12345, identifier.getSequenceNumber());
    assertEquals(42, identifierData.getRenewDate());
  }

  @Test
  public void testClearCachedAttemptTokens() {
    ApplicationAttemptStateDataPBImpl state = new ApplicationAttemptStateDataPBImpl();
    state.setAppAttemptTokens(new Credentials());
    ApplicationAttemptStateDataPBImpl restored =
        new ApplicationAttemptStateDataPBImpl(state.getProto());
    assertNotNull(restored.getAppAttemptTokens());
    restored.setAppAttemptTokens(null);
    assertNull(restored.getAppAttemptTokens());
    assertFalse(restored.getProto().hasAppAttemptTokens());
  }

  @Test
  public void testSerializeUpdatedAttemptUsageMaps() {
    ApplicationAttemptStateDataPBImpl attempt = new ApplicationAttemptStateDataPBImpl();
    attempt.setResourceSecondsMap(Map.of("gpu", 2L));
    attempt.setPreemptedResourceSecondsMap(Map.of("gpu", 1L));
    ApplicationAttemptStateDataPBImpl restored =
        new ApplicationAttemptStateDataPBImpl(attempt.getProto());
    // Reading a sparse map exposes default zero values for memory and vcores.
    assertEquals(0L, restored.getResourceSecondsMap().get("vcores"));
    assertEquals(0L, restored.getPreemptedResourceSecondsMap().get("vcores"));
    assertEquals(attempt.getProto(), restored.getProto());
    restored.getResourceSecondsMap().put("gpu", 3L);
    restored.getPreemptedResourceSecondsMap().clear();
    ApplicationAttemptStateDataPBImpl updated =
        new ApplicationAttemptStateDataPBImpl(restored.getProto());
    assertEquals(3L, updated.getResourceSecondsMap().get("gpu"));
    assertEquals(0, restored.getProto().getPreemptedResourceUsageMapCount());
  }

  @Test
  public void testSerializeUsageMapsAsOfSet() {
    Map<String, Long> usage = new HashMap<>(Map.of("gpu", 2L));
    Map<String, Long> preempted = new HashMap<>(Map.of("gpu", 1L));
    ApplicationAttemptStateDataPBImpl attempt = new ApplicationAttemptStateDataPBImpl();
    attempt.setResourceSecondsMap(usage);
    attempt.setPreemptedResourceSecondsMap(preempted);
    usage.put("gpu", 5L);
    preempted.clear();
    ApplicationAttemptStateDataPBImpl restored =
        new ApplicationAttemptStateDataPBImpl(attempt.getProto());
    assertEquals(2L, restored.getResourceSecondsMap().get("gpu"));
    assertEquals(1L, restored.getPreemptedResourceSecondsMap().get("gpu"));
  }

  @Test
  public void testRetrySerializeAfterInvalidUsageEntry() {
    ApplicationAttemptStateDataPBImpl attempt = new ApplicationAttemptStateDataPBImpl();
    attempt.setResourceSecondsMap(Map.of("gpu", 2L));
    attempt.setPreemptedResourceSecondsMap(Map.of("gpu", 1L));
    ApplicationAttemptStateDataPBImpl restored =
        new ApplicationAttemptStateDataPBImpl(attempt.getProto());
    restored.getResourceSecondsMap().put("bad", null);
    assertThrows(NullPointerException.class, restored::getProto);
    restored.getResourceSecondsMap().remove("bad");
    restored.getPreemptedResourceSecondsMap().put("bad", null);
    assertThrows(NullPointerException.class, restored::getProto);
    restored.getPreemptedResourceSecondsMap().remove("bad");
    ApplicationAttemptStateDataPBImpl retried =
        new ApplicationAttemptStateDataPBImpl(restored.getProto());
    assertEquals(2L, retried.getResourceSecondsMap().get("gpu"));
    assertEquals(1L, retried.getPreemptedResourceSecondsMap().get("gpu"));
  }

}
