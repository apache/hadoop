/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.protocolPB;

import org.apache.hadoop.ha.proto.HAServiceProtocolProtos.HAServiceStateProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos.HAServiceStateResponseProto;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Missing fields from old servers must never enable coordinated Standby reads. */
public class TestStandbyReadCapability {
  @Test
  public void testMissingCapabilityIsFalseAndLaterProbesRefreshIt() throws Exception {
    ClientNamenodeProtocolPB rpc = mock(ClientNamenodeProtocolPB.class);
    HAServiceStateResponseProto legacy = HAServiceStateResponseProto.newBuilder()
        .setState(HAServiceStateProto.STANDBY).build();
    HAServiceStateResponseProto enabled = HAServiceStateResponseProto.newBuilder()
        .setState(HAServiceStateProto.STANDBY).setStandbyReadsEnabled(true).build();
    when(rpc.getHAServiceState(isNull(), any())).thenReturn(legacy, enabled, legacy);
    ClientNamenodeProtocolTranslatorPB client = new ClientNamenodeProtocolTranslatorPB(rpc);
    assertFalse(client.isStandbyReadEnabled());
    client.getHAServiceState();
    assertFalse(client.isStandbyReadEnabled());
    client.getHAServiceState();
    assertTrue(client.isStandbyReadEnabled());
    client.getHAServiceState();
    assertFalse(client.isStandbyReadEnabled());
  }
}
