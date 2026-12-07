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
package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.apache.hadoop.hdfs.server.blockmanagement.DatacenterAsyncWriterAdoptionOutcome;

/** Journal record for a verified set of prepared writer receipts. */
final class DatacenterAsyncWriterReady {
  private final DatacenterAsyncWriterAdoptionOutcome outcome;
  private final byte[] audit;

  DatacenterAsyncWriterReady(DatacenterAsyncWriterAdoptionOutcome outcome, byte[] audit)
      throws IOException {
    if (outcome == null || audit == null || audit.length != 32) {
      throw new IOException("Invalid writer READY record");
    }
    this.outcome = outcome;
    this.audit = audit.clone();
  }

  DatacenterAsyncWriterAdoptionOutcome outcome() {
    return outcome;
  }

  byte[] toBytes() throws IOException {
    byte[] accepted = outcome.toBytes();
    return ByteBuffer.allocate(Integer.BYTES + accepted.length + audit.length)
        .putInt(1).put(accepted).put(audit).array();
  }

  static DatacenterAsyncWriterReady fromBytes(byte[] bytes) throws IOException {
    if (bytes.length <= Integer.BYTES + 32 || ByteBuffer.wrap(bytes).getInt() != 1) {
      throw new IOException("Unsupported writer READY record");
    }
    int end = bytes.length - 32;
    return new DatacenterAsyncWriterReady(DatacenterAsyncWriterAdoptionOutcome.fromBytes(
        Arrays.copyOfRange(bytes, Integer.BYTES, end)),
        Arrays.copyOfRange(bytes, end, bytes.length));
  }
}
