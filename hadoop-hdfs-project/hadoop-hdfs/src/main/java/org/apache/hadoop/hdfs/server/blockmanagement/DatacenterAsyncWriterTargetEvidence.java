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
package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.IOException;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterFreeze;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterTransitionCommand;

/** Immutable typed input only; construction does not verify MAC, freshness or physical state. */
public final class DatacenterAsyncWriterTargetEvidence {
  private final DatacenterAsyncWriterTransitionCommand.Request prepared;
  private final DatacenterAsyncWriterAdoptionCommand.Request adopted;
  private final byte[] response;
  private final byte[] audit;

  private DatacenterAsyncWriterTargetEvidence(
      DatacenterAsyncWriterTransitionCommand.Request prepared,
      DatacenterAsyncWriterAdoptionCommand.Request adopted, byte[] response) throws IOException {
    if ((prepared == null) == (adopted == null) || response == null || response.length == 0
        || response.length > (prepared == null ? DatacenterAsyncWriterAdoptionStatus.MAX_BYTES
            : DatacenterAsyncProof.MAX_BYTES)) {
      throw new IOException("Invalid typed writer-target evidence");
    }
    this.prepared = prepared;
    this.adopted = adopted;
    this.response = response.clone();
    audit = DatacenterAsyncWriterSuccessor.evidenceDigest(prepared == null ? adopted.toBytes()
        : prepared.toBytes(), this.response); // Preserve historical32/33 audit bytes.
  }
  public static DatacenterAsyncWriterTargetEvidence prepared(
      DatacenterAsyncWriterTransitionCommand.Request request, byte[] receipt) throws IOException {
    return new DatacenterAsyncWriterTargetEvidence(request, null, receipt);
  }
  public static DatacenterAsyncWriterTargetEvidence adopted(
      DatacenterAsyncWriterAdoptionCommand.Request request, byte[] response) throws IOException {
    return new DatacenterAsyncWriterTargetEvidence(null, request, response);
  }
  public DatacenterAsyncWriterTransitionCommand.Request getPrepared() {
    return prepared;
  }
  public DatacenterAsyncWriterAdoptionCommand.Request getAdopted() {
    return adopted;
  }
  public DatacenterAsyncWriterFreeze getScope() {
    return prepared == null ? adopted.getCommand().getScope() : prepared.getCommand().getScope();
  }
  public byte[] getResponse() {
    return response.clone();
  }
  public byte[] getAudit() {
    return audit.clone();
  }
}
