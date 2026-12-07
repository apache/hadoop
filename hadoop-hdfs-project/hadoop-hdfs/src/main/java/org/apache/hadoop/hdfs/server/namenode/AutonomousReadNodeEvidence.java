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
import org.apache.hadoop.classification.InterfaceAudience;

/** Server-only handoff of an original-age witness;never deserialize this from a client. */
@InterfaceAudience.Private
final class AutonomousReadNodeEvidence {
  private final AutonomousReadView source;
  private final AutonomousReadIsolationController.Snapshot health;
  private final AutonomousReadProofReceiver.Witness witness;

  AutonomousReadNodeEvidence(AutonomousReadView source,
      AutonomousReadIsolationController.Snapshot health,
      AutonomousReadProofReceiver.Witness witness) {
    this.source = source;
    this.health = health;
    this.witness = witness;
  }

  long getTxId() {
    return witness.getTxId();
  }

  long getEpoch() {
    return witness.getEpoch();
  }

  String getStaticSecurityDigest() {
    return witness.getStaticSecurityDigest();
  }

  long getVerifiedAtMs() {
    return witness.getVerifiedAtMs();
  }

  boolean belongsTo(FSNamesystem namesystem) {
    return source.belongsTo(namesystem);
  }

  boolean sameProof(AutonomousReadNodeEvidence other) {
    return other != null && source == other.source && witness == other.witness;
  }

  long getRemainingMs() {
    return source.remainingEvidenceMs(witness, health);
  }

  long getRemainingMs(long requestedMaxAgeMs) {
    return source.remainingEvidenceMs(witness, health, requestedMaxAgeMs);
  }

  <T> T read(AutonomousReadAdmission.Limits limits, boolean optedIn, long minimum,
      long maxAgeMs, AutonomousReadView.MetadataOperation<T> operation) throws IOException {
    return source.readNodeEvidence(witness, health, limits, optedIn, minimum, maxAgeMs, operation);
  }
}
