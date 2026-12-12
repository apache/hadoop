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
import java.io.InterruptedIOException;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.qjournal.client.ReadOnlyJournalProbes;
import org.apache.hadoop.hdfs.util.RpcReachability;

/** One full server-owned round; scheduling and proxy timeout policy are external. */
@InterfaceAudience.Private
final class AutonomousReadHealthProbe {
  private AutonomousReadHealthProbe() {
  }

  static AutonomousReadIsolationController.Outcome sample(AutonomousReadView view,
      FSEditLog journal, ClientProtocol active, long minimumTxId, int journalTimeoutMs)
      throws IOException {
    return sample(view, journal::probeSharedJournalReachability, active,
        minimumTxId, journalTimeoutMs);
  }

  static AutonomousReadIsolationController.Outcome sample(AutonomousReadView view,
      ReadOnlyJournalProbes journal, ClientProtocol active, long minimumTxId, int journalTimeoutMs)
      throws IOException {
    return sample(view, journal::probe, active, minimumTxId, journalTimeoutMs);
  }

  private interface JournalProbe {
    RpcReachability probe(int timeoutMs) throws IOException;
  }

  private static AutonomousReadIsolationController.Outcome sample(AutonomousReadView view,
      JournalProbe journal, ClientProtocol active, long minimumTxId, int journalTimeoutMs)
      throws IOException {
    if (minimumTxId < 0 || journalTimeoutMs <= 0) {
      throw new IllegalArgumentException("Probe requires nonnegative minimum and positive timeout");
    }
    AutonomousReadIsolationController controller = view.getIsolationController();
    AutonomousReadIsolationController.Round round = controller.beginRound();
    RpcReachability activeStatus;
    try {
      AutonomousReadProofReceiver.Outcome outcome = view.refresh(active, minimumTxId);
      activeStatus = outcome == AutonomousReadProofReceiver.Outcome.ACCEPTED
          ? RpcReachability.AVAILABLE : RpcReachability.UNKNOWN;
    } catch (IOException failure) {
      if (Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      activeStatus = RpcReachability.fromFailure(failure);
    }
    RpcReachability journalStatus;
    try {
      journalStatus = journal.probe(journalTimeoutMs);
    } catch (InterruptedIOException interrupted) {
      throw interrupted;
    } catch (IOException failure) {
      // An incomplete/unsupported local journal probe cannot certify quorum loss.
      journalStatus = RpcReachability.UNKNOWN;
    }
    return controller.completeRound(round, convert(activeStatus), convert(journalStatus));
  }

  private static AutonomousReadIsolationController.Reachability convert(RpcReachability status) {
    return AutonomousReadIsolationController.Reachability.valueOf(status.name());
  }
}
