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
package org.apache.hadoop.hdfs.server.datanode;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest;
import org.apache.hadoop.hdfs.protocol.datatransfer.Sender;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.util.Time;

/** Copy an exact seal or confirmed prefix under a native pin and counted current epoch. */
final class DatacenterAsyncDeliverySender {
  private DatacenterAsyncDeliverySender() { }

  @FunctionalInterface
  interface PrefixCapture {
    org.apache.hadoop.hdfs.server.datanode.fsdataset.FinalizedReplicaRead capture(
        org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent source,
        byte[] grant, org.apache.hadoop.hdfs.protocol.ExtendedBlock block, byte[] expected,
        long deadline) throws IOException;
  }

  static final class Cancellation implements java.io.Closeable {
    private final AtomicReference<Socket> connection = new AtomicReference<>();
    private volatile Thread worker;
    private volatile boolean cancelled;
    synchronized void start() throws IOException {
      if (cancelled) {
        throw new IOException("Native source delivery was cancelled before start");
      }
      worker = Thread.currentThread();
    }
    synchronized void attach(Socket socket) throws IOException {
      connection.set(socket);
      if (cancelled) {
        socket.close();
        throw new IOException("Native source delivery cancelled before connect");
      }
    }
    synchronized void clear() {
      connection.set(null);
    }
    synchronized void finish() {
      worker = null; // A late timeout must never interrupt a pooled thread's next job.
      connection.set(null);
    }
    @Override
    public synchronized void close() throws IOException {
      cancelled = true;
      var thread = worker;
      if (thread != null) {
        thread.interrupt();
      }
      var socket = connection.get();
      if (socket != null) {
        socket.close();
      }
    }
  }

  static byte[] send(DataNode dn, DatacenterAsyncEpochGuard guard, String boot,
      DatacenterAsyncDeliveryCommand command, Cancellation cancellation, PrefixCapture capture)
      throws IOException {
    cancellation.start();
    try (var resources = dn.getDatacenterAsyncDeliveryResourceManager().open(
        command.getReceiver().getIntent().getCapacity().getNumBytes(), command.getDeadline())) {
      byte[] receipt = sendAdmitted(dn, guard, boot, command, cancellation, capture, resources);
      resources.succeeded();
      return receipt;
    } finally {
      cancellation.finish();
    }
  }

  private static byte[] sendAdmitted(DataNode dn, DatacenterAsyncEpochGuard guard, String boot,
      DatacenterAsyncDeliveryCommand command, Cancellation cancellation, PrefixCapture capture,
      DatacenterAsyncDeliveryResources.Scope resources) throws IOException {
    var source = command.getSource();
    String pool = source.getCapacity().getBlockPoolId();
    var request = command.getReceiver();
    var block = request.getIntent().getCapacity();
    if (!dn.isDatacenterAsyncStorageActivated(pool)) {
      throw new IOException("Source pool is not activated");
    }
    var keys = dn.getBlockPoolTokenSecretManager();
    boolean imported = DatacenterAsyncProof.fromBytes(command.getSourceGrant()).getClaims()
        .getPurpose() == DatacenterAsyncProof.Purpose.IMPORTED_SEALED_SOURCE_GRANT;
    var grant = keys.verifyDatacenterAsyncProof(pool, command.getSourceGrant(), imported
        ? DatacenterAsyncProof.Purpose.IMPORTED_SEALED_SOURCE_GRANT
            : DatacenterAsyncProof.Purpose.BOUND_SOURCE_INSPECTION_GRANT);
    boolean prefix = DatacenterAsyncProof.fromBytes(request.getGrant()).getClaims().getPurpose()
        == DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT;
    var destination = keys.verifyDatacenterAsyncProof(pool, request.getGrant(), prefix
        ? DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_GRANT
            : DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_GRANT);
    var dispatch = keys.verifyDatacenterAsyncProof(pool, command.getDispatchGrant(),
        prefix ? DatacenterAsyncProof.Purpose.PREFIX_DELIVERY_DISPATCH_GRANT
            : DatacenterAsyncProof.Purpose.SEALED_DELIVERY_DISPATCH_GRANT);
    if (!MessageDigest.isEqual(command.dispatchDigest(), dispatch.getClaims().getContentDigest())
        || !MessageDigest.isEqual(command.dispatchDigest(),
            dispatch.getClaims().getAuthorityDigest())
        || dispatch.getClaims().getBlock().getNumBytes() != block.getNumBytes()) {
      throw new IOException("Native dispatch command/address changed after NN authorization");
    }
    grant.requirePipelineIntent(source);
    destination.requirePipelineIntent(request.getIntent());
    var member = source.getMembers().stream().filter(m -> m.getDatanodeUuid()
        .equals(dn.getDatanodeUuid())).findFirst().orElseThrow(() ->
            new IOException("Source command does not name this native DN"));
    if (imported && (prefix || !member.getBootId().equals(boot))) {
      throw new IOException("Imported sender grant names another boot or a growing copy");
    }
    grant.requireScope(source.getFileId(), block, destination.getClaims().getEpoch(),
        source.getStreamId(), source.getContractDigest(), new DatacenterAsyncProof.Target(
            member.getDatanodeUuid(), member.getStorageId()), false);
    dispatch.requireScope(source.getFileId(), block, grant.getClaims().getEpoch(),
        source.getStreamId(), source.getContractDigest(), new DatacenterAsyncProof.Target(
            member.getDatanodeUuid(), member.getStorageId()), false);
    guard.requireOwner(pool, dn.getDatanodeUuid());
    long deadline = Math.min(command.getDeadline(), Math.min(Time.now() + 30000,
        Math.min(grant.getExpiresAt(),
            Math.min(destination.getExpiresAt(), dispatch.getExpiresAt()))));
    resources.restrictDeadline(deadline);
    try (var lease = guard.acquireMutation(grant.getClaims().getEpoch(), cancellation::close);
        var pin = prefix ? capture.capture(source, command.getSourceGrant(), block,
            destination.getClaims().getContentDigest(), deadline)
                : dn.getFSDataset().pinFinalizedReplicaRead(block, deadline)) {
      lease.check();
      var replica = pin.getReplica();
      var store = dn.openDatacenterAsyncReplicaStateStore(pool, replica.getVolume());
      if (store == null || !member.getStorageId().equals(replica.getStorageUuid())) {
        throw new IOException("Pinned source has no exact activated native storage");
      }
      // The captured prefix was already checked against the running writer and its
      // retained checkpoint under native IO ownership, before staging the pinned copy.
      if (!prefix) {
        var state = store.read(block.getBlockId());
        if (imported) {
          state.requireImportedSourceInspection(grant);
        } else {
          state.requireSourceInspection(grant);
        }
        if (!state.isFinalized() || state.getBlock().getNumBytes() != block.getNumBytes()
            || state.getBlock().getGenerationStamp() != block.getGenerationStamp()
            || !MessageDigest.isEqual(state.getVisibleHash(),
                destination.getClaims().getContentDigest())
            || !Arrays.equals(state.getChecksum().getHeader(), source.getChecksum().getHeader())) {
          throw new IOException("Source is not the exact confirmed sealed native version");
        }
      }
      var address = NetUtils.createSocketAddr(command.getTarget().getXferAddr());
      try (var socket = new Socket()) {
        cancellation.attach(socket);
        check(lease, deadline);
        int timeout = (int) Math.max(1, Math.min(30000, deadline - Time.now()));
        NetUtils.connect(socket, address, timeout);
        socket.setSoTimeout(timeout);
        var service = dn.getBPOfferService(pool);
        var pair = dn.getSaslClient().socketSend(socket, NetUtils.getOutputStream(socket, timeout),
            NetUtils.getInputStream(socket), dn.getDataEncryptionKeyFactoryForBlock(block),
            request.getToken(), service.bpRegistration);
        try (var input = new DataInputStream(pair.in);
            var output = new DataOutputStream(pair.out);
            var data = new DataInputStream(replica.getDataInputStream(0))) {
          check(lease, deadline);
          new Sender(output).stageDatacenterAsyncDelivery(request);
          int response = input.readUnsignedByte();
          byte[] receipt;
          if (response == 3) {
            receipt = DatacenterAsyncDeliveryRequest.readPublishedReceiptBody(input);
          } else if (response == 1) {
            int chunk = source.getChecksum().getBytesPerChecksum();
            int capacity = Math.max(chunk, (65536 / chunk) * chunk);
            long sent = 0;
            while (sent < block.getNumBytes()) {
              check(lease, deadline);
              int count = (int) Math.min(capacity, block.getNumBytes() - sent);
              byte[] bytes = new byte[count];
              data.readFully(bytes);
              byte[] sums = new byte[((count - 1) / chunk + 1) * 4];
              source.getChecksum().calculateChunkedSums(bytes, 0, count, sums, 0);
              resources.beforeChunk(count, sums.length);
              // Epoch/lease may have changed while bandwidth admission waited.
              check(lease, deadline);
              DatacenterAsyncDeliveryRequest.writeChunk(output, sent, bytes, sums);
              resources.chunkWritten(count, sums.length);
              sent += count;
            }
            check(lease, deadline);
            output.writeInt(0);
            output.flush();
            receipt = DatacenterAsyncDeliveryRequest.readPublishedReceipt(input);
          } else {
            throw new IOException("Native delivery receiver refused admission");
          }
          var verified = keys.verifyDatacenterAsyncProof(pool, receipt,
              prefix ? DatacenterAsyncProof.Purpose.DELIVERY_PREFIX_RECEIPT
                  : DatacenterAsyncProof.Purpose.DELIVERY_FINALIZED_RECEIPT);
          verified.requirePipelineIntent(request.getIntent());
          if (!MessageDigest.isEqual(verified.getClaims().getContentDigest(),
              destination.getClaims().getContentDigest())) {
            throw new IOException("Native receiver changed source content");
          }
          check(lease, deadline);
          return receipt; // NN still checks current observation and commits QJM credit.
        }
      } finally {
        cancellation.clear();
      }
    }
  }

  private static void check(DatacenterAsyncEpochGuard.Lease lease, long deadline)
      throws IOException {
    lease.check();
    if (Thread.currentThread().isInterrupted() || Time.now() >= deadline) {
      throw new IOException("Native sealed delivery expired or was cancelled");
    }
  }
}
