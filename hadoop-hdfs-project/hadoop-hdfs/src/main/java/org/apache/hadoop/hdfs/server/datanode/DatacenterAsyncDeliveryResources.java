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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest;
import org.apache.hadoop.util.Time;

/** Per-DN outbound delivery admission and framed-stream pacing, never storage authority. */
final class DatacenterAsyncDeliveryResources {
  static final String CONCURRENT_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_MAX_CONCURRENT_TRANSFERS;
  static final String RATE_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_BANDWIDTH_BYTES_PER_SECOND;
  static final String PAYLOAD_KEY =
      DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_MAX_PAYLOAD_BYTES_PER_TRANSFER;
  private final int maximum;
  private final String direction;
  private final long rate;
  private final long maximumPayload;
  private final Semaphore permits;
  private final Clock clock;
  private long nextFrame;
  private final AtomicLong busy = new AtomicLong();
  private final AtomicLong refused = new AtomicLong();
  private final AtomicLong admitted = new AtomicLong();
  private final AtomicLong reservedBytes = new AtomicLong();
  private final AtomicLong writtenBytes = new AtomicLong();
  private final AtomicLong payloadBytes = new AtomicLong();
  private final AtomicLong frames = new AtomicLong();
  private final AtomicLong waitNanos = new AtomicLong();
  private final AtomicLong succeeded = new AtomicLong();

  interface Clock {
    long wall();
    long nano();
    void sleep(long nanos) throws InterruptedException;
  }
  private static final Clock SYSTEM = new Clock() {
    public long wall() {
      return Time.now();
    }
    public long nano() {
      return Time.monotonicNowNanos();
    }
    public void sleep(long nanos) throws InterruptedException {
      TimeUnit.NANOSECONDS.sleep(nanos);
    }
  };

  DatacenterAsyncDeliveryResources(Configuration conf) {
    this(conf, SYSTEM);
  }
  DatacenterAsyncDeliveryResources(Configuration conf, Clock clock) {
    this(conf, clock, false);
  }

  static DatacenterAsyncDeliveryResources forIncoming(Configuration conf) {
    return new DatacenterAsyncDeliveryResources(conf, SYSTEM, true);
  }

  private DatacenterAsyncDeliveryResources(Configuration conf, Clock clock, boolean incoming) {
    direction = incoming ? "Incoming" : "Outbound";
    maximum = conf.getInt(incoming
        ? DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_CONCURRENT_TRANSFERS
        : CONCURRENT_KEY, incoming ? 64 : 2);
    rate = conf.getLong(incoming
        ? DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_BANDWIDTH_BYTES_PER_SECOND
        : RATE_KEY, 0);
    maximumPayload = conf.getLong(incoming
        ? DatacenterConfigKeys.DATANODE_ASYNC_DELIVERY_RECEIVER_MAX_PAYLOAD_BYTES_PER_TRANSFER
        : PAYLOAD_KEY, 0);
    if (maximum < 1 || maximum > 64 || rate < 0 || maximumPayload < 0) {
      throw new IllegalArgumentException(
          "Invalid outbound delivery concurrency/rate/payload limit");
    }
    this.clock = clock;
    nextFrame = clock.nano();
    permits = new Semaphore(maximum);
  }

  Scope open(long payload, long expires) throws IOException {
    if (payload <= 0 || (maximumPayload > 0 && payload > maximumPayload)) {
      refused.incrementAndGet();
      throw new IOException(direction + " delivery payload exceeds admission limit");
    }
    if (!permits.tryAcquire()) {
      busy.incrementAndGet();
      throw new IOException(direction + " delivery source capacity busy; retry later");
    }
    var scope = new Scope(payload, Math.min(expires, clock.wall() + 30000));
    try {
      scope.check();
      admitted.incrementAndGet();
      return scope;
    } catch (IOException failure) {
      scope.close();
      throw failure;
    }
  }

  final class Scope implements AutoCloseable {
    private final long payload;
    private long deadline;
    private long monotonicDeadline;
    private long preparedPayload;
    private long completedPayload;
    private boolean closed;
    private boolean complete;
    private Scope(long payload, long expires) {
      this.payload = payload;
      deadline = expires;
      monotonicDeadline = clock.nano() + TimeUnit.MILLISECONDS.toNanos(
          Math.max(0, expires - clock.wall()));
    }
    void restrictDeadline(long expires) throws IOException {
      deadline = Math.min(deadline, expires);
      monotonicDeadline = Math.min(monotonicDeadline, clock.nano() + TimeUnit.MILLISECONDS
          .toNanos(Math.max(0, deadline - clock.wall())));
      check();
    }
    void check() throws IOException {
      if (closed || Thread.currentThread().isInterrupted() || clock.wall() >= deadline
          || clock.nano() >= monotonicDeadline) {
        refused.incrementAndGet();
        throw new InterruptedIOException(direction + " delivery expired, interrupted or closed");
      }
    }
    void beforeChunk(int bytes, int sums) throws IOException {
      check();
      if (bytes <= 0 || bytes > DatacenterAsyncDeliveryRequest.MAX_CHUNK_BYTES || sums < 0
          || sums > DatacenterAsyncDeliveryRequest.MAX_CHUNK_BYTES * 4
          || bytes > payload - preparedPayload) {
        throw new IOException(direction + " frame exceeds declared bounded payload");
      }
      long wire = 16L + bytes + sums;
      preparedPayload += bytes;
      if (rate == 0) {
        reservedBytes.addAndGet(wire);
        return;
      }
      long finish;
      synchronized (DatacenterAsyncDeliveryResources.this) {
        long now = clock.nano();
        long duration = (wire * 1000000000L - 1) / rate + 1;
        finish = Math.max(now, nextFrame) + duration;
        long remaining = Math.min(monotonicDeadline - now,
            TimeUnit.MILLISECONDS.toNanos(Math.max(0, deadline - clock.wall())));
        if (finish - now >= remaining) {
          refused.incrementAndGet();
          throw new IOException(direction + " bandwidth cannot meet verified proof deadline");
        }
        nextFrame = finish;
        reservedBytes.addAndGet(wire);
      }
      while (clock.nano() < finish) {
        check();
        long pause = Math.min(TimeUnit.MILLISECONDS.toNanos(50), finish - clock.nano());
        if (pause <= 0) {
          break;
        }
        long before = clock.nano();
        try {
          clock.sleep(pause);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException(direction + " delivery throttle interrupted");
        } finally {
          waitNanos.addAndGet(Math.max(0, clock.nano() - before));
        }
      }
      check();
    }
    void chunkWritten(int bytes, int sums) throws IOException {
      if (closed || bytes <= 0 || bytes > preparedPayload - completedPayload) {
        throw new IOException(direction + " chunk completion has no matching admission");
      }
      completedPayload += bytes;
      payloadBytes.addAndGet(bytes);
      writtenBytes.addAndGet(16L + bytes + sums);
      frames.incrementAndGet();
    }
    void succeeded() throws IOException {
      check();
      if (complete) {
        throw new IOException(direction + " transfer result already counted");
      }
      complete = true;
      succeeded.incrementAndGet(); // Receipt returned, not an NN committed durability credit.
    }
    @Override
    public synchronized void close() {
      if (!closed) {
        closed = true;
        permits.release();
      }
    }
  }

  Map<String, Object> status() {
    var result = new LinkedHashMap<String, Object>();
    result.put("activeTransfers", maximum - permits.availablePermits());
    result.put("maxConcurrentTransfers", maximum);
    result.put("bandwidthBytesPerSecond", rate);
    result.put("maxPayloadBytesPerTransfer", maximumPayload);
    result.put("admittedTransfers", admitted.get());
    result.put("busyRejected", busy.get());
    result.put("limitOrDeadlineRejected", refused.get());
    result.put("reservedFrameBytes", reservedBytes.get());
    result.put("completedFrameBytes", writtenBytes.get());
    result.put("completedPayloadBytes", payloadBytes.get());
    result.put("completedFrames", frames.get());
    result.put("throttleWaitNanos", waitNanos.get());
    result.put("returnedReceipts", succeeded.get());
    return result;
  }
}
