/*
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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocolPB.DatanodeProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/** A selective client-side notification-loss fault; never included in runtime code. */
public final class DeletionReportLossTestUtil implements AutoCloseable {
  private final List<Route> routes = new ArrayList<>();
  private final java.util.concurrent.atomic.AtomicBoolean suppressFullReports;

  private static final class Route {
    private final BPServiceActor actor;
    private final DatanodeProtocolClientSideTranslatorPB original;
    private final DatanodeProtocolClientSideTranslatorPB filtered;
    private final AtomicInteger dropped = new AtomicInteger();
    private final AtomicInteger suppressedFull = new AtomicInteger();
    private final AtomicInteger forwardedFull = new AtomicInteger();

    private Route(BPServiceActor actor) {
      this.actor = actor;
      original = actor.bpNamenode;
      filtered = spy(original);
    }
  }

  public DeletionReportLossTestUtil(DataNode dn, ExtendedBlock old) throws Exception {
    this(dn, old, false);
  }

  public DeletionReportLossTestUtil(DataNode dn, ExtendedBlock old, boolean suppressReports)
      throws Exception {
    suppressFullReports = new java.util.concurrent.atomic.AtomicBoolean(suppressReports);
    try {
      for (BPOfferService bpos : dn.getAllBpOs()) {
        if (!bpos.getBlockPoolId().equals(old.getBlockPoolId())) {
          continue;
        }
        for (BPServiceActor actor : bpos.getBPServiceActors()) {
          if (actor.bpNamenode == null) {
            continue;
          }
          Route route = new Route(actor);
          doAnswer(call -> {
            DatanodeRegistration registration = call.getArgument(0);
            String pool = call.getArgument(1);
            StorageReceivedDeletedBlocks[] reports = call.getArgument(2);
            List<StorageReceivedDeletedBlocks> retained = new ArrayList<>();
            for (StorageReceivedDeletedBlocks storage : reports) {
              List<ReceivedDeletedBlockInfo> entries = new ArrayList<>();
              for (ReceivedDeletedBlockInfo info : storage.getBlocks()) {
                if (pool.equals(old.getBlockPoolId())
                    && info.getStatus() == ReceivedDeletedBlockInfo.BlockStatus.DELETED_BLOCK
                    && info.getBlock().getBlockId() == old.getBlockId()
                    && info.getBlock().getGenerationStamp() == old.getGenerationStamp()) {
                  route.dropped.incrementAndGet();
                } else {
                  entries.add(info);
                }
              }
              if (!entries.isEmpty()) {
                retained.add(new StorageReceivedDeletedBlocks(storage.getStorage(),
                    entries.toArray(new ReceivedDeletedBlockInfo[0])));
              }
            }
            if (!retained.isEmpty()) {
              route.original.blockReceivedAndDeleted(registration, pool,
                  retained.toArray(new StorageReceivedDeletedBlocks[0]));
            }
            return null;
          }).when(route.filtered).blockReceivedAndDeleted(any(DatanodeRegistration.class),
              anyString(), any(StorageReceivedDeletedBlocks[].class));
          doAnswer(call -> {
            if (suppressFullReports.get()) {
              route.suppressedFull.incrementAndGet();
              return null;
            }
            org.apache.hadoop.hdfs.server.protocol.DatanodeCommand result =
                route.original.blockReport(
                call.getArgument(0), call.getArgument(1), call.getArgument(2), call.getArgument(3));
            route.forwardedFull.incrementAndGet();
            return result;
          }).when(route.filtered).blockReport(any(DatanodeRegistration.class), anyString(),
              any(org.apache.hadoop.hdfs.server.protocol.StorageBlockReport[].class),
              any(org.apache.hadoop.hdfs.server.protocol.BlockReportContext.class));
          routes.add(route);
          actor.bpNamenode = route.filtered;
        }
      }
    } catch (Exception | Error failure) {
      close();
      throw failure;
    }
  }

  /** Fails if reconnect replaced the fault, rather than silently weakening the proof. */
  public int droppedAt(InetSocketAddress address) {
    Route route = routes.stream().filter(r -> r.actor.nnAddr.equals(address))
        .findFirst().orElseThrow();
    if (route.actor.bpNamenode != route.filtered) {
      throw new AssertionError("Deletion-report fault replaced on " + address);
    }
    return route.dropped.get();
  }

  public int suppressedFullAt(InetSocketAddress address) {
    droppedAt(address); // Also verify that reconnect has not replaced the fault.
    return routes.stream().filter(r -> r.actor.nnAddr.equals(address))
        .findFirst().orElseThrow().suppressedFull.get();
  }

  public int forwardedFullAt(InetSocketAddress address) {
    droppedAt(address);
    return routes.stream().filter(r -> r.actor.nnAddr.equals(address))
        .findFirst().orElseThrow().forwardedFull.get();
  }

  /** Only changes test RPC filtering; does not notify or reschedule the DN. */
  public void allowFullReports() {
    suppressFullReports.set(false);
  }

  @Override
  public void close() {
    for (Route route : routes) {
      if (route.actor.bpNamenode == route.filtered) {
        route.actor.bpNamenode = route.original;
      }
    }
  }
}
