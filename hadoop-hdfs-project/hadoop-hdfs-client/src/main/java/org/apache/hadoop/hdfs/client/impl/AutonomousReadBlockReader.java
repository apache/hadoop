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
package org.apache.hadoop.hdfs.client.impl;

import java.io.IOException;
import java.net.Socket;
import java.util.Map;
import javax.security.sasl.Sasl;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.BlockReader;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.net.EncryptedPeer;
import org.apache.hadoop.hdfs.net.Peer;
import org.apache.hadoop.hdfs.protocol.AutonomousReadBlock;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.datatransfer.TrustedChannelResolver;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.DataTransferSaslUtil;
import org.apache.hadoop.hdfs.protocol.datatransfer.sasl.SaslDataTransferClient;
import org.apache.hadoop.hdfs.server.datanode.CachingStrategy;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.SaslPropertiesResolver;
import org.apache.hadoop.security.UserGroupInformation;

/** Owned fresh native SASL peer for a single exact-version block operation. */
@InterfaceAudience.Private
public final class AutonomousReadBlockReader {
  private AutonomousReadBlockReader() { }

  @FunctionalInterface
  public interface Admission {
    void check() throws IOException;
  }

  public static BlockReader open(Configuration original, AutonomousReadBlock descriptor,
      int timeoutMs) throws IOException {
    return open(original, descriptor, timeoutMs, () -> { });
  }

  /** Admission is rechecked for every candidate and before starting native READ. */
  public static BlockReader open(Configuration original, AutonomousReadBlock descriptor,
      int timeoutMs, Admission admission) throws IOException {
    if (timeoutMs <= 0 || descriptor == null || descriptor.getBlock() == null) {
      throw new IOException("An autonomous block and a positive transport timeout are required");
    }
    // Validate again because LocatedBlock is a mutable native transport object.
    AutonomousReadBlock checked = new AutonomousReadBlock(descriptor.getSession(),
        descriptor.getFileId(), descriptor.getFileLength(), descriptor.getOffset(),
        descriptor.getDatacenter(), descriptor.getBlock());
    Configuration conf = new Configuration(original);
    if (!UserGroupInformation.isSecurityEnabled()
        || conf.getBoolean("dfs.encrypt.data.transfer", false)) {
      throw new IOException("Autonomous transport requires SASL; encrypted-transfer keys "
          + "are not yet supported without active");
    }
    SaslPropertiesResolver resolver = DataTransferSaslUtil.getSaslPropertiesResolver(conf);
    TrustedChannelResolver trusted = TrustedChannelResolver.getInstance(conf);
    if (resolver == null || resolver.getClass() != SaslPropertiesResolver.class
        || trusted.getClass() != TrustedChannelResolver.class) {
      throw new IOException("Autonomous transport requires standard protected SASL resolvers");
    }
    LocatedBlock block = checked.getBlock();
    IOException failure = new IOException("No autonomous block candidate could be read");
    for (DatanodeInfo dn : block.getLocations()) {
      Socket socket = null;
      Peer peer = null;
      try {
        admission.check();
        if (dn.getXferPort() < 1024) {
          throw new IOException("Autonomous transport cannot bypass SASL on privileged ports");
        }
        java.net.InetSocketAddress address = NetUtils.createSocketAddr(dn.getXferAddr());
        Map<String, String> props = resolver.getClientProperties(address.getAddress());
        String qop = props.get(Sasl.QOP);
        if (qop == null || qop.isEmpty()) {
          throw new IOException("Autonomous data transport requires protected QOP");
        }
        for (String offered : qop.split(",")) {
          if (!"auth-int".equals(offered.trim()) && !"auth-conf".equals(offered.trim())) {
            throw new IOException("Autonomous data transport cannot offer unprotected QOP");
          }
        }
        socket = NetUtils.getDefaultSocketFactory(conf).createSocket();
        NetUtils.connect(socket, address, timeoutMs);
        SaslDataTransferClient sasl = new SaslDataTransferClient(conf, resolver, trusted);
        peer = DFSUtilClient.peerFromSocketAndKey(sasl, socket, () -> null,
            block.getBlockToken(), dn, timeoutMs);
        if (!(peer instanceof EncryptedPeer)) {
          throw new IOException("Native data transport did not complete SASL");
        }
        admission.check();
        return BlockReaderRemote.newBlockReaderAtCut("autonomous-file-" + checked.getFileId(),
            block.getBlock(), block.getBlockToken(),
            checked.getOffset() - block.getStartOffset(),
            block.getBlock().getNumBytes() - (checked.getOffset() - block.getStartOffset()),
            "autonomous-read", peer, dn, new CachingStrategy(false, null), 0, conf);
      } catch (IOException unavailable) {
        failure.addSuppressed(unavailable);
        try {
          if (peer != null) {
            peer.close();
          } else if (socket != null) {
            socket.close();
          }
        } catch (IOException cleanup) {
          unavailable.addSuppressed(cleanup);
        }
      }
    }
    throw failure;
  }
}
