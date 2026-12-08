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
package org.apache.hadoop.hdfs.protocolPB;

import java.io.IOException;
import java.util.List;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.hdfs.client.BlockReportOptions;
import org.apache.hadoop.hdfs.protocol.BlockLocalPathInfo;
import org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol;
import org.apache.hadoop.hdfs.protocol.DatanodeVolumeInfo;
import org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryRequest;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncWriterAdoptionRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncWriterAdoptionResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncWriterPublicationRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncWriterPublicationResponseProto;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionCommand;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterAdoptionStatus;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncWriterPublicationCommand;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncDeliveryInspectionRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncDeliveryInspectionResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncDeliveryCommandProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncDeliveryCommandResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DeleteBlockPoolRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DeleteBlockPoolResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.EvictWritersRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.EvictWritersResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetBalancerBandwidthRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetBalancerBandwidthResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetBlockLocalPathInfoRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetBlockLocalPathInfoResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetDatanodeInfoRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetDatanodeInfoResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.GetReconfigurationStatusRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.GetReconfigurationStatusResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetReplicaVisibleLengthRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetReplicaVisibleLengthResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetVolumeReportRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetVolumeReportResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.GetVolumeReportResponseProto.Builder;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.ListReconfigurablePropertiesRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.ListReconfigurablePropertiesResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.RefreshNamenodesRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.RefreshNamenodesResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.ShutdownDatanodeRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.ShutdownDatanodeResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.StartReconfigurationRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ReconfigurationProtocolProtos.StartReconfigurationResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.TriggerBlockReportRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.TriggerBlockReportResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.DatanodeVolumeInfoProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.SubmitDiskBalancerPlanRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.SubmitDiskBalancerPlanResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.CancelPlanRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.CancelPlanResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.QueryPlanStatusRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.QueryPlanStatusResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DiskBalancerSettingRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DiskBalancerSettingResponseProto;
import org.apache.hadoop.thirdparty.protobuf.RpcController;
import org.apache.hadoop.thirdparty.protobuf.ServiceException;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncProof;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncReceiptRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncPrefixRepairRequestProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncReceiptResponseProto;
import org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos.DatacenterAsyncPrefixRepairResponseProto;
import org.apache.hadoop.hdfs.server.datanode.DiskBalancerWorkStatus;
import org.apache.hadoop.net.NetUtils;

/**
 * Implementation for protobuf service that forwards requests
 * received on {@link ClientDatanodeProtocolPB} to the
 * {@link ClientDatanodeProtocol} server implementation.
 */
@InterfaceAudience.Private
public class ClientDatanodeProtocolServerSideTranslatorPB implements
    ClientDatanodeProtocolPB {
  private final static RefreshNamenodesResponseProto REFRESH_NAMENODE_RESP =
      RefreshNamenodesResponseProto.newBuilder().build();
  private final static DeleteBlockPoolResponseProto DELETE_BLOCKPOOL_RESP =
      DeleteBlockPoolResponseProto.newBuilder().build();
  private final static ShutdownDatanodeResponseProto SHUTDOWN_DATANODE_RESP =
      ShutdownDatanodeResponseProto.newBuilder().build();
  private final static StartReconfigurationResponseProto START_RECONFIG_RESP =
      StartReconfigurationResponseProto.newBuilder().build();
  private final static TriggerBlockReportResponseProto TRIGGER_BLOCK_REPORT_RESP =
      TriggerBlockReportResponseProto.newBuilder().build();
  private final static EvictWritersResponseProto EVICT_WRITERS_RESP =
      EvictWritersResponseProto.newBuilder().build();
  
  private final ClientDatanodeProtocol impl;

  public ClientDatanodeProtocolServerSideTranslatorPB(
      ClientDatanodeProtocol impl) {
    this.impl = impl;
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncRetirementStatusResponseProto getDatacenterAsyncRetirementStatus(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncRetirementStatusRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES) {
        throw new IOException("Invalid retirement status header");
      }
      byte[] result = impl.getDatacenterAsyncRetirementStatus(request.getRequest().toByteArray());
      if (result == null || result.length == 0
          || result.length > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementStatus.MAX_RESPONSE_BYTES) {
        throw new IOException("Invalid retirement status receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncRetirementStatusResponseProto.newBuilder()
          .setResponse(ByteString.copyFrom(result)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncRetirementQuarantineResponseProto quarantineDatacenterAsyncRetirement(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncRetirementQuarantineRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES) {
        throw new IOException("Invalid retirement quarantine header");
      }
      byte[] receipt = impl.quarantineDatacenterAsyncRetirement(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement quarantine receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncRetirementQuarantineResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncRetirementCancellationResponseProto cancelDatacenterAsyncRetirement(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncRetirementCancellationRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES) {
        throw new IOException("Invalid retirement cancellation header");
      }
      byte[] receipt = impl.cancelDatacenterAsyncRetirement(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement cancellation receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncRetirementCancellationResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncRetirementReclamationResponseProto reclaimDatacenterAsyncRetirement(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncRetirementReclamationRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementCommand.MAX_REQUEST_BYTES) {
        throw new IOException("Invalid retirement reclamation header");
      }
      byte[] receipt = impl.reclaimDatacenterAsyncRetirement(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement reclamation receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncRetirementReclamationResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncBlockReleaseResponseProto purgeDatacenterAsyncBlockRelease(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncBlockReleaseRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid block release header");
      }
      byte[] receipt = impl.purgeDatacenterAsyncBlockRelease(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid block release receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncBlockReleaseResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncWriterInspectionResponseProto inspectDatacenterAsyncWriter(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncWriterInspectionRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterInspection.MAX_BYTES) {
        throw new IOException("Invalid writer inspection header");
      }
      byte[] receipt = impl.inspectDatacenterAsyncWriter(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterInspection.MAX_RESULT_BYTES) {
        throw new IOException("Invalid writer inspection receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncWriterInspectionResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }
  private byte[] writerPublicationRequest(DatacenterAsyncWriterPublicationRequestProto request)
      throws IOException {
    if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
        || request.getRequest().size() > DatacenterAsyncWriterPublicationCommand.MAX_BYTES) {
      throw new IOException("Invalid writer publication request encoding");
    }
    return request.getRequest().toByteArray();
  }

  @Override
  public DatacenterAsyncWriterPublicationResponseProto beginDatacenterAsyncWriterPublication(
      RpcController controller, DatacenterAsyncWriterPublicationRequestProto request)
      throws ServiceException {
    try {
      byte[] receipt = impl.beginDatacenterAsyncWriterPublication(
          writerPublicationRequest(request));
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer ready receipt");
      }
      return DatacenterAsyncWriterPublicationResponseProto.newBuilder()
          .setReadyReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncWriterPublicationResponseProto activateDatacenterAsyncWriterReplica(
      RpcController controller, DatacenterAsyncWriterPublicationRequestProto request)
      throws ServiceException {
    try {
      impl.activateDatacenterAsyncWriterReplica(writerPublicationRequest(request));
      return DatacenterAsyncWriterPublicationResponseProto.getDefaultInstance();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncWriterPublicationResponseProto persistDatacenterAsyncWriterResume(
      RpcController controller, DatacenterAsyncWriterPublicationRequestProto request)
      throws ServiceException {
    try {
      impl.persistDatacenterAsyncWriterResume(writerPublicationRequest(request));
      return DatacenterAsyncWriterPublicationResponseProto.getDefaultInstance();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  private byte[] writerAdoptionRequest(DatacenterAsyncWriterAdoptionRequestProto request)
      throws IOException {
    if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
        || request.getRequest().size() > DatacenterAsyncWriterAdoptionCommand.MAX_BYTES) {
      throw new IOException("Invalid writer adoption request encoding");
    }
    return request.getRequest().toByteArray();
  }

  @Override
  public DatacenterAsyncWriterAdoptionResponseProto beginDatacenterAsyncWriterAdoption(
      RpcController controller, DatacenterAsyncWriterAdoptionRequestProto request)
      throws ServiceException {
    try {
      impl.beginDatacenterAsyncWriterAdoption(writerAdoptionRequest(request));
      return DatacenterAsyncWriterAdoptionResponseProto.getDefaultInstance();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncWriterAdoptionResponseProto commitDatacenterAsyncWriterAdoption(
      RpcController controller, DatacenterAsyncWriterAdoptionRequestProto request)
      throws ServiceException {
    try {
      impl.commitDatacenterAsyncWriterAdoption(writerAdoptionRequest(request));
      return DatacenterAsyncWriterAdoptionResponseProto.getDefaultInstance();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncWriterAdoptionResponseProto getDatacenterAsyncWriterAdoptedStatus(
      RpcController controller, DatacenterAsyncWriterAdoptionRequestProto request)
      throws ServiceException {
    try {
      byte[] status = impl.getDatacenterAsyncWriterAdoptedStatus(writerAdoptionRequest(request));
      if (status == null || status.length == 0
          || status.length > DatacenterAsyncWriterAdoptionStatus.MAX_BYTES) {
        throw new IOException("Invalid writer adopted status response");
      }
      return DatacenterAsyncWriterAdoptionResponseProto.newBuilder()
          .setStatus(ByteString.copyFrom(status)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncWriterTransitionResponseProto prepareDatacenterAsyncWriterTransition(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncWriterTransitionRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterTransitionCommand.MAX_BYTES) {
        throw new IOException("Invalid writer transition prepare header");
      }
      byte[] receipt = impl.prepareDatacenterAsyncWriterTransition(
          request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer transition prepare receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncWriterTransitionResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }
  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncWriterFreezeResponseProto freezeDatacenterAsyncWriter(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncWriterFreezeRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncWriterFreeze.MAX_REQUEST_BYTES) {
        throw new IOException("Invalid writer freeze header");
      }
      byte[] receipt = impl.freezeDatacenterAsyncWriter(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid writer freeze receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncWriterFreezeResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
      .DatacenterAsyncRetirementInspectionResponseProto inspectDatacenterAsyncRetirement(
          RpcController controller,
          org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
              .DatacenterAsyncRetirementInspectionRequestProto request) throws ServiceException {
    try {
      if (!request.getUnknownFields().asMap().isEmpty() || request.getRequest().isEmpty()
          || request.getRequest().size() > org.apache.hadoop.hdfs.security.token.block
              .DatacenterAsyncRetirementInspection.MAX_BYTES) {
        throw new IOException("Invalid retirement inspection header");
      }
      byte[] receipt = impl.inspectDatacenterAsyncRetirement(request.getRequest().toByteArray());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid retirement inspection receipt");
      }
      return org.apache.hadoop.hdfs.protocol.proto.ClientDatanodeProtocolProtos
          .DatacenterAsyncRetirementInspectionResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncDeliveryInspectionResponseProto inspectDatacenterAsyncDeliveredSeal(
      RpcController controller, DatacenterAsyncDeliveryInspectionRequestProto request)
      throws ServiceException {
    try {
      int size = request.getReceiverRequest().size();
      if (!request.getUnknownFields().asMap().isEmpty() || request.getReceiverRequest().isEmpty()
          || size > DatacenterAsyncDeliveryRequest.MAX_ENCODED_BYTES) {
        throw new IOException("Invalid native existing-delivery request");
      }
      byte[] receipt = impl.inspectDatacenterAsyncDeliveredSeal(
          request.getReceiverRequest().toByteArray());
      var response = DatacenterAsyncDeliveryInspectionResponseProto.newBuilder();
      if (receipt != null) {
        if (receipt.length == 0 || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
          throw new IOException("Invalid native existing-delivery result");
        }
        response.setReceipt(ByteString.copyFrom(receipt));
      }
      return response.build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncDeliveryCommandResponseProto deliverDatacenterAsyncSealed(
      RpcController controller,
      DatacenterAsyncDeliveryCommandProto request) throws ServiceException {
    try {
      if (request.getSerializedSize() > org.apache.hadoop.hdfs.protocol.datatransfer
          .DatacenterAsyncDeliveryCommand.MAX_BYTES) {
        throw new IOException("Oversized native delivery command");
      }
      var parsed = org.apache.hadoop.hdfs.protocol.datatransfer.DatacenterAsyncDeliveryCommand
          .fromBytes(request.toByteArray());
      byte[] receipt = impl.deliverDatacenterAsyncSealed(parsed.toBytes());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid native delivery command result");
      }
      return DatacenterAsyncDeliveryCommandResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncPrefixRepairResponseProto repairDatacenterAsyncPrefix(
      RpcController controller, DatacenterAsyncPrefixRepairRequestProto request)
      throws ServiceException {
    try {
      if (request.getProtocolVersion() != 1 || request.getRepairGrant().isEmpty()
          || request.getRepairGrant().size() > DatacenterAsyncProof.MAX_BYTES
          || !request.getUnknownFields().asMap().isEmpty()
          || !request.getBlock().getUnknownFields().asMap().isEmpty()
          || !request.getBlock().getPoolIdBytes().isValidUtf8()
          || !request.getRepairIdBytes().isValidUtf8() || request.getRepairIdBytes().size() != 36) {
        throw new IOException("Unsupported async receipt request/version");
      }
      byte[] receipt = impl.repairDatacenterAsyncPrefix(
          PBHelperClient.convert(request.getBlock()),
          request.getRepairGrant().toByteArray(), request.getRequireSync(),
          request.getNotAfterMs(), request.getProtocolVersion(), request.getRepairId());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid native async receipt response");
      }
      return DatacenterAsyncPrefixRepairResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public DatacenterAsyncReceiptResponseProto requestDatacenterAsyncReceipt(
      RpcController controller, DatacenterAsyncReceiptRequestProto request)
      throws ServiceException {
    try {
      if (request.getProtocolVersion() != 1 || request.getWriteGrant().isEmpty()
          || request.getWriteGrant().size() > DatacenterAsyncProof.MAX_BYTES
          || !request.getUnknownFields().asMap().isEmpty()
          || !request.getBlock().getUnknownFields().asMap().isEmpty()
          || !request.getBlock().getPoolIdBytes().isValidUtf8()) {
        throw new IOException("Unsupported async receipt request/version");
      }
      byte[] receipt = impl.requestDatacenterAsyncReceipt(
          PBHelperClient.convert(request.getBlock()),
          request.getWriteGrant().toByteArray(), request.getRequireSync(),
          request.getNotAfterMs(), request.getProtocolVersion());
      if (receipt == null || receipt.length == 0
          || receipt.length > DatacenterAsyncProof.MAX_BYTES) {
        throw new IOException("Invalid native async receipt response");
      }
      return DatacenterAsyncReceiptResponseProto.newBuilder()
          .setReceipt(ByteString.copyFrom(receipt)).build();
    } catch (IOException failure) {
      throw new ServiceException(failure);
    }
  }

  @Override
  public GetReplicaVisibleLengthResponseProto getReplicaVisibleLength(
      RpcController unused, GetReplicaVisibleLengthRequestProto request)
      throws ServiceException {
    long len;
    try {
      len = impl.getReplicaVisibleLength(PBHelperClient.convert(request.getBlock()));
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return GetReplicaVisibleLengthResponseProto.newBuilder().setLength(len)
        .build();
  }

  @Override
  public RefreshNamenodesResponseProto refreshNamenodes(
      RpcController unused, RefreshNamenodesRequestProto request)
      throws ServiceException {
    try {
      impl.refreshNamenodes();
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return REFRESH_NAMENODE_RESP;
  }

  @Override
  public DeleteBlockPoolResponseProto deleteBlockPool(RpcController unused,
      DeleteBlockPoolRequestProto request) throws ServiceException {
    try {
      impl.deleteBlockPool(request.getBlockPool(), request.getForce());
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return DELETE_BLOCKPOOL_RESP;
  }

  @Override
  public GetBlockLocalPathInfoResponseProto getBlockLocalPathInfo(
      RpcController unused, GetBlockLocalPathInfoRequestProto request)
      throws ServiceException {
    BlockLocalPathInfo resp;
    try {
      resp = impl.getBlockLocalPathInfo(
                 PBHelperClient.convert(request.getBlock()),
                 PBHelperClient.convert(request.getToken()));
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return GetBlockLocalPathInfoResponseProto.newBuilder()
        .setBlock(PBHelperClient.convert(resp.getBlock()))
        .setLocalPath(resp.getBlockPath()).setLocalMetaPath(resp.getMetaPath())
        .build();
  }

  @Override
  public ShutdownDatanodeResponseProto shutdownDatanode(
      RpcController unused, ShutdownDatanodeRequestProto request)
      throws ServiceException {
    try {
      impl.shutdownDatanode(request.getForUpgrade());
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return SHUTDOWN_DATANODE_RESP;
  }

  @Override
  public EvictWritersResponseProto evictWriters(RpcController unused,
      EvictWritersRequestProto request) throws ServiceException {
    try {
      impl.evictWriters();
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return EVICT_WRITERS_RESP;
  }

  public GetDatanodeInfoResponseProto getDatanodeInfo(RpcController unused,
      GetDatanodeInfoRequestProto request) throws ServiceException {
    GetDatanodeInfoResponseProto res;
    try {
      res = GetDatanodeInfoResponseProto.newBuilder()
          .setLocalInfo(PBHelperClient.convert(impl.getDatanodeInfo())).build();
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return res;
  }

  @Override
  public StartReconfigurationResponseProto startReconfiguration(
      RpcController unused, StartReconfigurationRequestProto request)
      throws ServiceException {
    try {
      impl.startReconfiguration();
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return START_RECONFIG_RESP;
  }

  @Override
  public ListReconfigurablePropertiesResponseProto listReconfigurableProperties(
      RpcController controller,
      ListReconfigurablePropertiesRequestProto request)
      throws ServiceException {
    try {
      return ReconfigurationProtocolServerSideUtils
          .listReconfigurableProperties(impl.listReconfigurableProperties());
    } catch (IOException e) {
      throw new ServiceException(e);
    }
  }

  @Override
  public GetReconfigurationStatusResponseProto getReconfigurationStatus(
      RpcController unused, GetReconfigurationStatusRequestProto request)
      throws ServiceException {
    try {
      return ReconfigurationProtocolServerSideUtils
          .getReconfigurationStatus(impl.getReconfigurationStatus());
    } catch (IOException e) {
      throw new ServiceException(e);
    }
  }

  @Override
  public TriggerBlockReportResponseProto triggerBlockReport(
      RpcController unused, TriggerBlockReportRequestProto request)
          throws ServiceException {
    try {
      BlockReportOptions.Factory factory = new BlockReportOptions.Factory().
          setIncremental(request.getIncremental());
      if (request.hasNnAddress()) {
        factory.setNamenodeAddr(NetUtils.createSocketAddr(request.getNnAddress()));
      }
      impl.triggerBlockReport(factory.build());
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return TRIGGER_BLOCK_REPORT_RESP;
  }

  @Override
  public GetBalancerBandwidthResponseProto getBalancerBandwidth(
      RpcController controller, GetBalancerBandwidthRequestProto request)
      throws ServiceException {
    long bandwidth;
    try {
      bandwidth = impl.getBalancerBandwidth();
    } catch (IOException e) {
      throw new ServiceException(e);
    }
    return GetBalancerBandwidthResponseProto.newBuilder()
        .setBandwidth(bandwidth).build();
  }

  /**
   * Submit a disk balancer plan for execution.
   * @param controller  - RpcController
   * @param request   - Request
   * @return   Response
   * @throws ServiceException
   */
  @Override
  public SubmitDiskBalancerPlanResponseProto submitDiskBalancerPlan(
      RpcController controller, SubmitDiskBalancerPlanRequestProto request)
      throws ServiceException {
    try {
      impl.submitDiskBalancerPlan(request.getPlanID(),
          request.hasPlanVersion() ? request.getPlanVersion() : 1,
          request.hasPlanFile() ? request.getPlanFile() : "",
          request.getPlan(),
          request.hasIgnoreDateCheck() ? request.getIgnoreDateCheck() : false);
      SubmitDiskBalancerPlanResponseProto response =
          SubmitDiskBalancerPlanResponseProto.newBuilder()
              .build();
      return response;
    } catch(Exception e) {
      throw new ServiceException(e);
    }
  }

  /**
   * Cancel an executing plan.
   * @param controller - RpcController
   * @param request  - Request
   * @return Response.
   * @throws ServiceException
   */
  @Override
  public CancelPlanResponseProto cancelDiskBalancerPlan(
      RpcController controller, CancelPlanRequestProto request)
      throws ServiceException {
    try {
      impl.cancelDiskBalancePlan(request.getPlanID());
      return CancelPlanResponseProto.newBuilder().build();
    } catch (Exception e) {
      throw new ServiceException(e);
    }
  }

  /**
   * Gets the status of an executing Plan.
   */
  @Override
  public QueryPlanStatusResponseProto queryDiskBalancerPlan(
      RpcController controller, QueryPlanStatusRequestProto request)
      throws ServiceException {
    try {
      DiskBalancerWorkStatus result = impl.queryDiskBalancerPlan();
      return QueryPlanStatusResponseProto
          .newBuilder()
          .setResult(result.getResult().getIntResult())
          .setPlanID(result.getPlanID())
          .setPlanFile(result.getPlanFile())
          .setCurrentStatus(result.currentStateString())
          .build();
    } catch (Exception e) {
      throw new ServiceException(e);
    }
  }

  /**
   * Returns a run-time setting from diskbalancer like Bandwidth.
   */
  @Override
  public DiskBalancerSettingResponseProto getDiskBalancerSetting(
      RpcController controller, DiskBalancerSettingRequestProto request)
      throws ServiceException {
    try {
      String val = impl.getDiskBalancerSetting(request.getKey());
      return DiskBalancerSettingResponseProto.newBuilder()
          .setValue(val)
          .build();
    } catch (Exception e) {
      throw new ServiceException(e);
    }
  }

  @Override
  public GetVolumeReportResponseProto getVolumeReport(RpcController controller,
      GetVolumeReportRequestProto request) throws ServiceException {
    try {
      Builder builder = GetVolumeReportResponseProto.newBuilder();
      List<DatanodeVolumeInfo> volumeReport = impl.getVolumeReport();
      for (DatanodeVolumeInfo info : volumeReport) {
        builder.addVolumeInfo(DatanodeVolumeInfoProto.newBuilder()
            .setPath(info.getPath()).setFreeSpace(info.getFreeSpace())
            .setNumBlocks(info.getNumBlocks())
            .setReservedSpace(info.getReservedSpace())
            .setReservedSpaceForReplicas(info.getReservedSpaceForReplicas())
            .setStorageType(
                PBHelperClient.convertStorageType(info.getStorageType()))
            .setUsedSpace(info.getUsedSpace()));
      }
      return builder.build();
    } catch (Exception e) {
      throw new ServiceException(e);
    }
  }
}
