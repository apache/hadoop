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

import org.apache.hadoop.hdfs.client.DatacenterConfigKeys;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSUtil;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.server.protocol.BlockMovementConstraint;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.net.Node;
import org.apache.hadoop.net.NodeBase;

/**
 * Explicit opt-in geographic placement for ordinary replicated-block pipelines.
 * Does not implement asynchronous ACKs or asynchronous remote block delivery.
 */
@InterfaceAudience.Private
public class BlockPlacementPolicyDatacenter extends BlockPlacementPolicyDefault {
  public static final String ENABLED_KEY = DatacenterConfigKeys.BLOCK_PLACEMENT_ENABLED;
  public static final String RACK_MAP_KEY = DatacenterConfigKeys.BLOCK_PLACEMENT_RACK_MAP;
  public static final String REMOTE_SITES_KEY =
      DatacenterConfigKeys.BLOCK_PLACEMENT_REMOTE_DATACENTERS;
  public static final String LOCAL_MINIMUM_KEY =
      DatacenterConfigKeys.BLOCK_PLACEMENT_LOCAL_MINIMUM;

  public static final String RECORD_FILE_PROFILE_KEY =
      DatacenterConfigKeys.BLOCK_PLACEMENT_RECORD_FILE_PROFILE_ENABLED;

  private static final int MAX_BOUND_PROFILES = 128;
  private final Map<DatacenterFilePolicy, BlockPlacementPolicyDatacenter> boundProfiles =
      new LinkedHashMap<>(16, 0.75f, true);
  private Configuration nativeConfiguration;
  private FSClusterStats nativeStats;
  private String nameserviceSuffix;
  private boolean filePolicyBound;
  private BlockPlacementPolicyDatacenter nativeOwner;
  private boolean enabled;
  private boolean recordFileProfile;
  private String primary;
  private int localMinimum;
  private List<String> remotes;
  private Map<String, String> rackMap;

  @Override
  public void initialize(Configuration conf, FSClusterStats stats, NetworkTopology topology,
      Host2NodesMap hosts) {
    super.initialize(conf, stats, topology, hosts);
    String ns = DFSUtil.getNamenodeNameServiceId(conf);
    String suffix = ns == null ? "" : "." + ns;
    nameserviceSuffix = suffix;
    nativeConfiguration = new Configuration(conf);
    nativeStats = stats;
    boundProfiles.clear();
    enabled = conf.getBoolean(ENABLED_KEY + suffix, conf.getBoolean(ENABLED_KEY, false));
    recordFileProfile = conf.getBoolean(RECORD_FILE_PROFILE_KEY + suffix,
        conf.getBoolean(RECORD_FILE_PROFILE_KEY, false));
    if (recordFileProfile && !enabled) {
      throw new IllegalArgumentException(
          RECORD_FILE_PROFILE_KEY + " requires datacenter placement");
    }
    if (!enabled) {
      return;
    }
    if (topology.isNodeGroupAware()) {
      throw new IllegalArgumentException("Datacenter policy does not support node-group topology");
    }
    if (getClass().getName().equals(conf.get(DFSConfigKeys.DFS_BLOCK_PLACEMENT_EC_CLASSNAME_KEY))) {
      throw new IllegalArgumentException("Datacenter policy does not support EC placement");
    }
    primary = conf.getTrimmed(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY + suffix,
        conf.getTrimmed(DFSConfigKeys.DFS_HA_PRIMARY_DATACENTER_KEY, ""));
    localMinimum = conf.getInt(LOCAL_MINIMUM_KEY + suffix,
        conf.getInt(LOCAL_MINIMUM_KEY, 1));
    remotes = new ArrayList<>(conf.getTrimmedStringCollection(
        conf.get(REMOTE_SITES_KEY + suffix) == null
            ? REMOTE_SITES_KEY : REMOTE_SITES_KEY + suffix));
    if (remotes.isEmpty()) {
      throw new IllegalArgumentException("Missing " + REMOTE_SITES_KEY);
    }
    rackMap = new HashMap<>();
    String mappingKey = conf.get(RACK_MAP_KEY + suffix) == null
        ? RACK_MAP_KEY : RACK_MAP_KEY + suffix;
    for (String mapping : conf.getTrimmedStringCollection(mappingKey)) {
      int separator = mapping.indexOf('=');
      if (separator <= 0 || separator == mapping.length() - 1) {
        throw new IllegalArgumentException("Expected /rack=datacenter in " + mappingKey);
      }
      String rawRack = mapping.substring(0, separator).trim();
      if (!rawRack.startsWith("/")) {
        throw new IllegalArgumentException("Rack must be absolute: " + rawRack);
      }
      String rack = NodeBase.normalize(rawRack);
      String dc = mapping.substring(separator + 1).trim();
      String previous = rackMap.putIfAbsent(rack, dc);
      if (previous != null && !previous.equals(dc)) {
        throw new IllegalArgumentException("Conflicting datacenters for " + rack);
      }
    }
    // Validate topology independently of any particular file's target RF.
    requirements(Short.MAX_VALUE);
    remotes = Collections.unmodifiableList(remotes);
    rackMap = Collections.unmodifiableMap(rackMap);
  }

  @Override
  public synchronized BlockPlacementPolicy forFilePolicy(DatacenterFilePolicy profile)
      throws IOException {
    if (profile == null) {
      return this;
    }
    if (!enabled) {
      throw new IOException("Datacenter placement is disabled for a recorded file profile");
    }
    BlockPlacementPolicyDatacenter bound = boundProfiles.get(profile);
    if (bound == null) {
      Configuration c = new Configuration(nativeConfiguration);
      c.setBoolean(RECORD_FILE_PROFILE_KEY, false);
      c.setBoolean(RECORD_FILE_PROFILE_KEY + nameserviceSuffix, false);
      bound = new BlockPlacementPolicyDatacenter();
      try {
        bound.initialize(c, nativeStats, clusterMap, host2datanodeMap);
        bound.primary = profile.getPrimaryDatacenter();
        bound.localMinimum = profile.getLocalMinimum();
        bound.remotes = profile.getRemoteDatacenters();
        bound.filePolicyBound = true;
        bound.nativeOwner = this;
        bound.requirements(Short.MAX_VALUE); // Current physical map must cover the saved sites.
      } catch (IllegalArgumentException incompatible) {
        throw new IOException("Current topology cannot enforce the recorded file profile",
            incompatible);
      }
      if (boundProfiles.size() >= MAX_BOUND_PROFILES) {
        boundProfiles.remove(boundProfiles.keySet().iterator().next());
      }
      boundProfiles.put(profile, bound);
    }
    return bound;
  }

  @Override
  public int getMinBlocksForWrite() {
    return nativeOwner == null ? super.getMinBlocksForWrite() : nativeOwner.getMinBlocksForWrite();
  }

  @Override
  public boolean getExcludeSlowNodesEnabled() {
    return nativeOwner == null ? super.getExcludeSlowNodesEnabled()
        : nativeOwner.getExcludeSlowNodesEnabled();
  }

  /** Capture a descriptor only; the asynchronous write path is not enabled. */
  public DatacenterFilePolicy getNewFileProfile(int replication) throws IOException {
    if (!recordFileProfile) {
      return null;
    }
    try {
      requirements(replication);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid replication for recorded datacenter file profile", invalid);
    }
    return DatacenterFilePolicy.synchronous(primary, localMinimum, remotes);
  }

  /** Finite admission ceilings; existing debt is restored conservatively, never forgotten. */
  public DatacenterAsyncBacklog.Limits getAsyncAdmissionLimits() throws IOException {
    if (!enabled || !nativeConfiguration.getBoolean(DatacenterAsyncContract.ENABLED_KEY, false)) {
      throw new IOException("Native async allocation is disabled");
    }
    long bytes = nativeConfiguration.getLong(DatacenterAsyncContract.BACKLOG_BYTES_KEY, 1L << 30);
    long blocks = nativeConfiguration.getLong(DatacenterAsyncContract.BACKLOG_BLOCKS_KEY, 8192);
    java.util.Map<String, Long> sites = new java.util.HashMap<>();
    for (String dc : rackMap.values()) {
      sites.put(dc, bytes);
    }
    try {
      return new DatacenterAsyncBacklog.Limits(bytes, blocks, sites);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid finite async backlog limits", invalid);
    }
  }

  /** Explicit opt-in for a born-v2 file; ordinary create never calls this method. */
  public DatacenterAsyncContract getNewAsyncFileContract(int replication) throws IOException {
    if (!enabled || !recordFileProfile
        || !nativeConfiguration.getBoolean(DatacenterAsyncContract.ENABLED_KEY, false)) {
      throw new IOException("Native async file creation is disabled");
    }
    getAsyncAdmissionLimits();
    DatacenterFilePolicy placement = getNewFileProfile(replication);
    DatacenterAsyncContract contract = DatacenterAsyncContract.create(placement,
        nativeConfiguration.getInt(DatacenterAsyncContract.LOCAL_RACK_MINIMUM_KEY, localMinimum),
        DatacenterAsyncContract.Strategy.CONFIRMED_PREFIX, 0, 0,
        nativeConfiguration.getBoolean(DatacenterAsyncContract.HFLUSH_SYNC_KEY, false));
    contract.validateReplication(replication, nativeConfiguration.getInt(
        DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_KEY,
        DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_DEFAULT));
    contract.validateTopology(replication, rackMap);
    return contract;
  }

  public void validateAsyncAdmissionContract(DatacenterAsyncContract contract, int replication)
      throws IOException {
    if (contract == null) {
      throw new IOException("Missing native async contract");
    }
    contract.validateReplication(replication, nativeConfiguration.getInt(
        DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_KEY,
        DFSConfigKeys.DFS_NAMENODE_REPLICATION_MIN_DEFAULT));
    contract.validateTopology(replication, rackMap);
  }

  /**
   * Internal fresh async allocation planner; does not issue write authority.
   * Admission/receipts/fencing must be connected before any RPC can use this.
   * Caller holds the native topology/namespace lock for this selection.
   */
  // Same native placement arguments, plus immutable contract and server readiness gate.
  @SuppressWarnings("checkstyle:ParameterNumber")
  public DatanodeStorageInfo[] chooseAsyncLocalTargets(DatacenterAsyncContract contract,
      int replication, String src, Node writer, Set<Node> excluded, long blocksize,
      BlockStoragePolicy storagePolicy, EnumSet<AddBlockFlag> flags,
      java.util.function.Predicate<DatanodeDescriptor> ready) throws IOException {
    return asyncLocalPlacement(contract, replication).select(src, writer, excluded, blocksize,
        storagePolicy, flags, ready, Collections.emptyList());
  }

  /**
   * Fill vacant positions around surviving storage in its original order.
   * The caller separately authenticates the survivors' common confirmed prefix.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  public DatanodeStorageInfo[] chooseAsyncReplacementTargets(DatacenterAsyncContract contract,
      int replication, String src, List<DatanodeStorageInfo> retained, Set<Node> excluded,
      long blocksize, BlockStoragePolicy storagePolicy,
      java.util.function.Predicate<DatanodeDescriptor> ready) throws IOException {
    return asyncLocalPlacement(contract, replication).replace(src, retained, excluded, blocksize,
        storagePolicy, ready);
  }

  private DatacenterAsyncPipelinePlacement asyncLocalPlacement(DatacenterAsyncContract contract,
      int replication) throws IOException {
    if (!enabled) {
      throw new IOException("Async local allocation requires explicit datacenter placement");
    }
    validateAsyncAdmissionContract(contract, replication);
    DatacenterAsyncPipelinePlacement local =
        new DatacenterAsyncPipelinePlacement(contract, rackMap);
    local.initialize(nativeConfiguration, nativeStats, clusterMap, host2datanodeMap);
    local.setMinBlocksForWrite(getMinBlocksForWrite());
    return local;
  }

  /** Validate server-observed placement;unsigned intent labels alone are insufficient. */
  public void validateAsyncIntentStorage(DatacenterAsyncContract contract,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member member,
      DatanodeStorageInfo storage) throws IOException {
    if (!enabled || storage == null || storage.getState() != DatanodeStorage.State.NORMAL
        || storage.getStorageType() == StorageType.PROVIDED
        || storage.getStorageType().isTransient()
        || !member.getStorageId().equals(storage.getStorageID())) {
      throw new IOException("No eligible native storage for async intent");
    }
    DatanodeDescriptor dn = storage.getDatanodeDescriptor();
    if (!dn.isAlive() || !dn.isInService()
        || !member.getDatanodeUuid().equals(dn.getDatanodeUuid())
        || !member.getRack().equals(NodeBase.normalize(dn.getNetworkLocation()))
        || !contract.getPrimaryDatacenter().equals(datacenter(dn))
        || !member.getDatacenter().equals(datacenter(dn))) {
      throw new IOException("Async intent placement differs from native live topology");
    }
  }

  public org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      asyncDeliveryTarget(DatacenterAsyncContract contract, DatanodeStorageInfo storage,
      String boot) throws IOException {
    var target = asyncCopyTarget(contract, storage, boot);
    if (!contract.getRemoteDatacenters().contains(target.getDatacenter())) {
      throw new IOException("Delivery target is not a configured remote site");
    }
    return target;
  }

  /** Read-only sealed repair may also target a new DataNode in the primary site. */
  public org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member
      asyncCopyTarget(DatacenterAsyncContract contract, DatanodeStorageInfo storage,
      String boot) throws IOException {
    if (!enabled || storage == null || storage.getState() != DatanodeStorage.State.NORMAL
        || storage.getStorageType() == StorageType.PROVIDED
        || storage.getStorageType().isTransient()) {
      throw new IOException("No eligible native delivery storage");
    }
    var dn = storage.getDatanodeDescriptor();
    String site = datacenter(dn);
    if (!dn.isAlive() || !dn.isInService()
        || (!contract.getPrimaryDatacenter().equals(site)
            && !contract.getRemoteDatacenters().contains(site))) {
      throw new IOException("Copy target is not an eligible configured site");
    }
    return new org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent.Member(
        dn.getDatanodeUuid(), storage.getStorageID(), boot, dn.getNetworkLocation(), site);
  }

  private DatacenterReplicaRequirements requirements(int rf) {
    return new DatacenterReplicaRequirements(primary, rf, localMinimum, remotes, rackMap);
  }

  /** Placement view only: never reinterpret an async inode as a legacy write contract. */
  public BlockPlacementStatus verifyAsyncBlockPlacement(DatacenterAsyncContract contract,
      DatanodeInfo[] eligible, int replication) throws IOException {
    if (!enabled || contract == null) {
      throw new IOException("Async placement requires its enabled recorded contract");
    }
    try {
      return new DatacenterReplicaRequirements(contract.getPrimaryDatacenter(), replication,
          contract.getLocalMinimum(), contract.getLocalRackMinimum(),
          contract.getRemoteDatacenters(), rackMap).verify(eligible);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Current topology cannot enforce async placement", invalid);
    }
  }

  /** Placement check only; never grants permission to invalidate a protected replica. */
  public boolean canRemoveAsyncReplica(DatacenterAsyncContract contract, DatanodeInfo[] eligible,
      int replication, String targetUuid) throws IOException {
    if (!enabled || contract == null) {
      throw new IOException("Async removal planning requires its enabled recorded contract");
    }
    boolean present = java.util.Arrays.stream(eligible)
        .anyMatch(n -> n != null && targetUuid != null && targetUuid.equals(n.getDatanodeUuid()));
    if (!present) {
      return false;
    }
    try {
      return new DatacenterReplicaRequirements(contract.getPrimaryDatacenter(), replication,
          contract.getLocalMinimum(), contract.getLocalRackMinimum(),
          contract.getRemoteDatacenters(), rackMap).canRemove(eligible, targetUuid);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Current topology cannot enforce async removal placement", invalid);
    }
  }

  private String datacenter(DatanodeInfo node) {
    return rackMap.get(NodeBase.normalize(node.getNetworkLocation()));
  }

  /** Current topology only; the caller must validate the reported block/storage first. */
  public DatacenterAsyncBlockRecord.Location asyncReplicaLocation(DatanodeStorageInfo storage)
      throws IOException {
    if (!enabled || storage == null) {
      return null;
    }
    var dn = storage.getDatanodeDescriptor();
    String site = datacenter(dn);
    return site == null ? null : new DatacenterAsyncBlockRecord.Location(site,
        dn.getNetworkLocation());
  }

  private DatanodeInfo[] nodes(Collection<DatanodeStorageInfo> storages) {
    return storages.stream().map(DatanodeStorageInfo::getDatanodeDescriptor)
        .toArray(DatanodeInfo[]::new);
  }

  private Map<String, Integer> counts(List<DatanodeStorageInfo> storages) {
    Map<String, Integer> result = new HashMap<>();
    Set<String> seen = new HashSet<>();
    for (DatanodeStorageInfo storage : storages) {
      DatanodeDescriptor dn = storage.getDatanodeDescriptor();
      String dc = datacenter(dn);
      if (dc != null && seen.add(dn.getDatanodeUuid())) {
        result.merge(dc, 1, Integer::sum);
      }
    }
    return result;
  }

  @Override
  public DatanodeStorageInfo[] chooseTarget(String src, int additional, Node writer,
      List<DatanodeStorageInfo> chosen, boolean returnChosen, Set<Node> excluded,
      long blocksize, BlockStoragePolicy storagePolicy, EnumSet<AddBlockFlag> flags) {
    return chooseTarget(src, additional, writer, chosen, returnChosen, excluded,
        blocksize, storagePolicy, flags, null);
  }

  @Override
  public DatanodeStorageInfo[] chooseTarget(String src, int additional, Node writer,
      List<DatanodeStorageInfo> chosen, boolean returnChosen, Set<Node> excluded,
      long blocksize, BlockStoragePolicy storagePolicy, EnumSet<AddBlockFlag> flags,
      EnumMap<StorageType, Integer> storageTypes) {
    if (!enabled || additional == 0 || (!filePolicyBound
        && chosen.size() + additional < localMinimum + remotes.size())) {
      // Small routing selections (e.g. WebHDFS redirects) are not block allocation.
      // Invalid actual file RF is rejected by validateNewBlockTargets below.
      return super.chooseTarget(src, additional, writer, chosen, returnChosen,
          excluded, blocksize, storagePolicy, flags, storageTypes);
    }
    List<DatanodeStorageInfo> result = new ArrayList<>(chosen);
    int wanted = chosen.size() + additional;
    Map<String, Integer> minimum = new LinkedHashMap<>();
    minimum.put(primary, localMinimum);
    for (String remote : remotes) {
      minimum.put(remote, 1);
    }
    Set<Node> originalExcluded = excluded == null ? new HashSet<>() : new HashSet<>(excluded);
    if (filePolicyBound) {
      for (Node node : clusterMap.getLeaves(NodeBase.ROOT)) {
        if (!((DatanodeDescriptor) node).isDatacenterMovementGuardEnabled()) {
          originalExcluded.add(node);
        }
      }
    }
    // Interleave sites so native rack checks see a multi-rack set before we
    // fill a multi-copy site quota. Exhausting primary first can reject two
    // eligible same-rack primary hosts before the remote rack is selected.
    boolean progress;
    do {
      progress = false;
      for (Map.Entry<String, Integer> requirement : minimum.entrySet()) {
        if (result.size() >= wanted
            || counts(result).getOrDefault(requirement.getKey(), 0) >= requirement.getValue()) {
          continue;
        }
        Set<Node> restricted = new HashSet<>(originalExcluded);
        for (Node node : clusterMap.getLeaves(NodeBase.ROOT)) {
          if (!requirement.getKey().equals(datacenter((DatanodeInfo) node))) {
            restricted.add(node);
          }
        }
        DatanodeStorageInfo[] selected = super.chooseTarget(src, 1, writer, result, false,
            restricted, blocksize, storagePolicy, flags, storageTypes);
        if (selected.length > 0) {
          result.addAll(Arrays.asList(selected));
          progress = true;
        }
      }
    } while (progress && result.size() < wanted);
    Map<String, Integer> observed = counts(result);
    boolean covered = minimum.entrySet().stream()
        .allMatch(e -> observed.getOrDefault(e.getKey(), 0) >= e.getValue());
    if (covered && result.size() < wanted) {
      Set<Node> restricted = new HashSet<>(originalExcluded);
      for (Node node : clusterMap.getLeaves(NodeBase.ROOT)) {
        if (datacenter((DatanodeInfo) node) == null) {
          restricted.add(node);
        }
      }
      result.addAll(Arrays.asList(super.chooseTarget(src, wanted - result.size(), writer,
          result, false, restricted, blocksize, storagePolicy, flags, storageTypes)));
    }
    if (result.stream().anyMatch(s -> s.getStorageType() == StorageType.PROVIDED)) {
      return DatanodeStorageInfo.EMPTY_ARRAY;
    }
    if (!returnChosen) {
      result.removeAll(chosen);
    }
    Node start = writer instanceof DatanodeDescriptor ? writer
        : result.isEmpty() ? null : result.get(0).getDatanodeDescriptor();
    return getPipeline(start, result.toArray(DatanodeStorageInfo.EMPTY_ARRAY));
  }

  @Override
  DatanodeStorageInfo[] chooseTarget(String src, int replicas, Node writer, Set<Node> excluded,
      long blocksize, List<DatanodeDescriptor> favored, BlockStoragePolicy policy,
      EnumSet<AddBlockFlag> flags) {
    if (!enabled) {
      return super.chooseTarget(src, replicas, writer, excluded, blocksize, favored, policy, flags);
    }
    // Favored nodes are hints and cannot override explicit geographic requirements.
    return chooseTarget(src, replicas, writer, Collections.emptyList(), false,
        excluded, blocksize, policy, flags);
  }

  @Override
  void validateNewBlockTargets(int replication, DatanodeStorageInfo[] targets) throws IOException {
    if (!enabled) {
      return;
    }
    if (Arrays.stream(targets).anyMatch(s -> s.getStorageType() == StorageType.PROVIDED)) {
      throw new IOException("Datacenter placement does not support PROVIDED storage");
    }
    final BlockPlacementStatus status;
    try {
      status = requirements(replication).verify(nodes(Arrays.asList(targets)));
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Invalid datacenter placement profile: " + invalid.getMessage(),
          invalid);
    }
    if (!status.isPlacementPolicySatisfied()) {
      throw new IOException("Cannot allocate geographically complete block: "
          + status.getErrorDescription());
    }
  }

  @Override
  public BlockPlacementStatus verifyBlockPlacement(DatanodeInfo[] locations, int replication) {
    BlockPlacementStatus ordinary = super.verifyBlockPlacement(locations, replication);
    if (!enabled) {
      return ordinary;
    }
    final BlockPlacementStatus geographic;
    try {
      geographic = requirements(replication).verify(locations);
    } catch (IllegalArgumentException invalidProfile) {
      return new BlockPlacementStatus() {
        public boolean isPlacementPolicySatisfied() {
          return false;
        }
        public String getErrorDescription() {
          return invalidProfile.getMessage();
        }
        public int getAdditionalReplicasRequired() {
          return 0;
        }
      }; // Operator must raise RF explicitly; do not silently reconstruct to a new RF.
    }
    return new BlockPlacementStatus() {
      public boolean isPlacementPolicySatisfied() {
        return ordinary.isPlacementPolicySatisfied() && geographic.isPlacementPolicySatisfied();
      }
      public String getErrorDescription() {
        return isPlacementPolicySatisfied() ? null : "Datacenter: "
            + geographic.getErrorDescription() + "; rack: " + ordinary.getErrorDescription();
      }
      public int getAdditionalReplicasRequired() {
        return Math.max(ordinary.getAdditionalReplicasRequired(),
            geographic.getAdditionalReplicasRequired());
      }
    };
  }

  @Override
  public List<DatanodeStorageInfo> chooseReplicasToDelete(Collection<DatanodeStorageInfo> available,
      Collection<DatanodeStorageInfo> candidates, int expected, List<StorageType> excessTypes,
      DatanodeDescriptor added, DatanodeDescriptor hint) {
    if (!enabled) {
      return super.chooseReplicasToDelete(available, candidates, expected, excessTypes,
          added, hint);
    }
    if (available.stream().anyMatch(s -> s.getStorageType() == StorageType.PROVIDED)) {
      return Collections.emptyList();
    }
    final DatacenterReplicaRequirements profile;
    try {
      profile = requirements(expected);
    } catch (IllegalArgumentException invalid) {
      return Collections.emptyList();
    }
    List<DatanodeStorageInfo> remaining = new ArrayList<>(available);
    List<DatanodeStorageInfo> eligible = new ArrayList<>(candidates);
    List<DatanodeStorageInfo> result = new ArrayList<>();
    int remove = candidates.size() - expected;
    while (result.size() < remove) {
      List<DatanodeStorageInfo> safe = eligible.stream().filter(storage ->
          profile.canRemove(nodes(remaining), storage.getDatanodeDescriptor().getDatanodeUuid()))
          .collect(Collectors.toList());
      if (safe.isEmpty()) {
        break;
      }
      List<StorageType> before = new ArrayList<>(excessTypes);
      List<DatanodeStorageInfo> selected = super.chooseReplicasToDelete(remaining, safe,
          safe.size() - 1, excessTypes, added, hint);
      if (selected.isEmpty()) {
        break;
      }
      DatanodeStorageInfo storage = selected.get(0);
      if (before.equals(excessTypes)) {
        // The native delete-hint path does not consume its excess-type slot.
        excessTypes.remove(storage.getStorageType());
      }
      result.add(storage);
      remaining.remove(storage);
      eligible.remove(storage);
      hint = null;
    }
    return result;
  }

  /** A conservative same-DC allowlist, bound to the enumerated source UUID. */
  public BlockMovementConstraint getMovementConstraint(DatanodeInfo source) throws IOException {
    String dc = datacenter(source);
    if (!enabled || !filePolicyBound || dc == null) {
      throw new IOException("Cannot derive movement racks for the recorded file profile");
    }
    Set<String> racks = rackMap.entrySet().stream()
        .filter(e -> dc.equals(e.getValue())).map(Map.Entry::getKey)
        .collect(Collectors.toSet());
    return new BlockMovementConstraint(
        source.getDatanodeUuid(), racks);
  }

  @Override
  public boolean isMovableWithSourceRackConstraint(Collection<DatanodeInfo> locations,
      DatanodeInfo source, DatanodeInfo target) {
    // The server's source-bound allowlist already preserves the saved DC counts.
    // Applying this client's current global DC profile would reinterpret the file.
    return super.isMovable(locations, source, target);
  }

  @Override
  public boolean isMovable(Collection<DatanodeInfo> locations, DatanodeInfo source,
      DatanodeInfo target) {
    if (!super.isMovable(locations, source, target)) {
      return false;
    }
    if (!enabled) {
      return true;
    }
    List<DatanodeInfo> remaining = locations.stream()
        .filter(dn -> !dn.getDatanodeUuid().equals(source.getDatanodeUuid()))
        .collect(Collectors.toList());
    remaining.add(target);
    try {
      int originalCount = (int) locations.stream().map(DatanodeInfo::getDatanodeUuid)
          .distinct().count();
      return requirements(originalCount).verify(remaining.toArray(new DatanodeInfo[0]))
          .isPlacementPolicySatisfied();
    } catch (IllegalArgumentException invalid) {
      return false;
    }
  }
}
