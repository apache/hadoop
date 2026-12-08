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

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants.StartupOption;
import org.apache.hadoop.hdfs.server.common.Storage.StorageDirectory;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsDatasetSpi.FsVolumeReferences;
import org.apache.hadoop.hdfs.server.datanode.fsdataset.FsVolumeSpi;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;

/**
 * Optional per-pool storage format. Ordinary DN/volume/pool default stays -57.
 * Only internal activation exists; data-write readiness is a separate protocol.
 */
@org.apache.hadoop.classification.InterfaceAudience.Private
public final class DatacenterAsyncStorageLayout {
  static final int LAYOUT = -58; // Provisional until community allocation/rebase.
  public static final String ROOT = "datacenter-async";
  private static final String VERSION = "datacenterAsyncProtocol";
  private static final String GENERATION = "datacenterAsyncGeneration";
  private static final String DATANODE = "datacenterAsyncDatanode";
  private static final String STORAGE = "datacenterAsyncStorage";

  private DatacenterAsyncStorageLayout() {
  }

  static final class Activation {
    private final String pool;
    private final String datanode;
    private final String storage;
    private final String generation;
    private Activation(Properties properties) throws IOException {
      pool = required(properties, "blockpoolID");
      datanode = required(properties, DATANODE);
      storage = required(properties, STORAGE);
      generation = required(properties, GENERATION);
    }
  }

  private static String required(Properties properties, String name) throws IOException {
    String value = properties.getProperty(name);
    if (value == null || value.isEmpty() || value.length() > 256) {
      throw new IOException("Missing/invalid protected pool property " + name);
    }
    return value;
  }

  static boolean isFeature(Properties properties) {
    return Integer.toString(LAYOUT).equals(properties.getProperty("layoutVersion"));
  }

  private static Properties properties(Path current) throws IOException {
    Path path = current.resolve("VERSION");
    long length = Files.size(path);
    if (length <= 0 || length > 65536 || Files.isSymbolicLink(path)) {
      throw new IOException("Invalid protected pool VERSION file");
    }
    Properties properties = new Properties();
    try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
      properties.load(input);
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Malformed pool VERSION properties", invalid);
    }
    return properties;
  }

  private static boolean hasSignal(Path current) {
    if (Files.exists(current.resolve(ROOT), LinkOption.NOFOLLOW_LINKS)) {
      return true;
    }
    if (Files.isRegularFile(current.resolve("VERSION"), LinkOption.NOFOLLOW_LINKS)) {
      try {
        Properties properties = properties(current);
        return isFeature(properties) || properties.containsKey(VERSION);
      } catch (IOException ordinaryOrCorrupt) {
        // With no feature signal, preserve native analyze/recovery handling.
      }
    }
    return false;
  }

  static Activation readActivation(Path current) throws IOException {
    if (!hasSignal(current)) {
      return null;
    }
    Properties properties = properties(current);
    if (!isFeature(properties) || !"2".equals(properties.getProperty(VERSION))
        || !Files.isDirectory(current.resolve(ROOT), LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Incomplete/mixed protected pool activation;"
          + " refusing ordinary fallback");
    }
    return new Activation(properties);
  }

  static void beforeVolumeAnalyze(StorageDirectory volume, NamespaceInfo namespace,
      StartupOption option) throws IOException {
    List<Path> protectedPools = new ArrayList<>();
    File[] directories = {volume.getCurrentDir(), volume.getPreviousDir(), volume.getPreviousTmp(),
        volume.getRemovedTmp(), volume.getFinalizedTmp(), volume.getLastCheckpointTmp()};
    for (File directory : directories) {
      if (!directory.isDirectory()) {
        continue;
      }
      try (java.nio.file.DirectoryStream<Path> pools =
          Files.newDirectoryStream(directory.toPath(), "BP-*")) {
        for (Path pool : pools) {
          if (hasSignal(pool.resolve("current"))) {
            if (!directory.equals(volume.getCurrentDir())) {
              throw new IOException("Protected pool in a native volume transition cannot be moved");
            }
            protectedPools.add(pool.resolve("current"));
          }
        }
      }
    }
    if (protectedPools.isEmpty()) {
      return;
    }
    if (option != StartupOption.REGULAR) {
      throw new IOException("Protected volume cannot use legacy startup upgrade/rollback");
    }
    for (int i = 1; i < directories.length; i++) {
      if (directories[i].exists()) {
        throw new IOException("Protected volume cannot restore/remove a native previous state");
      }
    }
    Properties header = properties(volume.getCurrentDir().toPath());
    if (!Integer.toString(DataNodeLayoutVersion.getCurrentLayoutVersion())
        .equals(header.getProperty("layoutVersion"))) {
      throw new IOException("Protected pools require a compatible explicit volume upgrade");
    }
    for (Path pool : protectedPools) {
      Activation activation = readActivation(pool);
      if (activation.pool.equals(namespace.getBlockPoolID())) {
        requireNamespace(properties(pool), namespace);
      }
    }
  }

  static void beforePoolDeletion(FsVolumeSpi volume, String pool) throws IOException {
    if (volume.getBaseURI() == null || !"file".equals(volume.getBaseURI().getScheme())) {
      return;
    }
    Path root = new File(volume.getBaseURI()).toPath().resolve("current").resolve(pool);
    for (String directory : new String[]{"current", "previous", "previous.tmp", "removed.tmp",
        "finalized.tmp", "lastcheckpoint.tmp"}) {
      if (hasSignal(root.resolve(directory))) {
        throw new IOException("Protected pool deletion requires an aware reclamation protocol");
      }
    }
  }

  static void beforeAnalyze(StorageDirectory directory, NamespaceInfo namespace,
      StartupOption option) throws IOException {
    for (File old : new File[]{directory.getPreviousDir(), directory.getPreviousTmp(),
        directory.getRemovedTmp(), directory.getFinalizedTmp(), directory.getLastCheckpointTmp()}) {
      if (hasSignal(old.toPath())) {
        throw new IOException("Protected pool transition requires an explicit compatible recovery");
      }
    }
    Activation activation = readActivation(directory.getCurrentDir().toPath());
    if (activation == null) {
      return;
    }
    if (option != StartupOption.REGULAR || directory.getStorageLocation() != null
        && directory.getStorageLocation().getStorageType() == StorageType.PROVIDED) {
      throw new IOException("Unsupported protected pool startup/rollback/storage mode");
    }
    requireNamespace(properties(directory.getCurrentDir().toPath()), namespace);
    Path root = directory.getCurrentDir().toPath().resolve(ROOT);
    try (DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.open(
        java.util.Collections.singletonList(root), activation.pool, activation.datanode)) {
      if (!guard.getActivationGeneration().equals(activation.generation)) {
        throw new IOException("Protected pool VERSION/guard activation generation mismatch");
      }
      new DatacenterAsyncReplicaStateStore(root.resolve("replicas"), activation.pool,
          activation.datanode, activation.storage, activation.generation, false);
    }
  }

  static void requireNamespace(Properties properties, NamespaceInfo namespace) throws IOException {
    if (!NameNodeLayoutVersion.supports(NameNodeLayoutVersion.Feature.DATACENTER_ASYNC_STATE,
        namespace.getLayoutVersion())
        || !namespace.getBlockPoolID().equals(properties.getProperty("blockpoolID"))
        || !Integer.toString(namespace.getNamespaceID()).equals(
            properties.getProperty("namespaceID"))
        || !Long.toString(namespace.getCTime()).equals(properties.getProperty("cTime"))) {
      throw new IOException("Protected pool requires compatible native namespace/layout/ctime");
    }
  }

  /** Refuse native rewrites that could drop an opt-in format/owner marker. */
  static void beforeNativeVersionWrite(StorageDirectory directory) throws IOException {
    if (hasSignal(directory.getCurrentDir().toPath())) {
      throw new IOException("Protected pool VERSION requires feature-aware atomic update");
    }
  }

  static void validateFeatureProperties(Properties properties, StorageDirectory directory)
      throws IOException {
    Activation activation = readActivation(directory.getCurrentDir().toPath());
    if (!isFeature(properties) || !"2".equals(properties.getProperty(VERSION))
        || activation == null
        || !activation.pool.equals(properties.getProperty("blockpoolID"))
        || !activation.generation.equals(properties.getProperty(GENERATION))
        || !activation.datanode.equals(properties.getProperty(DATANODE))
        || !activation.storage.equals(properties.getProperty(STORAGE))) {
      throw new IOException("Unsupported protected pool VERSION source");
    }
  }

  /** Caller holds BPOS lifecycle lock and keeps native volume references for the operation. */
  static DatacenterAsyncEpochGuard activate(DataNode dn, String pool) throws IOException {
    if (!dn.getFSDataset().supportsDatacenterAsyncStorageFormat()) {
      throw new IOException("Protected pool requires the native local FsDataset backend");
    }
    if (!dn.isBlockTokenEnabled) {
      throw new IOException("Protected pool activation requires native block tokens");
    }
    List<Path> roots = new ArrayList<>();
    List<Properties> headers = new ArrayList<>();
    List<FsVolumeSpi> accepted = new ArrayList<>();
    try (FsVolumeReferences volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (FsVolumeSpi volume : volumes) {
        if (volume.isTransientStorage() || volume.getStorageType() == StorageType.PROVIDED) {
          throw new IOException("Protected pool requires persistent native local volumes");
        }
        Path current = current(volume, pool);
        Path volumeRoot = new File(volume.getBaseURI()).toPath();
        for (String transition : new String[]{"previous", "previous.tmp", "removed.tmp",
            "finalized.tmp", "lastcheckpoint.tmp"}) {
          if (Files.exists(volumeRoot.resolve(transition), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Cannot activate protected pool"
                + " over native volume previous state");
          }
        }
        Properties header = properties(current);
        if (hasSignal(current) || !Integer.toString(
            DataNodeLayoutVersion.getCurrentLayoutVersion())
            .equals(header.getProperty("layoutVersion"))) {
          throw new IOException("Pool already activated or uses an incompatible base layout");
        }
        requireNamespace(header, dn.getBPOfferService(pool).getNamespaceInfo());
        for (String transition : new String[]{"previous", "previous.tmp", "removed.tmp",
            "finalized.tmp", "lastcheckpoint.tmp", "RollingUpgradeInProgress", "trash"}) {
          if (Files.exists(requireParent(current).resolve(transition), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Cannot activate protected pool"
                + " during native storage transition");
          }
        }
        roots.add(current.resolve(ROOT));
        headers.add(header);
        accepted.add(volume);
      }
      DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.create(roots, pool,
          dn.getDatanodeUuid(), 1);
      try {
        for (int i = 0; i < roots.size(); i++) {
          String storage = accepted.get(i).getStorageID();
          new DatacenterAsyncReplicaStateStore(roots.get(i).resolve("replicas"), pool,
              dn.getDatanodeUuid(), storage, guard.getActivationGeneration(), true);
          Properties header = headers.get(i);
          header.setProperty("layoutVersion", Integer.toString(LAYOUT));
          header.setProperty(VERSION, "2");
          header.setProperty(GENERATION, guard.getActivationGeneration());
          header.setProperty(DATANODE, dn.getDatanodeUuid());
          header.setProperty(STORAGE, storage);
          atomicVersion(requireParent(roots.get(i)).resolve("VERSION"), header);
        }
        dn.noteAsyncStorageActivated(pool);
        return guard; // Still STARTUP closed until a typed fresh quorum witness installs.
      } catch (IOException | RuntimeException failure) {
        try {
          guard.close();
        } catch (IOException close) {
          failure.addSuppressed(close);
        }
        throw failure;
      }
    }
  }

  static DatacenterAsyncReplicaStateStore openReplicaStore(DataNode dn, String pool,
      FsVolumeSpi volume) throws IOException {
    if (volume.getStorageType() == StorageType.PROVIDED || volume.isTransientStorage()) {
      return null;
    }
    Path current = current(volume, pool);
    Activation activation = readActivation(current);
    if (activation == null) {
      return null;
    }
    if (!activation.pool.equals(pool) || !activation.datanode.equals(dn.getDatanodeUuid())
        || !activation.storage.equals(volume.getStorageID())) {
      throw new IOException("Protected replica store does not match native pool/DN/volume");
    }
    return new DatacenterAsyncReplicaStateStore(current.resolve(ROOT).resolve("replicas"),
        pool, activation.datanode, activation.storage, activation.generation, false);
  }

  static boolean hasSelectedWriterTransition(DataNode dn, String pool, String storage,
      org.apache.hadoop.hdfs.protocol.ExtendedBlock block)
      throws IOException {
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (volume.getStorageID().equals(storage)) {
          var store = openReplicaStore(dn, pool, volume);
          if (store == null) {
            throw new IOException("Writer transition requires activated original storage");
          }
          return store.hasWriterTransition(block.getBlockId())
              && store.readWriterTransition(block.getBlockId()).getSource().getBlock()
                  .getGenerationStamp() == block.getGenerationStamp();
        }
      }
    }
    throw new IOException("Writer transition original storage is unavailable");
  }

  static void requireNoWriterTransition(DataNode dn, String pool, String storage, long block)
      throws IOException {
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (volume.getStorageID().equals(storage)) {
          var store = openReplicaStore(dn, pool, volume);
          if (store == null || store.hasWriterTransition(block)) {
            throw new IOException("Writer transition denies original writer authority");
          }
          return;
        }
      }
    }
    throw new IOException("Original writer storage is unavailable");
  }

  static void requireWriterFreezeSource(DataNode dn, String storage,
      org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent intent)
      throws IOException {
    var block = intent.getCapacity();
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (volume.getStorageID().equals(storage)) {
          var store = openReplicaStore(dn, block.getBlockPoolId(), volume);
          if (store == null) {
            throw new IOException("Writer freeze requires activated original storage");
          }
          if (store.hasWriterTransition(block.getBlockId())) {
            store.requireCurrentResumedWriterForFreeze(intent);
          }
          return;
        }
      }
    }
    throw new IOException("Writer freeze source storage is unavailable");
  }

  static void requireGuardedStorage(DataNode dn, String pool, String storage,
      DatacenterAsyncEpochGuard guard) throws IOException {
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        if (!volume.getStorageID().equals(storage)) {
          continue;
        }
        Path current = current(volume, pool);
        Activation active = readActivation(current);
        if (active == null || !active.pool.equals(pool)
            || !active.datanode.equals(dn.getDatanodeUuid()) || !active.storage.equals(storage)
            || !active.generation.equals(guard.getActivationGeneration())) {
          throw new IOException("Writer barrier storage activation changed ownership");
        }
        guard.requireOwner(pool, dn.getDatanodeUuid());
        guard.requireOwnedRoot(current.resolve(ROOT));
        return;
      }
    }
    throw new IOException("Writer barrier source storage is not locally owned");
  }

  static java.util.Set<Path> existingDeliveryStagingRoots(DataNode dn) throws IOException {
    var roots = new java.util.LinkedHashSet<Path>();
    try (var volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (var volume : volumes) {
        for (String pool : volume.getBlockPoolList()) {
          if (openReplicaStore(dn, pool, volume) == null) {
            continue;
          }
          Path path = current(volume, pool).resolve(ROOT).resolve("delivery-staging");
          if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            continue;
          }
          if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
              || !Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).equals(
                  PosixFilePermissions.fromString("rwx------"))) {
            throw new IOException("Incoming staging quota root is not private/native");
          }
          roots.add(path.toAbsolutePath().normalize());
        }
      }
    }
    return roots;
  }

  static Path deliveryStagingRoot(DataNode dn, String pool, FsVolumeSpi volume)
      throws IOException {
    if (openReplicaStore(dn, pool, volume) == null) {
      throw new IOException("Delivery staging requires an activated private native volume");
    }
    Path path = current(volume, pool).resolve(ROOT).resolve("delivery-staging");
    if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
      try {
        Files.createDirectory(path, PosixFilePermissions.asFileAttribute(
            PosixFilePermissions.fromString("rwx------")));
      } catch (java.nio.file.FileAlreadyExistsException concurrent) {
        // Another receiver may have created the same private parent.
      }
    }
    if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
        || !Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS).equals(
            PosixFilePermissions.fromString("rwx------"))) {
      throw new IOException("Delivery staging directory is not private/native");
    }
    return path;
  }

  static DatacenterAsyncEpochGuard openIfActivated(DataNode dn, String pool) throws IOException {
    if (!dn.getFSDataset().supportsDatacenterAsyncStorageFormat()) {
      if (dn.getBlockPoolStorageLayoutVersion(pool) == LAYOUT) {
        throw new IOException("Activated pool cannot use a legacy/non-native dataset backend");
      }
      return null;
    }
    List<Path> roots = new ArrayList<>();
    String generation = null;
    int normal = 0;
    try (FsVolumeReferences volumes = dn.getFSDataset().getFsVolumeReferences()) {
      for (FsVolumeSpi volume : volumes) {
        if (volume.isTransientStorage() || volume.getStorageType() == StorageType.PROVIDED) {
          normal++;
          continue;
        }
        Path current = current(volume, pool);
        Activation activation = readActivation(current);
        if (activation == null) {
          normal++;
        } else {
          if (!activation.pool.equals(pool) || !activation.datanode.equals(dn.getDatanodeUuid())
              || !activation.storage.equals(volume.getStorageID())
              || (generation != null && !generation.equals(activation.generation))) {
            throw new IOException("Protected pool has mixed native owner/volume/generation");
          }
          generation = activation.generation;
          roots.add(current.resolve(ROOT));
        }
      }
      if (roots.isEmpty()) {
        return null;
      }
      if (normal != 0) {
        throw new IOException("Partially activated block pool cannot default to ordinary mode");
      }
      DatacenterAsyncEpochGuard guard = DatacenterAsyncEpochGuard.open(roots, pool,
          dn.getDatanodeUuid());
      try {
        if (!guard.getActivationGeneration().equals(generation)) {
          throw new IOException("Protected pool loaded another activation generation");
        }
        for (Path root : roots) {
          Activation activation = readActivation(requireParent(root));
          new DatacenterAsyncReplicaStateStore(root.resolve("replicas"), pool,
              dn.getDatanodeUuid(), activation.storage, activation.generation, false);
        }
        return guard;
      } catch (IOException | RuntimeException failure) {
        try {
          guard.close();
        } catch (IOException close) {
          failure.addSuppressed(close);
        }
        throw failure;
      }
    }
  }

  private static Path current(FsVolumeSpi volume, String pool) throws IOException {
    Path path = new File(volume.getBaseURI()).toPath().resolve("current")
        .resolve(pool).resolve("current");
    if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Missing native block pool current directory");
    }
    return path.toRealPath();
  }

  private static void atomicVersion(Path target, Properties properties) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    properties.store(bytes, "Protected pool activation; never strip feature markers");
    Path temporary = Files.createTempFile(requireParent(target), ".async-version-", ".tmp",
        PosixFilePermissions.asFileAttribute(Files.getPosixFilePermissions(target)));
    try {
      try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.WRITE,
          LinkOption.NOFOLLOW_LINKS)) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes.toByteArray());
        while (buffer.hasRemaining()) {
          file.write(buffer);
        }
        file.force(true);
      }
      Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      try (FileChannel directory = FileChannel.open(requireParent(target),
          StandardOpenOption.READ)) {
        directory.force(true);
      }
    } finally {
      Files.deleteIfExists(temporary);
    }
  }
}
