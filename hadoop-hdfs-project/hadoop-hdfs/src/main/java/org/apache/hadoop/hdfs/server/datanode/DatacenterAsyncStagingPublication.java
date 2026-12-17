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

import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireFileName;
import static org.apache.hadoop.hdfs.server.datanode.DatacenterAsyncPaths.requireParent;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.hdfs.security.token.block.DatacenterAsyncPipelineIntent;

/** Local historical publication fact; never a receipt, live authority or native DATA proof. */
final class DatacenterAsyncStagingPublication {
  static final String MARKER = "publication-complete";
  private static final String RETIRED_PREFIX = ".published-";
  private static final String ABANDONED_PREFIX = ".unverified-";
  private static final Set<String> HISTORY = Set.of("intent", "verified", MARKER);
  private static final Set<String> UNVERIFIED = Set.of("intent", "data", "meta");
  private static final int MAGIC = 0x44435031;
  private static final int SIZE = 72;

  private DatacenterAsyncStagingPublication() { }

  /** Only the live stage calls this after successful native publication and epoch checks. */
  static void record(Path directory) throws IOException {
    byte[] fact = expected(directory);
    Path marker = directory.resolve(MARKER);
    if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
      requireEqual(fact, read(marker, SIZE));
      force(marker);
    } else {
      Path temporary = directory.resolve(MARKER + ".tmp");
      try (var out = FileChannel.open(temporary,
          java.util.EnumSet.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))) {
        ByteBuffer buffer = ByteBuffer.wrap(fact);
        while (buffer.hasRemaining()) {
          out.write(buffer);
        }
        out.force(true);
      }
      Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE);
    }
    force(directory); // Marker durability precedes ANY private payload unlink.
  }

  /** Recover only this exact local fact. Missing/older markers never imply publication. */
  static boolean recover(Path directory) throws IOException {
    Path marker = directory.resolve(MARKER);
    if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
      return false;
    }
    requireEqual(expected(directory), read(marker, SIZE));
    // Re-force even an equal retained record before completing a partially lost cleanup.
    force(marker);
    force(directory);
    boolean retained = Files.exists(directory.resolve("data"), LinkOption.NOFOLLOW_LINKS)
        || Files.exists(directory.resolve("meta"), LinkOption.NOFOLLOW_LINKS);
    DatacenterAsyncDeliveryStage.cleanupPublishedPayload(directory);
    return retained;
  }

  /**
   * Remove only private attempt metadata with durable local publication evidence.
   * The atomic rename makes partial metadata removals restartable without consulting a
   * manifest that cleanup might already have removed.
   */
  static boolean compact(Path directory) throws IOException {
    if (!knownFilesOnly(directory, HISTORY)
        || !Files.exists(directory.resolve(MARKER), LinkOption.NOFOLLOW_LINKS)) {
      return false;
    }
    requireEqual(expected(directory), read(directory.resolve(MARKER), SIZE));
    force(directory.resolve(MARKER));
    force(directory);
    retire(directory, RETIRED_PREFIX);
    return true;
  }

  /** Unverified attempts never entered the publication transaction. */
  static boolean discardUnverified(Path directory) throws IOException {
    if (!isCanonicalAttempt(requireFileName(directory))
        || !knownFilesOnly(directory, UNVERIFIED)) {
      return false;
    }
    retire(directory, ABANDONED_PREFIX);
    return true;
  }

  private static void retire(Path directory, String prefix) throws IOException {
    Path retired = directory.resolveSibling(prefix + directory.getFileName());
    if (Files.exists(retired, LinkOption.NOFOLLOW_LINKS)) {
      finishCompaction(retired);
    }
    Files.move(directory, retired, StandardCopyOption.ATOMIC_MOVE);
    finishCompaction(retired);
  }

  /** Resume a private stage deletion after its retirement rename. */
  static boolean finishCompaction(Path directory) throws IOException {
    String name = requireFileName(directory);
    String prefix;
    Set<String> allowed;
    if (name.startsWith(RETIRED_PREFIX)) {
      prefix = RETIRED_PREFIX;
      allowed = HISTORY;
    } else if (name.startsWith(ABANDONED_PREFIX)) {
      prefix = ABANDONED_PREFIX;
      allowed = UNVERIFIED;
    } else {
      return false;
    }
    if (!isCanonicalAttempt(name.substring(prefix.length()))
        || !knownFilesOnly(directory, allowed)) {
      throw new IOException("Unexpected entries in retired staging directory");
    }
    Path parent = requireParent(directory);
    force(parent); // Persist the rename before removing any fact.
    for (String file : allowed) {
      Files.deleteIfExists(directory.resolve(file));
    }
    Files.delete(directory);
    force(parent);
    return true;
  }

  private static boolean isCanonicalAttempt(String id) {
    try {
      return UUID.fromString(id).toString().equals(id);
    } catch (IllegalArgumentException invalid) {
      return false;
    }
  }

  private static boolean knownFilesOnly(Path directory, Set<String> allowed)
      throws IOException {
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      return false;
    }
    try (var entries = Files.newDirectoryStream(directory)) {
      for (Path entry : entries) {
        if (!allowed.contains(requireFileName(entry))
            || !Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS)
            || ((Number) Files.getAttribute(entry, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
                .longValue() != 1) {
          return false;
        }
      }
    }
    return true;
  }

  private static byte[] expected(Path directory) throws IOException {
    if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Unsafe staging publication directory");
    }
    byte[] manifest = read(directory.resolve("intent"),
        DatacenterAsyncPipelineIntent.MAX_BYTES + 40);
    byte[] verified = read(directory.resolve("verified"), 32);
    if (verified.length != 32) {
      throw new IOException("Staging verified digest has wrong length");
    }
    try (var in = new DataInputStream(new ByteArrayInputStream(manifest))) {
      if (in.readInt() != 0x44435331) {
        throw new IOException("Unknown staging manifest");
      }
      int length = in.readInt();
      if (length <= 0 || length > DatacenterAsyncPipelineIntent.MAX_BYTES
          || manifest.length != length + 40) {
        throw new IOException("Invalid staging manifest length");
      }
      byte[] encoded = new byte[length];
      in.readFully(encoded);
      var intent = DatacenterAsyncPipelineIntent.fromBytes(encoded);
      byte[] digest = new byte[32];
      in.readFully(digest);
      if (!intent.getAttemptId().equals(requireFileName(directory))
          || !MessageDigest.isEqual(digest, verified)) {
        throw new IOException("Staging publication owner/content mismatch");
      }
    }
    try {
      return ByteBuffer.allocate(SIZE).putInt(MAGIC).putInt(1)
          .put(MessageDigest.getInstance("SHA-256").digest(manifest)).put(verified).array();
    } catch (NoSuchAlgorithmException impossible) {
      throw new IOException(impossible);
    }
  }

  private static byte[] read(Path path, int maximum) throws IOException {
    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
        || ((Number) Files.getAttribute(path, "unix:nlink", LinkOption.NOFOLLOW_LINKS))
            .longValue() != 1) {
      throw new IOException("Staging publication fact is not a private regular file");
    }
    try (var channel = FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      long size = channel.size();
      if (size <= 0 || size > maximum) {
        throw new IOException("Staging publication fact exceeds its bound");
      }
      ByteBuffer bytes = ByteBuffer.allocate((int) size);
      while (bytes.hasRemaining()) {
        if (channel.read(bytes) < 0) {
          throw new IOException("Staging publication fact truncated");
        }
      }
      if (channel.size() != size) {
        throw new IOException("Staging publication fact changed during read");
      }
      return bytes.array();
    }
  }

  private static void requireEqual(byte[] expected, byte[] actual) throws IOException {
    if (!MessageDigest.isEqual(expected, actual)) {
      throw new IOException("Staging publication marker mismatch; retain payload");
    }
  }

  private static void force(Path path) throws IOException {
    try (var channel = FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
      channel.force(true);
    }
  }
}
