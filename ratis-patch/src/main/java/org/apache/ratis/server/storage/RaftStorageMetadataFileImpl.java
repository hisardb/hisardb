/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
/*
 * Modified by the HisarDB project from Apache Ratis 3.2.1
 * (ratis-server/src/main/java/org/apache/ratis/server/storage/RaftStorageMetadataFileImpl.java at tag ratis-3.2.1):
 * atomicWrite syncs the directory after the rename, so the term and vote are durable before Ratis acts on them, and a
 * failed write of the term and vote stops the process and leaves the old file (M1-47). persist is serialized. A slow write is logged (M1-24).
 * Upstream report: RATIS-2890. The complete change is
 * ratis-patch/RaftStorageMetadataFileImpl.patch; see ratis-patch/README.md.
 */
package org.apache.ratis.server.storage;

import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.AtomicFileOutputStream;
import org.apache.ratis.util.ConcurrentUtils;
import org.apache.ratis.util.FileUtils;
import org.apache.ratis.util.JavaUtils;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Represent a file on disk which persistently stores the metadata of a raft storage.
 * The file is updated atomically.
 */
class RaftStorageMetadataFileImpl implements RaftStorageMetadataFile {
  private static final String TERM_KEY = "term";
  private static final String VOTED_FOR_KEY = "votedFor";
  // HisarDB patch (M1-24): Ratis writes the term and vote under the server's monitor, so a slow write delays votes and
  // role changes; one that takes at least a third of the shortest election timeout is logged.
  private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(RaftStorageMetadataFileImpl.class);
  private static final long SLOW_WRITE_NANOS = TimeUnit.MILLISECONDS.toNanos(500) / 3;

  private final File file;
  private final AtomicReference<RaftStorageMetadata> metadata = new AtomicReference<>();

  RaftStorageMetadataFileImpl(File file) {
    this.file = file;
  }

  @Override
  public RaftStorageMetadata getMetadata() throws IOException {
    return ConcurrentUtils.updateAndGet(metadata, value -> value != null? value: load(file));
  }

  // HisarDB patch (M1-22): synchronized. Upstream 3.2.1 let the election thread persist the candidate's term and vote
  // while holding a lock other than the server's (RATIS-2761), so a vote request could persist at the same time, and
  // both writers used the same temporary file: one rename failed, and the file could hold the other's bytes. The
  // patched LeaderElection (M1-23) persists under the server's monitor like every other caller while the server runs
  // (formatting at startup is single-threaded); this guard stays for any caller that does not.
  @Override
  public synchronized void persist(RaftStorageMetadata newMetadata) throws IOException {
    try {
      ConcurrentUtils.updateAndGet(metadata,
          old -> Objects.equals(old, newMetadata)? old: atomicWrite(newMetadata, file));
    } catch (Throwable e) { // M1-47: also an Error, such as a failed allocation; upstream does not catch here
      // HisarDB patch (M1-22): Ratis changes the term and vote in memory before it persists them, and persists again only
      // when they change, so after a failed write it would go on acting on a term and vote the disk may not hold.
      // HisarDB stops the process on a local storage I/O error (ADR 0007), with the status and line of its FailStop.
      System.err.println("HisarDB fail stop: the Raft term and vote could not be persisted to " + file);
      e.printStackTrace(System.err);
      System.err.flush();
      Runtime.getRuntime().halt(70);
      throw e;
    }
  }

  @Override
  public String toString() {
    return JavaUtils.getClassSimpleName(RaftStorageMetadataFile.class) + ":" + file;
  }

  /**
   * Atomically write the given term and votedFor information to the given file,
   * including fsyncing.
   *
   * @throws IOException if the file cannot be written
   */
  static RaftStorageMetadata atomicWrite(RaftStorageMetadata metadata, File file) throws IOException {
    final Properties properties = new Properties();
    properties.setProperty(TERM_KEY, Long.toString(metadata.getTerm()));
    properties.setProperty(VOTED_FOR_KEY, metadata.getVotedFor().toString());

    final long started = System.nanoTime(); // HisarDB patch (M1-24)
    final ByteArrayOutputStream content = new ByteArrayOutputStream(); // HisarDB patch (M1-47)
    try(BufferedWriter out = new BufferedWriter(new OutputStreamWriter(content, StandardCharsets.UTF_8))) {
      properties.store(out, "");
    }
    replace(file, content.toByteArray());
    // HisarDB patch (M1-22): the stream synced the temporary file and renamed it over the old one, but the rename is
    // durable only once the directory is synced. Ratis replies to a vote request, and follows a new leader, right after
    // this write; without the sync a power loss could bring back the old term and vote, and the voter could vote again
    // in a term it already voted in.
    final long written = System.nanoTime();
    force(file.getAbsoluteFile().getParentFile());
    final long done = System.nanoTime();
    if (done - started >= SLOW_WRITE_NANOS) {
      LOG.warn("Slow write of {} to {}: {} ms, of which the directory sync took {} ms", metadata, file,
          TimeUnit.NANOSECONDS.toMillis(done - started), TimeUnit.NANOSECONDS.toMillis(done - written));
    }
    return metadata;
  }

  // HisarDB patch (M1-47): replaces the file by a synced one with this content, or leaves it as it is. Upstream closes
  // the stream after a failed write as well, as on a full volume, and the close renames the partial file over the good
  // one. The voter then refuses every restart.
  static void replace(File file, byte[] content) throws IOException {
    final AtomicFileOutputStream out = new AtomicFileOutputStream(file);
    try {
      out.write(content);
    } catch (Throwable t) {
      out.abort();
      throw t;
    }
    out.close();
  }

  // HisarDB patch (M1-22): forces a file or a directory. A rename, creation or deletion is durable only once the
  // directory that names it is synced; fsync(2) on the file alone does not promise it.
  private static void force(File path) throws IOException {
    try (java.nio.channels.FileChannel channel =
        java.nio.channels.FileChannel.open(path.toPath(), java.nio.file.StandardOpenOption.READ)) {
      channel.force(true);
    }
  }

  static Object getValue(String key, Properties properties) throws IOException {
    return Optional.ofNullable(properties.getProperty(key)).orElseThrow(
        () -> new IOException("'" + key + "' not found in properties: " + properties));
  }

  static long getTerm(Properties properties) throws IOException {
    try {
      return Long.parseLong((String) getValue(TERM_KEY, properties));
    } catch (Exception e) {
      throw new IOException("Failed to parse '" + TERM_KEY + "' from properties: " + properties, e);
    }
  }

  static RaftPeerId getVotedFor(Properties properties) throws IOException {
    try {
      return RaftPeerId.valueOf((String) getValue(VOTED_FOR_KEY, properties));
    } catch (Exception e) {
      throw new IOException("Failed to parse '" + VOTED_FOR_KEY + "' from properties: " + properties, e);
    }
  }

  static RaftStorageMetadata load(File file) throws IOException {
    if (!file.exists()) {
      return RaftStorageMetadata.getDefault();
    }
    try(BufferedReader br = new BufferedReader(new InputStreamReader(
        FileUtils.newInputStream(file), StandardCharsets.UTF_8))) {
      Properties properties = new Properties();
      properties.load(br);
      return RaftStorageMetadata.valueOf(getTerm(properties), getVotedFor(properties));
    } catch (IOException e) {
      throw new IOException("Failed to load " + file, e);
    }
  }
}
