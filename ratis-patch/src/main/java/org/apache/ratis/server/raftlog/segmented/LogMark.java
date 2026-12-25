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
/*
 * Written by the HisarDB project (M1-51). Upstream Apache Ratis has no such class.
 */
package org.apache.ratis.server.raftlog.segmented;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

/**
 * The durable mark of what the log worker has synced. The worker writes it after each sync of the log and before
 * anything counts the synced entries as flushed. An entry behind the mark was therefore never acknowledged, and a restart
 * may drop it if a power loss left it damaged. Nothing else proves that.
 *
 * <p>The file holds two copies, one sector each and {@link #COPY_DISTANCE} apart. They are overwritten in place and
 * synced together, so that a power loss leaves each of them old or new. The file is created once and never replaced: a
 * lost rename would bring back an old file with two equal old copies.
 *
 * <p>Not safe for use by several threads. Only one log worker, or the start before it, may write the mark.
 */
public final class LogMark implements Closeable {
  /** The name of the file in the directory of the group. */
  public static final String FILE_NAME = "log-mark";
  /** {@link Value#low} without a truncation. */
  public static final long NO_TRUNCATION = -2;

  static final int COPY_BYTES = 512;
  static final int COPY_DISTANCE = 1 << 20;
  private static final int FILE_BYTES = COPY_DISTANCE + 4096;
  private static final int CHECKSUM_OFFSET = COPY_BYTES - Integer.BYTES;
  /** "HisarLM" and the version of the format. */
  private static final long FORMAT = 0x48697361724C4D01L;

  /**
   * One copy of the mark.
   *
   * @param sequence grows with every write
   * @param index the last synced entry, or -1 for an empty log
   * @param term its term, or 0 if the log does not hold it: then the index is -1 or a published base covers it
   * @param low the last entry that a truncation under way keeps, or {@link #NO_TRUNCATION}
   */
  public record Value(long sequence, long index, long term, long low) {
    public Value {
      if (sequence < 0 || index < -1 || term < 0 || (index == -1 && term != 0)
          || (low != NO_TRUNCATION && (low < -1 || low > index))) {
        throw new IllegalArgumentException("Invalid mark: sequence " + sequence + ", index " + index + ", term " + term
            + ", low " + low);
      }
    }

    public boolean truncating() {
      return low != NO_TRUNCATION;
    }
  }

  /** Both copies as the file has them. A copy that is not a mark is null. */
  public record Copies(Value first, Value second) {
    public boolean readable() {
      return first != null && second != null;
    }

    /** Whether no write of the mark was cut short. */
    public boolean equal() {
      return readable() && first.equals(second);
    }
  }

  private final FileChannel channel;
  private final ByteBuffer buffer = ByteBuffer.allocateDirect(COPY_BYTES);
  private Copies copies;

  private LogMark(FileChannel channel, Copies copies) {
    this.channel = channel;
    this.copies = copies;
  }

  /** Creates the mark of an empty log. The caller syncs the directory before anything relies on the file. */
  public static void create(Path groupDirectory) throws IOException {
    try (FileChannel channel = FileChannel.open(groupDirectory.resolve(FILE_NAME), StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE)) {
      // All of the file, so that a later write in place allocates nothing and the copies do not become neighbors.
      final ByteBuffer empty = ByteBuffer.allocate(FILE_BYTES);
      final Value value = new Value(0, -1, 0, NO_TRUNCATION);
      encode(value, empty.slice(0, COPY_BYTES));
      encode(value, empty.slice(COPY_DISTANCE, COPY_BYTES));
      while (empty.hasRemaining()) {
        channel.write(empty);
      }
      channel.force(true);
    }
  }

  /** Reads both copies. A file that is missing or cannot be read fails. */
  public static Copies read(Path groupDirectory) throws IOException {
    try (FileChannel channel = FileChannel.open(groupDirectory.resolve(FILE_NAME), StandardOpenOption.READ)) {
      return read(channel);
    }
  }

  /** Opens the mark to overwrite it. A copy that is not a mark is refused. */
  public static LogMark open(Path groupDirectory) throws IOException {
    final FileChannel channel = FileChannel.open(groupDirectory.resolve(FILE_NAME), StandardOpenOption.READ,
        StandardOpenOption.WRITE);
    try {
      final Copies copies = read(channel);
      if (!copies.readable()) {
        throw new IOException("The mark of the synced Raft log is damaged: " + copies);
      }
      return new LogMark(channel, copies);
    } catch (Throwable t) {
      channel.close();
      throw t;
    }
  }

  public Copies copies() {
    return copies;
  }

  /**
   * Overwrites and syncs both copies. When this returns, everything that was synced before is proven to be. After a
   * failure the content is unknown, and nothing may be written behind it.
   */
  public void write(long index, long term, long low) throws IOException {
    final Value value = new Value(Math.max(copies.first().sequence(), copies.second().sequence()) + 1, index, term, low);
    for (long position : new long[] {0, COPY_DISTANCE}) {
      buffer.clear();
      encode(value, buffer);
      while (buffer.hasRemaining()) {
        channel.write(buffer, position + buffer.position());
      }
    }
    channel.force(false);
    copies = new Copies(value, value);
  }

  @Override
  public void close() throws IOException {
    channel.close();
  }

  private static Copies read(FileChannel channel) throws IOException {
    return new Copies(read(channel, 0), read(channel, COPY_DISTANCE));
  }

  private static Value read(FileChannel channel, long position) throws IOException {
    final ByteBuffer copy = ByteBuffer.allocate(COPY_BYTES);
    while (copy.hasRemaining()) {
      if (channel.read(copy, position + copy.position()) < 0) {
        return null;
      }
    }
    if (copy.getInt(CHECKSUM_OFFSET) != checksum(copy) || copy.getLong(0) != FORMAT) {
      return null;
    }
    try {
      return new Value(copy.getLong(8), copy.getLong(16), copy.getLong(24), copy.getLong(32));
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /** Fills the copy from its start and leaves its position there. */
  private static void encode(Value value, ByteBuffer copy) {
    for (int i = 0; i < COPY_BYTES; i += Long.BYTES) {
      copy.putLong(i, 0);
    }
    copy.putLong(0, FORMAT).putLong(8, value.sequence()).putLong(16, value.index()).putLong(24, value.term())
        .putLong(32, value.low());
    copy.putInt(CHECKSUM_OFFSET, checksum(copy));
  }

  private static int checksum(ByteBuffer copy) {
    final CRC32C crc = new CRC32C();
    crc.update(copy.slice(0, CHECKSUM_OFFSET));
    return (int) crc.getValue();
  }
}
