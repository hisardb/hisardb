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
 * Modified by the HisarDB project from Apache Ratis 3.2.1
 * (ratis-server/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLogWorker.java at tag
 * ratis-3.2.1): StartLogSegment, FinalizeLogSegment and TruncateLog sync the files they truncate and the directory
 * after they create, rename or delete a segment file, and a failed StartLogSegment or TruncateLog reports the log
 * failure instead of being ignored. TruncateLog renames a closed segment to an open one first, and copies the entries it
 * keeps instead of shortening the file (M1-43).
 * The worker logs its slow steps and the time of each segment roll (M1-24).
 * After an install it runs the queued tasks instead of clearing them, and goes on after the log's end (M1-30).
 * Upstream report: RATIS-2890. The complete change is
 * ratis-patch/SegmentedRaftLogWorker.patch; see ratis-patch/README.md.
 */
package org.apache.ratis.server.raftlog.segmented;

import org.apache.ratis.metrics.Timekeeper;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.ClientInvocationId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.metrics.SegmentedRaftLogMetrics;
import org.apache.ratis.server.raftlog.LogProtoUtils;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.raftlog.RaftLogIOException;
import org.apache.ratis.server.raftlog.RaftLogIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogCache.SegmentFileInfo;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogCache.TruncationSegments;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog.Task;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.StateMachine.DataStream;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.io.netty.util.internal.PlatformDependent;
import org.apache.ratis.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.LinkedList;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * This class takes the responsibility of all the raft log related I/O ops for a
 * raft peer.
 */
class SegmentedRaftLogWorker {
  static final Logger LOG = LoggerFactory.getLogger(SegmentedRaftLogWorker.class);

  static final TimeDuration ONE_SECOND = TimeDuration.valueOf(1, TimeUnit.SECONDS);
  // HisarDB patch (M1-24): a step of the log worker, or a wait to queue a task for it, that takes at least this long is
  // logged, so that a stall can be traced to the step that caused it: a third of the shortest election timeout.
  private static final long SLOW_STEP_NANOS = TimeUnit.MILLISECONDS.toNanos(500) / 3;

  private static final String CLASS_NAME = JavaUtils.getClassSimpleName(SegmentedRaftLogWorker.class);
  static final String RUN_WORKER = CLASS_NAME + ".runWorker";

  static class StateMachineDataPolicy {
    private final boolean sync;
    private final TimeDuration syncTimeout;
    private final int syncTimeoutRetry;
    private final SegmentedRaftLogMetrics metrics;

    StateMachineDataPolicy(RaftProperties properties, SegmentedRaftLogMetrics metricRegistry) {
      this.sync = RaftServerConfigKeys.Log.StateMachineData.sync(properties);
      this.syncTimeout = RaftServerConfigKeys.Log.StateMachineData.syncTimeout(properties);
      this.syncTimeoutRetry = RaftServerConfigKeys.Log.StateMachineData.syncTimeoutRetry(properties);
      this.metrics = metricRegistry;
      Preconditions.assertTrue(syncTimeoutRetry >= -1);
    }

    boolean isSync() {
      return sync;
    }

    void getFromFuture(CompletableFuture<?> future, Supplier<Object> getName) throws IOException {
      Preconditions.assertTrue(isSync());
      TimeoutIOException lastException = null;
      for(int retry = 0; syncTimeoutRetry == -1 || retry <= syncTimeoutRetry; retry++) {
        try {
          IOUtils.getFromFuture(future, getName, syncTimeout);
          return;
        } catch(TimeoutIOException e) {
          LOG.warn("Timeout " + retry + (syncTimeoutRetry == -1? "/~": "/" + syncTimeoutRetry), e);
          lastException = e;
          metrics.onStateMachineDataWriteTimeout();
        }
      }
      Objects.requireNonNull(lastException, "lastException == null");
      throw lastException;
    }
  }

  static class WriteLogTasks {
    private final Queue<WriteLog> q = new LinkedList<>();
    private volatile long index;

    void offerOrCompleteFuture(WriteLog writeLog) {
      if (writeLog.getEndIndex() <= index || !offer(writeLog)) {
        writeLog.completeFuture();
      }
    }

    private synchronized boolean offer(WriteLog writeLog) {
      if (writeLog.getEndIndex() <= index) { // compare again synchronized
        return false;
      }
      q.offer(writeLog);
      return true;
    }

    synchronized void updateIndex(long i) {
      index = i;

      for(;;) {
        final Task peeked = q.peek();
        if (peeked == null || peeked.getEndIndex() > index) {
          return;
        }
        final Task polled = q.poll();
        Preconditions.assertTrue(polled == peeked);
        polled.completeFuture();
      }
    }
  }

  private final Consumer<Object> infoIndexChange = s -> LOG.info("{}: {}", this, s);
  private final Consumer<Object> traceIndexChange = s -> LOG.trace("{}: {}", this, s);

  private final String name;
  /**
   * The task queue accessed by rpc handler threads and the io worker thread.
   */
  private final DataBlockingQueue<Task> queue;
  private final WriteLogTasks writeTasks = new WriteLogTasks();
  private volatile boolean running = true;
  /** HisarDB patch (M1-30): the worker's loop has ended, for whatever reason. */
  private volatile boolean ended;
  private final ExecutorService workerThreadExecutor;
  private final RaftStorage storage;
  @SuppressWarnings({"squid:S3077"}) // Suppress volatile for generic type
  private volatile SegmentedRaftLogOutputStream out;
  private final Runnable submitUpdateCommitEvent;
  private final StateMachine stateMachine;
  private final SegmentedRaftLogMetrics raftLogMetrics;
  private final ByteBuffer writeBuffer;

  /**
   * The number of entries that have been written into the SegmentedRaftLogOutputStream but
   * has not been flushed.
   */
  private int pendingFlushNum = 0;
  /** the index of the last entry that has been written */
  private long lastWrittenIndex;
  private volatile int flushBatchSize = 0;
  /** the largest index of the entry that has been flushed */
  private final RaftLogIndex flushIndex = new RaftLogIndex("flushIndex", 0);
  /** the index up to which cache can be evicted - max of snapshotIndex and
   * largest index in a closed segment */
  private final RaftLogIndex safeCacheEvictIndex = new RaftLogIndex("safeCacheEvictIndex", 0);

  private final int forceSyncNum;

  private final long segmentMaxSize;
  private final long preallocatedSize;
  private final RaftServer.Division server;

  private final boolean asyncFlush;
  private final boolean unsafeFlush;
  private final ExecutorService flushExecutor;

  private final StateMachineDataPolicy stateMachineDataPolicy;

  SegmentedRaftLogWorker(RaftGroupMemberId memberId, StateMachine stateMachine, Runnable submitUpdateCommitEvent,
                         RaftServer.Division server, RaftStorage storage, RaftProperties properties,
                         SegmentedRaftLogMetrics metricRegistry) {
    this.name = memberId + "-" + JavaUtils.getClassSimpleName(getClass());
    LOG.info("new {} for {}", name, storage);

    this.submitUpdateCommitEvent = submitUpdateCommitEvent;
    this.stateMachine = stateMachine;
    this.raftLogMetrics = metricRegistry;
    this.storage = storage;
    this.server = server;
    final SizeInBytes queueByteLimit = RaftServerConfigKeys.Log.queueByteLimit(properties);
    final int queueElementLimit = RaftServerConfigKeys.Log.queueElementLimit(properties);
    this.queue =
        new DataBlockingQueue<>(name, queueByteLimit, queueElementLimit, Task::getSerializedSize);

    this.segmentMaxSize = RaftServerConfigKeys.Log.segmentSizeMax(properties).getSize();
    this.preallocatedSize = RaftServerConfigKeys.Log.preallocatedSize(properties).getSize();
    this.forceSyncNum = RaftServerConfigKeys.Log.forceSyncNum(properties);

    this.stateMachineDataPolicy = new StateMachineDataPolicy(properties, metricRegistry);

    this.workerThreadExecutor = ConcurrentUtils.newSingleThreadExecutor(name);

    // Server Id can be null in unit tests
    metricRegistry.addDataQueueSizeGauge(queue::getNumElements);
    metricRegistry.addLogWorkerQueueSizeGauge(writeTasks.q::size);
    metricRegistry.addFlushBatchSizeGauge(() -> flushBatchSize);

    final int bufferSize = RaftServerConfigKeys.Log.writeBufferSize(properties).getSizeInt();
    this.writeBuffer = ByteBuffer.allocateDirect(bufferSize);
    final int logEntryLimit = RaftServerConfigKeys.Log.Appender.bufferByteLimit(properties).getSizeInt();
    // 4 bytes (serialized size) + logEntryLimit + 4 bytes (checksum)
    if (bufferSize < logEntryLimit + 8) {
      throw new IllegalArgumentException(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY
          + " (= " + bufferSize
          + ") is less than " + RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY
          + " + 8 (= " + (logEntryLimit + 8) + ")");
    }
    this.unsafeFlush = RaftServerConfigKeys.Log.unsafeFlushEnabled(properties);
    this.asyncFlush = RaftServerConfigKeys.Log.asyncFlushEnabled(properties);
    if (asyncFlush && unsafeFlush) {
      throw new IllegalStateException("Cannot enable both " +  RaftServerConfigKeys.Log.UNSAFE_FLUSH_ENABLED_KEY +
          " and " + RaftServerConfigKeys.Log.ASYNC_FLUSH_ENABLED_KEY);
    }
    this.flushExecutor = (!asyncFlush && !unsafeFlush)? null
        : ConcurrentUtils.newSingleThreadExecutor(name + "-flush");
  }

  void start(long latestIndex, long evictIndex, File openSegmentFile) throws IOException {
    LOG.trace("{} start(latestIndex={}, openSegmentFile={})", name, latestIndex, openSegmentFile);
    lastWrittenIndex = latestIndex;
    flushIndex.setUnconditionally(latestIndex, infoIndexChange);
    safeCacheEvictIndex.setUnconditionally(evictIndex, infoIndexChange);
    if (openSegmentFile != null) {
      Preconditions.assertTrue(openSegmentFile.exists());
      allocateSegmentedRaftLogOutputStream(openSegmentFile, true);
    }
    workerThreadExecutor.submit(this::runUntilEnd);
  }

  void close() {
    this.running = false;
    Optional.ofNullable(flushExecutor).ifPresent(ExecutorService::shutdown);
    ConcurrentUtils.shutdownAndWait(TimeDuration.ONE_SECOND.multiply(3),
        workerThreadExecutor, timeout -> LOG.warn("{}: shutdown timeout in " + timeout, name));
    IOUtils.cleanup(LOG, out);
    PlatformDependent.freeDirectBuffer(writeBuffer);
    LOG.info("{} close()", name);
  }

  /**
   * A snapshot has just been installed on the follower. Need to update the IO
   * worker's state accordingly.
   */
  void syncWithSnapshot(long lastSnapshotIndex) {
    // HisarDB patch (M1-30): upstream clears the queue. The futures of the cleared writes then never complete, and the
    // follower's next append waits for them for good. Run the queued tasks instead: the caller holds the server's
    // monitor, so no follower append joins them, and no write runs when the worker's state changes below. The log may
    // end above the snapshot, with entries accepted before the install. They stay in the file, so the next write must
    // follow them; with synchronous flushes the last of them was flushed before the marker ran.
    awaitQueuedTasks(lastSnapshotIndex);
    lastWrittenIndex = Math.max(lastWrittenIndex, lastSnapshotIndex);
    flushIndex.setUnconditionally(lastWrittenIndex, infoIndexChange);
    safeCacheEvictIndex.setUnconditionally(lastSnapshotIndex, infoIndexChange);
    pendingFlushNum = 0;
  }

  /**
   * HisarDB patch (M1-30): marks a position in the queue. A task that failed before it fails it, as every later task. As
   * a second guard it checks that every written entry is flushed. That holds only for synchronous flushes, which leave
   * no entry unflushed when the next task is no write.
   */
  private final class InstallMarker extends Task {
    private final long snapshotIndex;

    private InstallMarker(long snapshotIndex) {
      this.snapshotIndex = snapshotIndex;
    }

    @Override
    void execute() throws IOException {
      final long flushed = flushIndex.get();
      if (!asyncFlush && !unsafeFlush && flushed < lastWrittenIndex) {
        throw new IOException("Entries up to " + lastWrittenIndex + " are written but only those up to " + flushed
            + " are flushed");
      }
    }

    @Override
    long getEndIndex() {
      return snapshotIndex;
    }
  }

  /** HisarDB patch (M1-30): waits until the worker has run every task queued so far. Fails if it cannot. */
  private void awaitQueuedTasks(long lastSnapshotIndex) {
    final long started = System.nanoTime();
    final CompletableFuture<Long> reached = addIOTask(new InstallMarker(lastSnapshotIndex)).getFuture();
    for (;;) {
      try {
        reached.get(1, TimeUnit.SECONDS);
        break;
      } catch (TimeoutException e) {
        Preconditions.assertTrue(isAlive(), "the worker thread is not alive");
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(name + ": interrupted while the queued log tasks run", e);
      } catch (ExecutionException e) {
        // Not every failed task reports itself, and the reload does not end after this: close the server, as run() does.
        LOG.error("{}: a log task failed before the snapshot was installed", name, e.getCause());
        closeServerAsync();
        throw new IllegalStateException(name + ": a log task failed before the snapshot was installed", e.getCause());
      }
    }
    logIfSlow("run the queued tasks before the installed snapshot", lastSnapshotIndex, started);
  }

  @Override
  public String toString() {
    return name;
  }

  /**
   * This is protected by the RaftServer and RaftLog's lock.
   */
  private Task addIOTask(Task task) {
    LOG.debug("{} adds IO task {}", name, task);
    final long offered = System.nanoTime(); // HisarDB patch (M1-24)
    try(UncheckedAutoCloseable ignored = raftLogMetrics.startQueuingDelayTimer()) {
      for(; !queue.offer(task, ONE_SECOND); ) {
        Preconditions.assertTrue(isAlive(),
            "the worker thread is not alive");
      }
    } catch (Exception e) {
      if (e instanceof InterruptedException && !running) {
        LOG.info("Got InterruptedException when adding task " + task
            + ". The SegmentedRaftLogWorker already stopped.");
        Thread.currentThread().interrupt();
      } else {
        LOG.error("Failed to add IO task {}", task, e);
        Optional.ofNullable(server).ifPresent(RaftServer.Division::close);
      }
    }
    // HisarDB patch (M1-24): the caller holds the server's monitor and the log's write lock while the queue is full.
    logIfSlow("wait to queue", task, offered);
    task.startTimerOnEnqueue(raftLogMetrics.getEnqueuedTimer());
    return task;
  }

  boolean isAlive() {
    return running && !ended && !workerThreadExecutor.isTerminated();
  }

  /**
   * HisarDB patch (M1-30): run() handles every Exception, but an Error or an interrupt ends it. Upstream then kept the
   * server open and the worker "alive": no queued task ever completed, and an install waited for them for good.
   */
  private void runUntilEnd() {
    try {
      run();
    } catch (Throwable t) {
      LOG.error("{}: the log worker died", name, t);
      throw t;
    } finally {
      ended = true;
      if (running) {
        closeServerAsync();
      }
    }
  }

  /** Closes the server on a thread of its own: close() waits for the worker, and callers may hold the monitor. */
  private void closeServerAsync() {
    Optional.ofNullable(server).ifPresent(s -> new Thread(s::close, name + "-close").start());
  }

  private void run() {
    // if and when a log task encounters an exception
    RaftLogIOException logIOException = null;

    CodeInjectionForTesting.execute(RUN_WORKER, server == null ? null : server.getId(), null, queue);
    while (running) {
      try {
        Task task = queue.poll(ONE_SECOND);
        if (task != null) {
          task.stopTimerOnDequeue();
          try {
            if (logIOException != null) {
              throw logIOException;
            } else {
              try (UncheckedAutoCloseable ignored = raftLogMetrics.startTaskExecutionTimer(task.getClass())) {
                task.execute();
              }
            }
          } catch (IOException e) {
            // HisarDB patch (M1-22): a truncation ends below lastWrittenIndex until it lowers it, so upstream ignored any
            // failure of its truncate, delete, rename or sync as if an installed snapshot covered it. The files are then
            // in an unknown state; the failure is reported like any other log failure. M1-30: nothing is ignored after
            // a recorded failure, and never the marker of an install, which may lie below lastWrittenIndex. Otherwise the
            // install would move the flush index over entries that were not flushed.
            if (logIOException == null && !(task instanceof TruncateLog) && !(task instanceof InstallMarker)
                && task.getEndIndex() < lastWrittenIndex) {
              LOG.info("Ignore IOException when handling task " + task
                  + " which is smaller than the lastWrittenIndex."
                  + " There should be a snapshot installed.", e);
            } else {
              task.failed(e);
              if (logIOException == null) {
                logIOException = new RaftLogIOException("Log already failed"
                    + " at index " + task.getEndIndex()
                    + " for task " + task, e);
              }
              continue;
            }
          }
          task.done();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        if (running) {
          LOG.warn("{} got interrupted while still running",
              Thread.currentThread().getName());
        }
        LOG.info(Thread.currentThread().getName()
            + " was interrupted, exiting. There are " + queue.getNumElements()
            + " tasks remaining in the queue.");
        return;
      } catch (Exception e) {
        if (!running) {
          LOG.info("{} got closed and hit exception",
              Thread.currentThread().getName(), e);
        } else {
          LOG.error("{} hit exception", Thread.currentThread().getName(), e);
          // HisarDB patch (M1-30): upstream records only an IOException. The task may have left the files or the indexes
          // half changed, so no later task may run or count as done while the server closes.
          if (logIOException == null) {
            logIOException = new RaftLogIOException("Log already failed", e);
          }
          Optional.ofNullable(server).ifPresent(RaftServer.Division::close);
        }
      }
    }
  }

  private boolean shouldFlush() {
    if (out == null) {
      return false;
    } else if (pendingFlushNum >= forceSyncNum) {
      return true;
    }
    return pendingFlushNum > 0 && !(queue.peek() instanceof WriteLog);
  }

  private void flushIfNecessary() throws IOException {
    if (shouldFlush()) {
      raftLogMetrics.onRaftLogFlush();
      LOG.debug("{}: flush {}", name, out);
      try(UncheckedAutoCloseable ignored = raftLogMetrics.startFlushTimer()) {
        final CompletableFuture<Void> f = stateMachine != null ?
            stateMachine.data().flush(lastWrittenIndex) :
            CompletableFuture.completedFuture(null);
        if (stateMachineDataPolicy.isSync()) {
          stateMachineDataPolicy.getFromFuture(f, () -> this + "-flushStateMachineData");
        }
        flushBatchSize = (int)(lastWrittenIndex - flushIndex.get());
        if (unsafeFlush) {
          // unsafe-flush: call updateFlushedIndexIncreasingly() without waiting the underlying FileChannel.force(..).
          unsafeFlushOutStream();
          updateFlushedIndexIncreasingly();
        } else if (asyncFlush) {
          asyncFlushOutStream(f);
        } else {
          final long before = System.nanoTime();
          flushOutStream();
          final long between = System.nanoTime();
          if (PROTO_MARK) {
            writeMark();
          }
          protoStat(before, between, System.nanoTime(), flushBatchSize);
          if (!stateMachineDataPolicy.isSync()) {
            IOUtils.getFromFuture(f, () -> this + "-flushStateMachineData");
          }
          updateFlushedIndexIncreasingly();
        }
      }
    }
  }

  // Prototype, not for main (M1-51): a durable mark of the last synced entry, before anything counts it as flushed.
  private static final String PROTO_MARK_MODE = System.getProperty("proto.mark", "false"); // true, direct
  private static final boolean PROTO_MARK = !PROTO_MARK_MODE.equals("false");
  private static final boolean PROTO_DIRECT = PROTO_MARK_MODE.equals("direct");
  private static final int DIRECT_BYTES = 4096;
  private java.nio.channels.FileChannel directMark;
  private ByteBuffer[] directBuffers;
  private ExecutorService directSecond;

  private void writeDirectCopy(int copy, long index) {
    try {
      final ByteBuffer b = directBuffers[copy];
      b.clear();
      b.putLong(0, index).putLong(8, System.nanoTime());
      final int written = directMark.write(b, (long) copy * MARK_DISTANCE);
      Preconditions.assertTrue(written == DIRECT_BYTES, "Wrote %s bytes of the mark", written);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  /** Both copies at once, past the page cache. O_DSYNC lets the kernel force each write instead of a flush. */
  private void writeDirectMark() throws IOException {
    if (directMark == null) {
      directMark = java.nio.channels.FileChannel.open(
          storage.getStorageDir().getRoot().toPath().resolve("log-mark"), java.nio.file.StandardOpenOption.WRITE,
          java.nio.file.StandardOpenOption.DSYNC, com.sun.nio.file.ExtendedOpenOption.DIRECT);
      directBuffers = new ByteBuffer[2];
      for (int i = 0; i < 2; i++) {
        directBuffers[i] = ByteBuffer.allocateDirect(2 * DIRECT_BYTES).alignedSlice(DIRECT_BYTES).limit(DIRECT_BYTES)
            .slice().alignedSlice(DIRECT_BYTES);
      }
      directSecond = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
        final Thread t = new Thread(r, name + "-mark");
        t.setDaemon(true);
        return t;
      });
    }
    final long index = lastWrittenIndex;
    final CompletableFuture<Void> second = CompletableFuture.runAsync(() -> writeDirectCopy(1, index), directSecond);
    writeDirectCopy(0, index);
    IOUtils.getFromFuture(second, () -> this + "-second mark");
  }

  private static final int MARK_BYTES = 512;
  private static final int MARK_DISTANCE = 1 << 20;
  private java.nio.channels.FileChannel mark;
  private final ByteBuffer markBuffer = ByteBuffer.allocateDirect(MARK_BYTES);

  private void writeMark() throws IOException {
    if (mark == null) {
      final Path file = storage.getStorageDir().getRoot().toPath().resolve("log-mark");
      mark = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.CREATE,
          java.nio.file.StandardOpenOption.WRITE);
      mark.write(ByteBuffer.allocateDirect(MARK_DISTANCE + 4096), 0);
      mark.force(true);
      force(file.toFile().getAbsoluteFile().getParentFile(), "directory sync after the mark");
    }
    if (stateMachine != null) {
      // The probe's delay of a slow disk sits here. The second sync has to pay it as well.
      IOUtils.getFromFuture(stateMachine.data().flush(lastWrittenIndex), () -> this + "-mark");
    }
    if (PROTO_DIRECT) {
      writeDirectMark();
      return;
    }
    for (int copy = 0; copy < 2; copy++) {
      markBuffer.clear();
      markBuffer.putLong(lastWrittenIndex).putLong(System.nanoTime()).position(0);
      while (markBuffer.hasRemaining()) {
        mark.write(markBuffer, (long) copy * MARK_DISTANCE + markBuffer.position());
      }
    }
    mark.force(false);
  }

  private static final java.util.List<long[]> PROTO_STATS = new java.util.ArrayList<>();
  private static long protoPrinted = System.nanoTime();

  private static void protoStat(long before, long between, long after, long entries) {
    synchronized (PROTO_STATS) {
      PROTO_STATS.add(new long[] {(between - before) / 1000, (after - between) / 1000, entries});
      if (after - protoPrinted < 15_000_000_000L) {
        return;
      }
      final StringBuilder b = new StringBuilder("SYNCSTAT ").append(PROTO_STATS.size()).append(" syncs in ")
          .append((after - protoPrinted) / 1_000_000).append(" ms");
      final String[] names = {"entries us", "mark us", "batch"};
      for (int i = 0; i < 3; i++) {
        final int column = i;
        final long[] sorted = PROTO_STATS.stream().mapToLong(s -> s[column]).sorted().toArray();
        b.append(", ").append(names[i]).append(" p50 ").append(sorted[sorted.length / 2]).append(" p99 ")
            .append(sorted[sorted.length * 99 / 100]).append(" max ").append(sorted[sorted.length - 1]);
      }
      System.out.println(b);
      PROTO_STATS.clear();
      protoPrinted = after;
    }
  }

  private void unsafeFlushOutStream() throws IOException {
    final Timekeeper.Context logSyncTimerContext = raftLogMetrics.getSyncTimer().time();
    out.asyncFlush(flushExecutor).whenComplete((v, e) -> logSyncTimerContext.stop());
  }

  private void asyncFlushOutStream(CompletableFuture<Void> stateMachineFlush) throws IOException {
    final Timekeeper.Context logSyncTimerContext = raftLogMetrics.getSyncTimer().time();
    out.asyncFlush(flushExecutor)
        .thenCombine(stateMachineFlush, (async, sm) -> async)
        .whenComplete((v, e) -> {
          updateFlushedIndexIncreasingly(lastWrittenIndex);
          logSyncTimerContext.stop();
        });
  }

  private void flushOutStream() throws IOException {
    final long started = System.nanoTime(); // HisarDB patch (M1-24)
    try(UncheckedAutoCloseable ignored = Timekeeper.start(raftLogMetrics.getSyncTimer())) {
      out.flush();
    }
    logIfSlow("flush", out, started);
  }

  private void updateFlushedIndexIncreasingly() {
    updateFlushedIndexIncreasingly(lastWrittenIndex);
  }

  private void updateFlushedIndexIncreasingly(long index) {
    flushIndex.updateIncreasingly(index, traceIndexChange);
    postUpdateFlushedIndex(Math.toIntExact(lastWrittenIndex - index));
    writeTasks.updateIndex(index);
  }

  private void postUpdateFlushedIndex(int count) {
    pendingFlushNum = count;
    Optional.ofNullable(submitUpdateCommitEvent).ifPresent(Runnable::run);
  }

  /**
   * The following several methods (startLogSegment, rollLogSegment,
   * writeLogEntry, and truncate) are only called by SegmentedRaftLog which is
   * protected by RaftServer's lock.
   * Thus all the tasks are created and added sequentially.
   */
  void startLogSegment(long startIndex) {
    LOG.info("{}: Starting segment from index:{}", name, startIndex);
    addIOTask(new StartLogSegment(startIndex));
  }

  void rollLogSegment(LogSegment segmentToClose) {
    LOG.info("{}: Rolling segment {} to index:{}", name,
        segmentToClose.toString(), segmentToClose.getEndIndex());
    addIOTask(new FinalizeLogSegment(segmentToClose));
    addIOTask(new StartLogSegment(segmentToClose.getEndIndex() + 1));
  }

  Task writeLogEntry(LogEntryProto entry, TransactionContext context) {
    return addIOTask(new WriteLog(entry, context));
  }

  Task truncate(TruncationSegments ts, long index) {
    LOG.info("{}: Truncating segments {}, start index {}", name, ts, index);
    return addIOTask(new TruncateLog(ts, index));
  }

  void closeLogSegment(LogSegment segmentToClose) {
    LOG.info("{}: Closing segment {} to index: {}", name,
        segmentToClose.toString(), segmentToClose.getEndIndex());
    addIOTask(new FinalizeLogSegment(segmentToClose));
  }

  Task purge(TruncationSegments ts) {
    return addIOTask(new PurgeLog(ts));
  }

  private final class PurgeLog extends Task {
    private final TruncationSegments segments;

    private PurgeLog(TruncationSegments segments) {
      this.segments = segments;
    }

    @Override
    void execute() throws IOException {
      if (segments.getToDelete() != null) {
        try(UncheckedAutoCloseable ignored = raftLogMetrics.startPurgeTimer()) {
          SegmentFileInfo[] toDeletes = segments.getToDelete();
          for (int i = toDeletes.length - 1; i >= 0; i--) {
            final Path deleted = FileUtils.deleteFile(toDeletes[i].getFile(storage));
            LOG.info("{}: Purged RaftLog segment: info={}, path={}", name, toDeletes[i], deleted);
          }
        }
      }
    }

    @Override
    long getEndIndex() {
      return segments.maxEndIndex();
    }
  }

  private class WriteLog extends Task {
    private final LogEntryProto entry;
    private final CompletableFuture<?> stateMachineFuture;
    private final CompletableFuture<Long> combined;

    WriteLog(LogEntryProto entry, TransactionContext context) {
      this.entry = LogProtoUtils.removeStateMachineData(entry);
      if (this.entry == entry) {
        final StateMachineLogEntryProto proto = entry.hasStateMachineLogEntry()? entry.getStateMachineLogEntry(): null;
        if (stateMachine != null && proto != null && proto.getType() == StateMachineLogEntryProto.Type.DATASTREAM) {
          final ClientInvocationId invocationId = ClientInvocationId.valueOf(proto);
          final CompletableFuture<DataStream> removed = server.getDataStreamMap().remove(invocationId);
          this.stateMachineFuture = removed == null? stateMachine.data().link(null, entry)
              : removed.thenApply(stream -> stateMachine.data().link(stream, entry));
        } else {
          this.stateMachineFuture = null;
        }
      } else {
        try {
          // this.entry != entry iff the entry has state machine data
          this.stateMachineFuture = stateMachine.data().write(entry, context);
        } catch (Exception e) {
          LOG.error(name + ": writeStateMachineData failed for index " + entry.getIndex()
              + ", entry=" + LogProtoUtils.toLogEntryString(entry, stateMachine::toStateMachineLogEntryString), e);
          throw e;
        }
      }
      this.combined = stateMachineFuture == null? super.getFuture()
          : super.getFuture().thenCombine(stateMachineFuture, (index, stateMachineResult) -> index);
    }

    @Override
    void failed(IOException e) {
      stateMachine.event().notifyLogFailed(e, entry);
      super.failed(e);
    }

    @Override
    int getSerializedSize() {
      return LogProtoUtils.getSerializedSize(entry);
    }

    @Override
    CompletableFuture<Long> getFuture() {
      return combined;
    }

    @Override
    void done() {
      writeTasks.offerOrCompleteFuture(this);
    }

    @Override
    public void execute() throws IOException {
      if (stateMachineDataPolicy.isSync() && stateMachineFuture != null) {
        stateMachineDataPolicy.getFromFuture(stateMachineFuture, () -> this + "-writeStateMachineData");
      }

      raftLogMetrics.onRaftLogAppendEntry();
      Preconditions.assertTrue(out != null);
      Preconditions.assertTrue(lastWrittenIndex + 1 == entry.getIndex(),
          "lastWrittenIndex == %s, entry == %s", lastWrittenIndex, entry);
      out.write(entry);
      lastWrittenIndex = entry.getIndex();
      pendingFlushNum++;
      flushIfNecessary();
    }

    @Override
    long getEndIndex() {
      return entry.getIndex();
    }

    @Override
    public String toString() {
      return super.toString() + ": " + LogProtoUtils.toLogEntryString(
          entry, stateMachine == null? null: stateMachine::toStateMachineLogEntryString);
    }
  }

  private File getFile(LogSegmentStartEnd startEnd) {
    return startEnd.getFile(storage);
  }

  private class FinalizeLogSegment extends Task {
    private final long startIndex;
    private final long endIndex;
    private final long queued = System.nanoTime(); // HisarDB patch (M1-24)

    FinalizeLogSegment(LogSegment segmentToClose) {
      Preconditions.assertTrue(segmentToClose != null, "Log segment to be rolled is null");
      this.startIndex = segmentToClose.getStartIndex();
      this.endIndex = segmentToClose.getEndIndex();
    }

    @Override
    public void execute() throws IOException {
      // HisarDB patch (M1-24): the roll is logged with the time of each step, from the request to roll on.
      final long started = System.nanoTime();
      freeSegmentedRaftLogOutputStream();
      final long closed = System.nanoTime();
      long synced = closed;

      final LogSegmentStartEnd openStartEnd = LogSegmentStartEnd.valueOf(startIndex);
      final File openFile = getFile(openStartEnd);
      Preconditions.assertTrue(openFile.exists(),
          () -> name + ": File " + openFile + " to be rolled does not exist");
      if (endIndex - startIndex + 1 > 0) {
        // finalize the current open segment
        final File dstFile = getFile(LogSegmentStartEnd.valueOf(startIndex, endIndex));
        Preconditions.assertTrue(!dstFile.exists());

        // HisarDB patch (M1-22): closing the stream truncated the preallocated padding without a sync, so the truncation
        // is synced before the rename. (A failed truncation at close is only logged upstream; the restart's log check
        // then refuses the padded closed segment.)
        force(openFile, "sync after the truncation");
        synced = System.nanoTime();
        FileUtils.move(openFile, dstFile);
        LOG.info("{}: Rolled log segment from {} to {}", name, openFile, dstFile);
      } else { // delete the file of the empty segment
        final Path deleted = FileUtils.deleteFile(openFile);
        LOG.info("{}: Deleted empty RaftLog segment: startEnd={}, path={}", name, openStartEnd, deleted);
      }
      // HisarDB patch (M1-22): the rename or deletion is durable only once the directory is synced.
      final long moved = System.nanoTime();
      force(openFile.getAbsoluteFile().getParentFile(), "directory sync after the roll");
      final long done = System.nanoTime();
      LOG.info("{}: Roll of segment {}-{} took {} ms: queued {} ms, close {} ms, sync {} ms, rename {} ms,"
          + " directory sync {} ms", name, startIndex, endIndex, millis(done - queued), millis(started - queued),
          millis(closed - started), millis(synced - closed), millis(moved - synced), millis(done - moved));
      updateFlushedIndexIncreasingly();
      safeCacheEvictIndex.updateToMax(endIndex, traceIndexChange);
    }

    @Override
    void failed(IOException e) {
      // not failed for a specific log entry, but an entire segment
      stateMachine.event().notifyLogFailed(e, null);
      super.failed(e);
    }

    @Override
    long getEndIndex() {
      return endIndex;
    }

    @Override
    public String toString() {
      return super.toString() + ": " + "startIndex=" + startIndex + " endIndex=" + endIndex;
    }
  }

  // HisarDB patch (M1-22): forces a file or a directory. A rename, creation or deletion is durable only once the
  // directory that names it is synced; fsync(2) on the file alone does not promise it. A slow force is logged (M1-24).
  private void force(File path, String step) throws IOException {
    final long started = System.nanoTime();
    try (java.nio.channels.FileChannel channel =
        java.nio.channels.FileChannel.open(path.toPath(), java.nio.file.StandardOpenOption.READ)) {
      channel.force(true);
    }
    logIfSlow(step, path, started);
  }

  // HisarDB patch (M1-43): a synced copy of the first bytes of a segment. A restart removes a copy that was left over.
  private void copyStart(File source, File target, long length) throws IOException {
    final long started = System.nanoTime();
    try (java.nio.channels.FileChannel in =
        java.nio.channels.FileChannel.open(source.toPath(), java.nio.file.StandardOpenOption.READ);
        java.nio.channels.FileChannel out = java.nio.channels.FileChannel.open(target.toPath(),
            java.nio.file.StandardOpenOption.CREATE_NEW, java.nio.file.StandardOpenOption.WRITE)) {
      final ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(length, 1 << 20));
      for (long copied = 0; copied < length; ) {
        buffer.clear().limit((int) Math.min(buffer.capacity(), length - copied));
        if (in.read(buffer, copied) < 0) {
          throw new java.io.EOFException(source + " ends before the entries to keep");
        }
        buffer.flip();
        copied += buffer.remaining();
        while (buffer.hasRemaining()) {
          out.write(buffer);
        }
      }
      out.force(true);
    }
    logIfSlow("copy of the kept entries", source, started);
  }

  // HisarDB patch (M1-24)
  private void logIfSlow(String step, Object target, long startNanos) {
    final long nanos = System.nanoTime() - startNanos;
    if (nanos >= SLOW_STEP_NANOS) {
      LOG.warn("{}: slow {} of {}: {} ms ({} tasks queued)", name, step, target, millis(nanos), queue.getNumElements());
    }
  }

  // HisarDB patch (M1-24)
  private static long millis(long nanos) {
    return TimeUnit.NANOSECONDS.toMillis(nanos);
  }

  private class StartLogSegment extends Task {
    private final long newStartIndex;

    StartLogSegment(long newStartIndex) {
      this.newStartIndex = newStartIndex;
    }

    @Override
    void execute() throws IOException {
      final File openFile = getFile(LogSegmentStartEnd.valueOf(newStartIndex));
      Preconditions.assertTrue(!openFile.exists(), "open file %s exists for %s",
          openFile, name);
      Preconditions.assertTrue(pendingFlushNum == 0);
      final long started = System.nanoTime(); // HisarDB patch (M1-24)
      allocateSegmentedRaftLogOutputStream(openFile, false);
      logIfSlow("creation", openFile, started);
      Preconditions.assertTrue(openFile.exists(), "Failed to create file %s for %s",
          openFile.getAbsolutePath(), name);
      // HisarDB patch (M1-22): the new segment's name must be durable before its first entry is acknowledged. The
      // WriteLog that follows syncs the entries, not the directory entry.
      force(openFile.getAbsoluteFile().getParentFile(), "directory sync after the creation");
      LOG.info("{}: created new log segment {}", name, openFile);
    }

    @Override
    long getEndIndex() {
      return newStartIndex;
    }

    // HisarDB patch (M1-22): the new segment, or its directory entry, may not be durable; report it at once rather than
    // at the next write.
    @Override
    void failed(IOException e) {
      if (stateMachine != null) {
        stateMachine.event().notifyLogFailed(e, null);
      }
      super.failed(e);
    }
  }

  private class TruncateLog extends Task {
    private final TruncationSegments segments;
    private CompletableFuture<Void> stateMachineFuture = null;

    TruncateLog(TruncationSegments ts, long index) {
      this.segments = ts;
      if (stateMachine != null) {
        // TruncateLog and WriteLog instance is created while taking a RaftLog write lock.
        // StateMachine call is made inside the constructor so that it is lock
        // protected. This is to make sure that stateMachine can determine which
        // indexes to truncate as stateMachine calls would happen in the sequence
        // of log operations.
        stateMachineFuture = stateMachine.data().truncate(index);
      }
    }

    @Override
    void execute() throws IOException {
      freeSegmentedRaftLogOutputStream();

      if (segments.getToDelete() != null && segments.getToDelete().length > 0) {
        long minStart = segments.getToDelete()[0].getStartIndex();
        for (SegmentFileInfo del : segments.getToDelete()) {
          final File delFile = del.getFile(storage);
          Preconditions.assertTrue(delFile.exists(),
              "File %s to be deleted does not exist", delFile);
          final Path deleted = FileUtils.deleteFile(delFile);
          LOG.info("{}: Deleted RaftLog segment for {}: path={}", name, segments.getReason(), deleted);
          // HisarDB patch (M1-22, M1-43): the segments go from the last one down, and a power loss must not undo a
          // deletion next to a later one: the restart would refuse the gap, or the overlap with a later segment.
          force(delFile.getAbsoluteFile().getParentFile(), "directory sync after the deletion");
          minStart = Math.min(minStart, del.getStartIndex());
        }
        if (segments.getToTruncate() == null) {
          lastWrittenIndex = minStart - 1;
        }
      }

      if (segments.getToTruncate() != null) {
        File fileToTruncate = segments.getToTruncate().getFile(storage);
        Preconditions.assertTrue(fileToTruncate.exists(),
            "File %s to be truncated does not exist", fileToTruncate);
        // HisarDB patch (M1-43): the name of a closed segment says where it ends, so a process that stopped between the
        // truncation and the rename below left a segment that no restart accepts. An open segment may end anywhere.
        // It is not shortened in place either: the file system zeroes the rest of the last block and may write that
        // block before the new length, so a power loss could leave zeros in front of old entries.
        if (!segments.getToTruncate().isOpen()) {
          final File open = LogSegmentStartEnd.valueOf(segments.getToTruncate().getStartIndex()).getFile(storage);
          Preconditions.assertTrue(!open.exists(), "Open segment file %s already exists", open);
          FileUtils.move(fileToTruncate, open);
          force(open.getAbsoluteFile().getParentFile(), "directory sync before the truncation");
          fileToTruncate = open;
        }
        // HisarDB patch (M1-22): the truncation must be durable before any entry appended after it is acknowledged.
        final File kept = new File(fileToTruncate.getPath() + ".copy");
        copyStart(fileToTruncate, kept, segments.getToTruncate().getTargetLength());
        java.nio.file.Files.move(kept.toPath(), fileToTruncate.toPath(),
            java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        force(fileToTruncate.getAbsoluteFile().getParentFile(), "directory sync after the copy");

        // rename the file
        final File dstFile = segments.getToTruncate().getNewFile(storage);
        Preconditions.assertTrue(!dstFile.exists(),
            "Truncated file %s already exists ", dstFile);
        FileUtils.move(fileToTruncate, dstFile);
        LOG.info("{}: Truncated log file {} to length {} and moved it to {}", name,
            fileToTruncate, segments.getToTruncate().getTargetLength(), dstFile);

        // HisarDB patch (M1-22): the rename is durable only once the directory is synced. Without it a power loss could
        // undo it next to a durable later segment, and the restart would refuse two open segments.
        force(dstFile.getAbsoluteFile().getParentFile(), "directory sync after the truncation");

        // update lastWrittenIndex
        lastWrittenIndex = segments.getToTruncate().getNewEndIndex();
      }

      if (stateMachineFuture != null) {
        IOUtils.getFromFuture(stateMachineFuture, () -> this + "-truncateStateMachineData");
      }
      flushIndex.setUnconditionally(lastWrittenIndex, infoIndexChange);
      safeCacheEvictIndex.setUnconditionally(lastWrittenIndex, infoIndexChange);
      postUpdateFlushedIndex(0);
    }

    @Override
    long getEndIndex() {
      if (segments.getToTruncate() != null) {
        return segments.getToTruncate().getNewEndIndex();
      } else if (segments.getToDelete().length > 0) {
        return segments.getToDelete()[segments.getToDelete().length - 1].getEndIndex();
      }
      return RaftLog.INVALID_LOG_INDEX;
    }

    // HisarDB patch (M1-22): a failed truncation leaves the segment files in an unknown state.
    @Override
    void failed(IOException e) {
      if (stateMachine != null) {
        stateMachine.event().notifyLogFailed(e, null);
      }
      super.failed(e);
    }

    @Override
    public String toString() {
      return super.toString() + ": " + segments;
    }
  }

  long getFlushIndex() {
    return flushIndex.get();
  }

  long getSafeCacheEvictIndex() {
    return safeCacheEvictIndex.get();
  }

  private void freeSegmentedRaftLogOutputStream() {
    IOUtils.cleanup(LOG, out);
    out = null;
    Preconditions.assertTrue(writeBuffer.position() == 0);
  }

  private void allocateSegmentedRaftLogOutputStream(File file, boolean append) throws IOException {
    Preconditions.assertNull(out, "out");
    Preconditions.assertSame(0, writeBuffer.position(), "writeBuffer.position()");
    out = new SegmentedRaftLogOutputStream(file, append, segmentMaxSize,
        preallocatedSize, writeBuffer);
  }
}
