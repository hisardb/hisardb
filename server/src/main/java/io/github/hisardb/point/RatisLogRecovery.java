package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.READ;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto.Type;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.ratis.util.SizeInBytes;

/** Checks the pinned Ratis 3.2.1 no-snapshot layout before RECOVER can change it. */
final class RatisLogRecovery {
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-(\\d+))");
    private static final Set<String> GROUP_FILES = Set.of(RaftStorageDirectory.CURRENT_DIR_NAME,
            RaftStorageDirectory.STATE_MACHINE_DIR_NAME, RaftStorageDirectory.TMP_DIR_NAME, "in_use.lock",
            LogMark.FILE_NAME);
    private static final long MAX_CONFIGURATION_BYTES = 1_048_576;
    private static final long MAX_METADATA_BYTES = 65_536;

    private static final System.Logger LOG = System.getLogger(RatisLogRecovery.class.getName());

    private RatisLogRecovery() {}

    static long verify(Path raft, RaftGroup group, com.google.protobuf.ByteString incarnation,
            SizeInBytes maxEntrySize, List<PointRecoveryWitness.Position> witnesses) throws IOException {
        return verify(raft, group, incarnation, maxEntrySize, witnesses, null);
    }

    /**
     * Checks the retained log before Ratis can change it. Without a {@code base} the log must be complete from the
     * first entry. With a published base, a purge may have removed a prefix: the retained segments must then start at
     * or before the entry after the base, and a purged configuration entry or witness is accepted only when the base
     * covers it. The entry at the base itself can no longer be compared when it was purged. Only the monotonic term
     * ordering of the entries that follow it is checked then.
     */
    static long verify(Path raft, RaftGroup group, com.google.protobuf.ByteString incarnation,
            SizeInBytes maxEntrySize, List<PointRecoveryWitness.Position> witnesses,
            PointRecoveryWitness.Position base) throws IOException {
        return verify(raft, group, incarnation, maxEntrySize, witnesses, base, List.of()).replayThroughIndex();
    }

    /**
     * What a restart accepted. {@code replayThroughIndex} is the serving fence. {@code coveredSegments} are the
     * retained segments when an installed base replaces the log, highest first; empty otherwise. It does if it lies
     * beyond the log, or if the log holds another term at the base, so that its entries from there on are uncommitted.
     * {@code matched} are the distinct witnesses that the retained log holds at their terms, by index: every witness
     * except those the base covers below the retained log, or up to the base when the base replaces the log.
     * {@code logEnd} is the last entry of the log, or null if it holds none, and {@code base} the published base or null.
     */
    record Accepted(long replayThroughIndex, List<Path> coveredSegments, List<PointRecoveryWitness.Position> matched,
            PointRecoveryWitness.Position logEnd, PointRecoveryWitness.Position base) {
        Accepted {
            coveredSegments = List.copyOf(coveredSegments);
            matched = List.copyOf(matched);
        }
    }

    /** Entries that were synced are gone. A base that reaches {@code needed} would cover the loss (M1-51). */
    static final class MarkNotReached extends StorageErrors.CheckFailed {
        private final long needed;

        MarkNotReached(String message, long needed) {
            super(message);
            this.needed = needed;
        }

        long needed() {
            return needed;
        }
    }

    /**
     * Like the variant above. {@code installed} are the positions of an {@link InstallRecord}: a base at exactly one
     * of them may lie beyond the end of the retained log or contradict its term there, because a follower install
     * published it before Ratis moved the log. Any other such base is refused.
     */
    static Accepted verify(Path raft, RaftGroup group, com.google.protobuf.ByteString incarnation,
            SizeInBytes maxEntrySize, List<PointRecoveryWitness.Position> witnesses,
            PointRecoveryWitness.Position base, List<PointRecoveryWitness.Position> installed) throws IOException {
        return verify(raft, group, incarnation, maxEntrySize, witnesses, base, installed, null);
    }

    /**
     * Like the variant above. {@code rebuilt} is the base that a rebuild from a peer brought in, from its durable
     * record (ADR 0011 decision 7), or null. Only that exact base may lie beyond the retained log with a term above the
     * persisted Raft term; the normal restart and the install keep the rule.
     */
    static Accepted verify(Path raft, RaftGroup group, com.google.protobuf.ByteString incarnation,
            SizeInBytes maxEntrySize, List<PointRecoveryWitness.Position> witnesses,
            PointRecoveryWitness.Position base, List<PointRecoveryWitness.Position> installed,
            PointRecoveryWitness.Position rebuilt) throws IOException {
        return verify(raft, group, incarnation, null, maxEntrySize, witnesses, base, installed, rebuilt);
    }

    /** Like the variant above, for a group that owns {@code ownership}: every command must be one of it. */
    static Accepted verify(Path raft, RaftGroup group, com.google.protobuf.ByteString incarnation,
            Ownership ownership, SizeInBytes maxEntrySize, List<PointRecoveryWitness.Position> witnesses,
            PointRecoveryWitness.Position base, List<PointRecoveryWitness.Position> installed,
            PointRecoveryWitness.Position rebuilt) throws IOException {
        requireDirectory(raft);
        Path groupDir = raft.resolve(group.getGroupId().getUuid().toString());
        requireDirectory(groupDir);
        try (var entries = Files.list(raft)) {
            if (entries.anyMatch(path -> !path.equals(groupDir))) {
                throw new StorageErrors.CheckFailed("Raft storage contains an unexpected group directory");
            }
        }
        try (var entries = Files.list(groupDir)) {
            if (entries.anyMatch(path -> !GROUP_FILES.contains(path.getFileName().toString()))) {
                throw new StorageErrors.CheckFailed("Unexpected file in the Raft group directory");
            }
        }
        requireNoSnapshot(groupDir, RaftStorageDirectory.STATE_MACHINE_DIR_NAME);
        requireNoSnapshot(groupDir, RaftStorageDirectory.TMP_DIR_NAME);
        if (!Files.isRegularFile(groupDir.resolve(LogMark.FILE_NAME), NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("The mark of the synced Raft log is missing");
        }
        LogMark.Copies mark = LogMark.read(groupDir);
        if (!mark.readable()) {
            throw new StorageErrors.CheckFailed("The mark of the synced Raft log is damaged: " + mark);
        }
        Path raftLock = groupDir.resolve("in_use.lock");
        if (!Files.notExists(raftLock, NOFOLLOW_LINKS) && !Files.isRegularFile(raftLock, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Invalid Raft storage lock file");
        }

        Path current = groupDir.resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
        requireDirectory(current);
        long hardTerm = readHardTerm(current.resolve("raft-meta"), group);
        Path configurationFile = current.resolve("raft-meta.conf");
        requireBoundedFile(configurationFile, MAX_CONFIGURATION_BYTES);
        LogEntryProto configuration = LogEntryProto.parseFrom(Files.readAllBytes(configurationFile));
        Set<RaftPeerProto> voters = group.getPeers().stream().map(RaftPeer::getRaftPeerProto)
                .collect(Collectors.toUnmodifiableSet());
        if (!configuration.hasConfigurationEntry()
                || !matchesFixedVoters(configuration.getConfigurationEntry(), voters)) {
            throw new StorageErrors.CheckFailed("Persisted Raft configuration differs from the fixed voter group");
        }

        var pendingWitnesses = new HashMap<Long, Long>();
        long lastWitnessIndex = -1;
        for (var witness : witnesses) {
            Long previous = pendingWitnesses.putIfAbsent(witness.index(), witness.term());
            if (witness.index() < 0 || witness.term() <= 0 || (previous != null && previous != witness.term())) {
                throw new StorageErrors.CheckFailed("Point recovery witnesses contradict one another");
            }
            lastWitnessIndex = Math.max(lastWitnessIndex, witness.index());
        }
        boolean installedBase = base != null && installed.contains(base);
        if (installedBase && pendingWitnesses.getOrDefault(base.index(), base.term()) != base.term()) {
            throw new StorageErrors.CheckFailed("Point recovery witnesses contradict the installed base");
        }
        var prefix = new Prefix(hardTerm, configuration, voters, incarnation, ownership, pendingWitnesses,
                installedBase ? base : null);
        prefix.markedTerms.put(mark.first().index(), 0L);
        prefix.markedTerms.put(mark.second().index(), 0L);
        long firstStart = 0;
        var segments = new ArrayList<Segment>();
        try (var entries = Files.newDirectoryStream(current)) {
            for (Path file : entries) {
                String name = file.getFileName().toString();
                if (!Files.isRegularFile(file, NOFOLLOW_LINKS)) {
                    throw new StorageErrors.CheckFailed("Invalid file in Raft log directory: " + name);
                }
                var matcher = SEGMENT.matcher(name);
                if (matcher.matches()) {
                    boolean open = matcher.group(1) != null;
                    long start = Long.parseLong(matcher.group(open ? 1 : 2));
                    long end = open ? -1 : Long.parseLong(matcher.group(3));
                    segments.add(new Segment(file, start, end, open, holdsHeader(file, open)));
                } else if (!name.equals("raft-meta") && !name.equals("raft-meta.conf")
                        && !name.equals("raft-meta.tmp") && !name.equals("raft-meta.conf.tmp")) {
                    throw new StorageErrors.CheckFailed("Unexpected file in Raft log directory: " + name);
                }
            }
            segments.sort(Comparator.comparingLong(Segment::start));
            if (!segments.isEmpty() && segments.getFirst().start() != 0) {
                firstStart = segments.getFirst().start();
                if (base == null) {
                    throw new StorageErrors.CheckFailed(
                            "The retained Raft log starts after the first entry and no base covers it");
                }
                if (firstStart > base.index() + 1) {
                    throw new StorageErrors.CheckFailed("The retained Raft log leaves a gap after the published base");
                }
                prefix.startAt(firstStart, firstStart == base.index() + 1 ? base.term() : 0);
            }
            for (var segment : segments) {
                prefix.scan(segment, maxEntrySize);
            }
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        } catch (RuntimeException failure) {
            throw new StorageErrors.CheckFailed("Invalid retained Raft segment", failure);
        }
        for (var copy : List.of(mark.first(), mark.second())) {
            requireReached(copy, prefix, segments.isEmpty(), base);
        }
        // A published base beyond the last retained entry: an install published it and the process stopped before
        // Ratis moved the log, or after Ratis purged the log but before new entries arrived. The base holds a
        // committed prefix, so every retained entry is below it: committed ones are in the base, the others are
        // uncommitted and may conflict with it, even with a newer term, and are discarded as Raft discards a log
        // that does not match an installed snapshot. The entry at the base cannot be compared, so its term is only
        // bounded by the persisted Raft term: the install refuses an offer whose term is above the local term.
        long lastRetained = prefix.nextIndex - 1;
        boolean contradicts = prefix.contradictedFrom < Long.MAX_VALUE;
        if (contradicts) {
            // Ratis applies an entry, and writes its configuration file from one, only once it is committed. A
            // committed entry at or after the contradiction means that two histories were committed.
            String committed = lastWitnessIndex > base.index() ? "an applied position after the base"
                    : prefix.metadataCommitIndex >= prefix.contradictedFrom ? "the commit index in the log"
                    : configuration.getTerm() != 0 && configuration.getIndex() >= prefix.contradictedFrom
                            ? "the applied configuration" : null;
            if (committed != null) {
                throw new StorageErrors.CheckFailed("The retained Raft log holds committed entries that contradict the "
                        + "installed base " + base + ", by " + committed);
            }
        }
        // The same holds when the log reaches the base but has another term there, or at an earlier committed position
        // (M1-35). That entry and every later one were then never committed: the tail of a leader that was cut off. It
        // goes with the rest.
        boolean baseAhead = installedBase && (lastRetained < base.index() || contradicts);
        if (baseAhead && base.term() > hardTerm && !base.equals(rebuilt)) {
            throw new StorageErrors.CheckFailed("The published base term is above the persisted Raft term");
        }
        // Ratis 3.2.1 also persists the configuration that a leader's install notification carries, at every
        // answered notification. The leader builds that entry from its own configuration without a term, at the
        // index of its latest configuration entry, which after a leader change lies beyond this follower's log. Such
        // a file says nothing about this follower's log; its voters were checked above. The file that
        // FirstStart writes has no term either.
        boolean fromNotification = configuration.getTerm() == 0;
        if (!prefix.matchedConfiguration && !fromNotification) {
            // A purged configuration entry is acceptable only when the base already covers it. The persisted
            // configuration file was checked against the fixed voters above.
            boolean covered = base != null && configuration.getIndex() <= base.index()
                    && (baseAhead || (firstStart > 0 && configuration.getIndex() < firstStart));
            if (!covered) {
                throw new StorageErrors.CheckFailed(
                        "Persisted Raft configuration is missing from the contiguous retained log");
            }
        }
        // Positions below the retained log are covered by the base, never by the log.
        final long retainedFrom = firstStart;
        java.util.function.LongPredicate coveredByBase = baseAhead ? index -> index <= base.index()
                : firstStart > 0 ? index -> index < retainedFrom && index <= base.index() : index -> false;
        pendingWitnesses.keySet().removeIf(coveredByBase::test);
        if (!pendingWitnesses.isEmpty()) {
            throw new StorageErrors.CheckFailed("Retained Raft log is missing a durably applied point position");
        }
        // This is a serving fence. Only RaftLogBase.open and live Raft consensus
        // establish the commit index from which the fresh store can apply entries.
        // The entry that a notification's configuration names may never commit. If the leader that sent it is lost, the
        // group's log can end below that index, and a fence there would refuse every request for good (M1-35).
        long fence = Math.max(lastWitnessIndex,
                Math.max(prefix.metadataCommitIndex, fromNotification ? -1 : configuration.getIndex()));
        var coveredSegments = new ArrayList<Path>();
        if (baseAhead) {
            for (var segment : segments.reversed()) {
                coveredSegments.add(segment.path());
            }
        }
        var matched = witnesses.stream().filter(witness -> !coveredByBase.test(witness.index())).distinct()
                .sorted(Comparator.comparingLong(PointRecoveryWitness.Position::index)).toList();
        return new Accepted(fence, coveredSegments, matched, prefix.lastEntry, base);
    }

    /**
     * The log must hold everything up to the mark, or the base must cover it (M1-51). A log that ends before it lost
     * entries that this voter may have acknowledged, even if nothing looks damaged: lost entries can read as unused
     * space. Only a truncation that was under way explains a shorter log. It deletes whole segments and replaces a
     * shortened one at once, so the last segment then ends right after its last entry. A segment that lost its tail
     * still has its length.
     *
     * <p>Each copy of the mark is checked. If they differ, the power failed while the mark was written. The log was
     * synced by then, and nothing in it is damaged here: {@link #cutTornTail} cuts only with equal copies, and the scan
     * refuses any other damage.
     */
    private static void requireReached(LogMark.Value mark, Prefix prefix, boolean empty,
            PointRecoveryWitness.Position base) throws StorageErrors.CheckFailed {
        long index = mark.index();
        boolean reached = index == -1 || (mark.term() != 0 && prefix.markedTerms.get(index) == mark.term())
                || (base != null && (base.index() > index
                        || (base.index() == index && (mark.term() == 0 || base.term() == mark.term()))));
        boolean cutShort = mark.truncating() && (empty || prefix.endsExactly)
                && (prefix.nextIndex - 1 >= mark.low() || (base != null && base.index() >= mark.low()));
        if (!reached && !cutShort) {
            throw new MarkNotReached("The retained Raft log ends at " + prefix.lastEntry
                    + " and does not hold what was synced: " + mark + ", published base " + base,
                    mark.truncating() && (empty || prefix.endsExactly) ? mark.low()
                            // The entry was replaced in a later term, so it never committed. A later base covers that.
                            : base != null && base.index() == index && base.term() > mark.term() ? index + 1 : index);
        }
    }

    /**
     * The first index of the retained Raft log, from the segment names alone, or -1 when the log holds no segment. It
     * reads nothing else and checks nothing: {@link #verify} does.
     */
    static long firstRetainedIndex(Path raft, RaftGroup group) throws IOException {
        Path current = raft.resolve(group.getGroupId().getUuid().toString())
                .resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
        long first = -1;
        try (var entries = Files.newDirectoryStream(current)) {
            for (Path file : entries) {
                var matcher = SEGMENT.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    long start = Long.parseLong(matcher.group(matcher.group(1) != null ? 1 : 2));
                    first = first < 0 ? start : Math.min(first, start);
                }
            }
        }
        return first;
    }

    /**
     * Removes the segments that an installed base replaces. Ratis 3.2.1 purges only closed
     * segments when it opens a log that ends below the snapshot, so an open segment below the base would stay and the
     * entry after the base could not be appended to it: the follower would never catch up. Every removed entry is
     * below the published base, which verify accepted and restart restored, so this is the purge Ratis applies after
     * a completed install, or belongs to an uncommitted tail that contradicts the base. Removal runs from the highest
     * segment down and syncs the directory after each one, so a stop or host crash in between leaves a shorter
     * contiguous prefix, which a later restart accepts and removes again.
     *
     * <p>Then it writes the mark for the last entry that the log or the base holds, always and in both copies: after a
     * sync of the mark that failed, the page cache can show a mark that the device never received (M1-51). If the log
     * reaches beyond the base that replaces it, the mark first says that everything behind the base may go.
     */
    static void settle(Path raft, RaftGroup group, Accepted accepted) throws IOException {
        var end = accepted.logEnd();
        var base = accepted.base();
        try (var mark = LogMark.open(raft.resolve(group.getGroupId().getUuid().toString()))) {
            if (!accepted.coveredSegments().isEmpty()) {
                if (end != null && end.index() > base.index()) {
                    mark.write(end.index(), end.term(), base.index());
                } else {
                    mark.write(base.index(), 0, LogMark.NO_TRUNCATION);
                }
                for (Path segment : accepted.coveredSegments()) {
                    Files.delete(segment);
                    force(segment.getParent());
                }
                end = null;
            }
            if (end != null && (base == null || end.index() >= base.index())) {
                mark.write(end.index(), end.term(), LogMark.NO_TRUNCATION);
            } else {
                mark.write(base == null ? -1 : base.index(), 0, LogMark.NO_TRUNCATION);
            }
        }
    }

    /**
     * Cuts the open segment before its first damaged entry, if that entry was provably never acknowledged (M1-51). A
     * power loss during a sync can leave any part of the entries that the sync covered. The mark is synced after them and
     * before the voter acknowledges any of them, so an entry behind the mark was not acknowledged. The proof needs both
     * copies of the mark, equal and without a truncation under way. Everything else stays as it is, and {@link #verify}
     * decides about it.
     *
     * <p>Only a wrong length, a wrong checksum, or bytes behind the end of the entries count as damage. An intact entry
     * that contradicts the log does not, and an error while reading fails the start. Intact entries behind the damaged one
     * go with it. {@link #syncRetained} must have run.
     */
    static void cutTornTail(Path raft, RaftGroup group, SizeInBytes maxEntrySize) throws IOException {
        Path groupDir = raft.resolve(group.getGroupId().getUuid().toString());
        Path current = groupDir.resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
        if (!Files.isRegularFile(groupDir.resolve(LogMark.FILE_NAME), NOFOLLOW_LINKS)) {
            return;
        }
        LogMark.Copies mark = LogMark.read(groupDir);
        if (!mark.equal() || mark.first().truncating()) {
            return;
        }
        Path open = null;
        long start = -1;
        try (var entries = Files.newDirectoryStream(current)) {
            for (Path file : entries) {
                var matcher = SEGMENT.matcher(file.getFileName().toString());
                if (matcher.matches() && matcher.group(1) != null) {
                    if (open != null) {
                        return;
                    }
                    open = file;
                    start = Long.parseLong(matcher.group(1));
                }
            }
        }
        if (open == null) {
            return;
        }
        var damage = firstDamage(open, start, maxEntrySize);
        if (damage == null || damage.index() <= mark.first().index()) {
            return;
        }
        LOG.log(System.Logger.Level.WARNING, "The Raft log segment " + open + " is damaged from entry " + damage.index()
                + " on, at byte " + damage.offset() + ". This voter never acknowledged that entry: its last synced one is "
                + mark.first().index() + " in term " + mark.first().term() + ". The log is cut there.");
        shorten(open, damage.offset());
        force(current);
    }

    /** The first entry of a segment that cannot be read, and where it starts. */
    private record Damage(long index, long offset) {}

    /** Null if the segment is undamaged, or if it is wrong in a way that no interrupted write explains. */
    private static Damage firstDamage(Path segment, long start, SizeInBytes maxEntrySize) throws IOException {
        long offset = SegmentedRaftLogFormat.getHeaderLength();
        long index = start;
        try (var input = new java.io.DataInputStream(new java.io.BufferedInputStream(Files.newInputStream(segment)))) {
            byte[] header = input.readNBytes((int) offset);
            if (SegmentedRaftLogFormat.matchHeader(header, 0, header.length) != offset) {
                return null;
            }
            while (true) {
                int first = input.read();
                if (first < 0) {
                    return null;
                }
                if (SegmentedRaftLogFormat.isTerminator((byte) first)) {
                    return holdsOnlyPadding(input) ? null : new Damage(index, offset);
                }
                // An entry is its size as a varint, its bytes, and the checksum of both.
                byte[] size = new byte[5];
                size[0] = (byte) first;
                int sizeBytes = 1;
                long length = first & 0x7F;
                while (size[sizeBytes - 1] < 0) {
                    int next = sizeBytes == size.length ? -1 : input.read();
                    if (next < 0) {
                        return new Damage(index, offset);
                    }
                    length |= (long) (next & 0x7F) << (7 * sizeBytes);
                    size[sizeBytes++] = (byte) next;
                }
                if (length > maxEntrySize.getSize()) {
                    return new Damage(index, offset);
                }
                byte[] entry = input.readNBytes((int) length);
                byte[] stored = input.readNBytes(Integer.BYTES);
                var checksum = new java.util.zip.CRC32C();
                checksum.update(size, 0, sizeBytes);
                checksum.update(entry);
                if (entry.length < length || stored.length < Integer.BYTES
                        || java.nio.ByteBuffer.wrap(stored).getInt() != (int) checksum.getValue()) {
                    return new Damage(index, offset);
                }
                try {
                    if (LogEntryProto.parseFrom(entry).getIndex() != index) {
                        return null;
                    }
                } catch (org.apache.ratis.thirdparty.com.google.protobuf.InvalidProtocolBufferException foreign) {
                    return null;
                }
                offset += sizeBytes + length + Integer.BYTES;
                index++;
            }
        }
    }

    private static boolean holdsOnlyPadding(java.io.InputStream input) throws IOException {
        byte[] buffer = new byte[8192];
        for (int read; (read = input.read(buffer)) != -1; ) {
            if (!SegmentedRaftLogFormat.isTerminator(buffer, 0, read)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Replaces the segment by a synced copy of its first bytes. The caller syncs the directory. Without room for a copy
     * the segment is shortened in place. A power loss can then leave damage only where it was, behind the mark, and the
     * next start cuts it again.
     */
    private static void shorten(Path segment, long length) throws IOException {
        Path copy = segment.resolveSibling(segment.getFileName() + COPY_SUFFIX);
        try {
            copyAndSync(segment, copy, length);
        } catch (IOException failure) {
            Files.deleteIfExists(copy);
            if (StorageErrors.classify(failure) != StorageErrors.Kind.OUT_OF_SPACE) {
                throw failure;
            }
            try (var channel = FileChannel.open(segment, java.nio.file.StandardOpenOption.WRITE)) {
                channel.truncate(length);
                channel.force(true);
            }
            return;
        }
        Files.move(copy, segment, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    /**
     * Syncs every file of the retained Raft log and the directories that name them, before {@link #verify} reads them
     * and before Ratis opens the log (M1-19). Ratis 3.2.1 starts its log worker with the flush index at the last entry
     * it finds, without a sync ({@code SegmentedRaftLogWorker.start}, reported as RATIS-2889). After a kill, the page
     * cache may still hold entries the previous process wrote but did not sync, for example while its sync was in
     * progress. Ratis would count them as flushed: the voter would acknowledge them, and the leader could commit them,
     * while a power loss could still drop them. A sync error fails the start.
     *
     * <p>A sync alone is not enough after a sync that failed (M1-20). Linux marks the pages of a failed writeback clean
     * and keeps their content in the page cache, so a later sync on a new descriptor succeeds without writing them: a
     * voter restarted on the same kernel would read entries the device never received and count them as flushed. The
     * writes that wait are synced before any other task (pinned in {@link RatisPointNode#properties}), and a failed sync
     * fails stop before Ratis closes the segment, so only an open segment can hold such pages. A checkpoint install is
     * no exception (M1-30): the writes queued before it ends are synced or fail stop. Ratis then ignores a failure of
     * closing the segment that the base covers, but its entries are synced by then.
     *
     * <p>So each open segment is first copied to a new file, which is synced and then renamed over it. What the device
     * then holds is what the voter reads. Rewriting the segment in place is not enough (M1-31): after a failed sync that
     * had to allocate blocks, the kernel can write such a page again, sync it successfully, and still not return it
     * after a power loss. A new file shares no page or block with the old one. A crash leaves the old segment, or both
     * files, and the next start removes the copy. Failed pages that the kernel evicted before the restart can leave zeros
     * inside or before entries: the log check refuses such a segment, as after a power loss during an append.
     */
    static void syncRetained(Path raft, RaftGroup group) throws IOException {
        requireDirectory(raft);
        Path groupDir = raft.resolve(group.getGroupId().getUuid().toString());
        requireDirectory(groupDir);
        Path current = groupDir.resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
        requireDirectory(current);
        var files = new ArrayList<Path>();
        try (var entries = Files.newDirectoryStream(current)) {
            for (Path file : entries) {
                if (Files.isRegularFile(file, NOFOLLOW_LINKS)) {
                    files.add(file);
                }
            }
        }
        for (Path file : files) {
            String name = file.getFileName().toString();
            if (name.endsWith(COPY_SUFFIX)
                    && isOpenSegment(name.substring(0, name.length() - COPY_SUFFIX.length()))) {
                Files.deleteIfExists(file);
            } else if (isOpenSegment(name)) {
                replaceWithCopy(file);
            } else {
                force(file);
            }
        }
        force(current);
        force(groupDir);
        force(raft);
    }

    /** What an interrupted start can leave of an open segment's copy. Ratis and the log check know no such name. */
    static final String COPY_SUFFIX = ".copy";
    private static final int COPY_CHUNK = 1 << 20;

    private static boolean isOpenSegment(String name) {
        var matcher = SEGMENT.matcher(name);
        return matcher.matches() && matcher.group(1) != null;
    }

    /**
     * Replaces {@code file} by a synced copy of what the page cache shows. The caller syncs the directory. A volume
     * without room for the copy must not refuse every restart, because a restart also frees space. The segment then
     * stays if the device returns the same bytes as the page cache, and otherwise the start fails.
     */
    private static void replaceWithCopy(Path file) throws IOException {
        Path copy = file.resolveSibling(file.getFileName() + COPY_SUFFIX);
        // A leftover may be listed after its segment.
        Files.deleteIfExists(copy);
        try {
            copyAndSync(file, copy, Files.size(file));
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(copy);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            if (StorageErrors.classify(failure) != StorageErrors.Kind.OUT_OF_SPACE) {
                throw failure;
            }
            try {
                force(file);
                if (!deviceHoldsWhatTheCacheShows(file)) {
                    throw failure;
                }
            } catch (IOException comparison) {
                // The operator needs the reason that a comparison was needed at all.
                if (comparison != failure) {
                    failure.addSuppressed(comparison);
                }
                throw failure;
            }
            LOG.log(System.Logger.Level.WARNING, "No room to copy the Raft log segment " + file.getFileName()
                    + " at start. The device holds what it shows, so it stays as it is.");
            return;
        }
        Files.move(copy, file, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    /**
     * Reads and writes the first {@code size} bytes. {@code Files.copy} and {@code transferTo} may let the filesystem share the blocks of
     * the source, which are the ones that cannot be trusted.
     */
    private static void copyAndSync(Path file, Path copy, long size) throws IOException {
        try (var source = FileChannel.open(file, READ);
                var target = FileChannel.open(copy, java.nio.file.StandardOpenOption.CREATE_NEW,
                        java.nio.file.StandardOpenOption.WRITE)) {
            var buffer = java.nio.ByteBuffer.allocate(COPY_CHUNK);
            for (long position = 0; position < size; position += buffer.limit()) {
                buffer.clear().limit((int) Math.min(COPY_CHUNK, size - position));
                readFully(source, buffer, position, file);
                buffer.flip();
                while (buffer.hasRemaining()) {
                    target.write(buffer, position + buffer.position());
                }
            }
            target.force(true);
        }
    }

    /**
     * Filesystems whose direct reads the disk fault tests saw bypass the page cache. Others accept the option and may
     * still answer from the cache (Btrfs with compression, older OpenZFS), and the cache would be compared with itself.
     * So does ext4 for a file without support for direct reads, such as one in an encrypted directory (fscrypt), which
     * this cannot see.
     */
    private static final Set<String> DIRECT_READS = Set.of("ext4", "xfs");

    /**
     * Compares the file as the page cache shows it with a read that bypasses the cache. False if that is not possible.
     * Zeros also match blocks that the device has not marked as written. That is enough for entries, whose checksum and
     * content are not all zeros in a block, and Ratis cuts the padding after them when it loads the segment.
     */
    private static boolean deviceHoldsWhatTheCacheShows(Path file) throws IOException {
        if (!DIRECT_READS.contains(Files.getFileStore(file).type())) {
            return false;
        }
        int block = Math.toIntExact(Files.getFileStore(file).getBlockSize());
        var cached = java.nio.ByteBuffer.allocate(COPY_CHUNK);
        // Direct reads need an aligned buffer and whole blocks, also at the end of the file.
        var direct = java.nio.ByteBuffer.allocateDirect(COPY_CHUNK + 2 * block).alignedSlice(block);
        try (var source = FileChannel.open(file, READ);
                var device = FileChannel.open(file, READ, com.sun.nio.file.ExtendedOpenOption.DIRECT)) {
            long size = source.size();
            for (long position = 0; position < size; position += cached.limit()) {
                int length = (int) Math.min(COPY_CHUNK, size - position);
                cached.clear().limit(length);
                readFully(source, cached, position, file);
                direct.clear().limit((length + block - 1) / block * block);
                while (direct.position() < length && direct.position() % block == 0
                        && device.read(direct, position + direct.position()) > 0) {
                    // A short read ends at the end of the file.
                }
                if (direct.position() < length || !cached.flip().equals(direct.flip().limit(length))) {
                    return false;
                }
            }
            return true;
        } catch (UnsupportedOperationException noDirectReads) {
            return false;
        }
    }

    private static void readFully(FileChannel source, java.nio.ByteBuffer buffer, long position, Path file)
            throws IOException {
        while (buffer.hasRemaining()) {
            if (source.read(buffer, position + buffer.position()) < 0) {
                throw new java.io.EOFException("Raft segment " + file.getFileName() + " shrank while it was read");
            }
        }
    }

    private static void force(Path path) throws IOException {
        try (var channel = FileChannel.open(path, READ)) {
            channel.force(true);
        }
    }

    static boolean matchesFixedVoters(RaftConfigurationProto configuration, Set<RaftPeerProto> voters) {
        return configuration.getPeersCount() == voters.size()
                && configuration.getPeersList().containsAll(voters)
                && configuration.getOldPeersCount() == 0
                && configuration.getListenersCount() == 0
                && configuration.getOldListenersCount() == 0;
    }

    private static long readHardTerm(Path metadata, RaftGroup group) throws IOException {
        requireBoundedFile(metadata, MAX_METADATA_BYTES);
        var state = new Properties();
        try (var reader = Files.newBufferedReader(metadata)) {
            state.load(reader);
            if (!state.stringPropertyNames().equals(Set.of("term", "votedFor"))) {
                throw new StorageErrors.CheckFailed("Invalid persisted Raft term and vote fields");
            }
            long term = Long.parseLong(state.getProperty("term"));
            String vote = state.getProperty("votedFor");
            // FirstStart writes term 0 and no vote. A voter that stopped before its first term has nothing
            // else: the log check refuses any entry above this term, and any applied position without its entry (M1-42).
            if (term < 0 || (term == 0 && !vote.isEmpty()) || (!vote.isEmpty() && group.getPeers().stream()
                    .noneMatch(peer -> peer.getId().toString().equals(vote)))) {
                throw new StorageErrors.CheckFailed("Persisted Raft term or vote contradicts the voter group");
            }
            return term;
        } catch (IllegalArgumentException failure) {
            throw new StorageErrors.CheckFailed("Malformed Raft hard-state metadata", failure);
        }
    }

    /**
     * Whether the segment holds its header. Ratis creates and preallocates an open segment, then writes and syncs the
     * header, and only then writes an entry. A process that stopped before the header leaves an open segment without any
     * entry: the start of the header, possibly none of it, and padding. Ratis deletes such a file (M1-42).
     */
    private static boolean holdsHeader(Path file, boolean open) throws IOException {
        try (var input = Files.newInputStream(file)) {
            byte[] header = input.readNBytes(SegmentedRaftLogFormat.getHeaderLength());
            int matched = SegmentedRaftLogFormat.matchHeader(header, 0, header.length);
            if (matched == SegmentedRaftLogFormat.getHeaderLength()) {
                return true;
            }
            boolean padding = SegmentedRaftLogFormat.isTerminator(header, matched, header.length - matched);
            byte[] buffer = new byte[8192];
            for (int read; padding && (read = input.read(buffer)) != -1; ) {
                padding = SegmentedRaftLogFormat.isTerminator(buffer, 0, read);
            }
            if (!open || !padding) {
                throw new StorageErrors.CheckFailed("Missing segment header: " + file.getFileName());
            }
            return false;
        }
    }

    private static void requireBoundedFile(Path path, long maxBytes) throws IOException {
        if (!Files.isRegularFile(path, NOFOLLOW_LINKS) || Files.size(path) == 0 || Files.size(path) > maxBytes) {
            throw new StorageErrors.CheckFailed("Missing or invalid Raft metadata file: " + path.getFileName());
        }
    }

    private static void requireDirectory(Path path) throws IOException {
        if (!Files.isDirectory(path, NOFOLLOW_LINKS)) {
            throw new StorageErrors.CheckFailed("Missing or invalid Raft directory: " + path.getFileName());
        }
    }

    private static void requireNoSnapshot(Path groupDir, String name) throws IOException {
        Path path = groupDir.resolve(name);
        if (!Files.notExists(path, NOFOLLOW_LINKS)) {
            requireDirectory(path);
            try (var contents = Files.newDirectoryStream(path)) {
                if (contents.iterator().hasNext()) {
                    throw new StorageErrors.CheckFailed(
                            "Snapshot or staging data is present in Raft directory " + name);
                }
            }
        }
    }

    private record Segment(Path path, long start, long end, boolean open, boolean header) {}

    private static final class Prefix {
        private final long hardTerm;
        private final LogEntryProto configurationFile;
        private final Set<RaftPeerProto> voters;
        private final com.google.protobuf.ByteString incarnation;
        private final Ownership ownership;
        private final Map<Long, Long> pendingWitnesses;
        /** The published base if an install or a rebuild recorded it, or null. */
        private final PointRecoveryWitness.Position installed;
        /**
         * The first index at which the log holds another term than {@link #installed} or a witness at or below it, or
         * {@code Long.MAX_VALUE}. A witness below it can be an earlier base whose log a stopped start did not drop yet.
         */
        private long contradictedFrom = Long.MAX_VALUE;
        private long nextIndex;
        private long lastTerm;
        private long metadataCommitIndex = -1;
        private long encodedBytes;
        private boolean matchedConfiguration;
        private boolean sawOpenSegment;
        /** The term of the entry at each index that a copy of the mark names, or 0 without one (M1-51). */
        private final Map<Long, Long> markedTerms = new HashMap<>();
        private PointRecoveryWitness.Position lastEntry;
        /** Whether the last segment holds an entry and ends right after its last one, without padding. */
        private boolean endsExactly;

        private Prefix(long hardTerm, LogEntryProto configurationFile, Set<RaftPeerProto> voters,
                com.google.protobuf.ByteString incarnation, Ownership ownership, Map<Long, Long> pendingWitnesses,
                PointRecoveryWitness.Position installed) {
            this.installed = installed;
            this.hardTerm = hardTerm;
            this.configurationFile = configurationFile;
            this.voters = voters;
            this.incarnation = incarnation;
            this.ownership = ownership;
            this.pendingWitnesses = pendingWitnesses;
        }

        private void startAt(long index, long term) {
            this.nextIndex = index;
            this.lastTerm = term;
        }

        private void scan(Segment segment, SizeInBytes maxEntrySize) throws IOException {
            if (sawOpenSegment || segment.start() != nextIndex) {
                throw new StorageErrors.CheckFailed(
                        "Retained Raft segments contain a gap, overlap or repeated open segment");
            }
            sawOpenSegment = segment.open();
            encodedBytes = SegmentedRaftLogFormat.getHeaderLength();
            Path file = segment.path();
            endsExactly = false;
            if (!segment.header()) {
                return;
            }
            long before = nextIndex;
            // Not before the header was seen: matchLogSegment deletes an empty open segment.
            LogSegment.readSegmentFile(file.toFile(), LogSegmentPath.matchLogSegment(file).getStartEnd(), maxEntrySize,
                    CorruptionPolicy.EXCEPTION, null, this::accept);
            if (segment.open()) {
                verifyOpenPadding(file);
            } else if (nextIndex - 1 != segment.end() || Files.size(file) != encodedBytes) {
                throw new StorageErrors.CheckFailed("Closed Raft segment does not match its declared range or length");
            }
            endsExactly = nextIndex > before && Files.size(file) == encodedBytes;
        }

        private void accept(LogEntryProto entry) {
            try {
                if (entry.getIndex() != nextIndex || entry.getTerm() <= 0 || entry.getTerm() < lastTerm
                        || entry.getTerm() > hardTerm || (nextIndex == 0 && !entry.hasConfigurationEntry())) {
                    throw new StorageErrors.CheckFailed("Invalid Raft prefix at index " + nextIndex);
                }
                Long witnessedTerm = pendingWitnesses.remove(nextIndex);
                if (installed != null && nextIndex == installed.index()) {
                    witnessedTerm = installed.term();
                }
                boolean differs = witnessedTerm != null && witnessedTerm != entry.getTerm();
                if (installed != null && nextIndex <= installed.index() && witnessedTerm != null
                        && (differs || contradictedFrom < nextIndex)) {
                    if (!differs) {
                        // Two logs that agree on an entry agree on every earlier one.
                        throw new StorageErrors.CheckFailed("The retained Raft log holds the committed position "
                                + nextIndex + " but contradicts an earlier one at " + contradictedFrom);
                    }
                    contradictedFrom = Math.min(contradictedFrom, nextIndex);
                } else if (differs) {
                    throw new StorageErrors.CheckFailed(
                            "Retained Raft term disagrees with durably applied point position " + nextIndex);
                }
                switch (entry.getLogEntryBodyCase()) {
                    case CONFIGURATIONENTRY -> {
                        if (!matchesFixedVoters(entry.getConfigurationEntry(), voters)) {
                            throw new StorageErrors.CheckFailed(
                                    "Retained Raft entry has a different voter configuration");
                        }
                        if (entry.getIndex() == configurationFile.getIndex()) {
                            matchedConfiguration = entry.equals(configurationFile);
                        }
                    }
                    case METADATAENTRY -> {
                        long commit = entry.getMetadataEntry().getCommitIndex();
                        if (commit < 0 || commit >= nextIndex || commit < metadataCommitIndex) {
                            throw new StorageErrors.CheckFailed("Retained Raft commit metadata contradicts the log");
                        }
                        metadataCommitIndex = commit;
                    }
                    case STATEMACHINELOGENTRY -> {
                        if (entry.getStateMachineLogEntry().getType() != Type.WRITE) {
                            throw new StorageErrors.CheckFailed("Unsupported Raft application entry type");
                        }
                        if (RatisPointStateMachine.decodeCommand(entry, ownership)
                                instanceof PointCommand.Bootstrap bootstrap
                                && !incarnation.equals(bootstrap.incarnation())) {
                            throw new StorageErrors.CheckFailed(
                                    "Retained bootstrap has a different cluster incarnation");
                        }
                    }
                    default -> throw new StorageErrors.CheckFailed("Unrecognized retained Raft entry");
                }
                int payload = entry.getSerializedSize();
                markedTerms.computeIfPresent(nextIndex, (index, none) -> entry.getTerm());
                lastEntry = new PointRecoveryWitness.Position(entry.getTerm(), nextIndex);
                encodedBytes += (long) payload + CodedOutputStream.computeUInt32SizeNoTag(payload) + Integer.BYTES;
                nextIndex = Math.incrementExact(nextIndex);
                lastTerm = entry.getTerm();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private void verifyOpenPadding(Path path) throws IOException {
            // Ratis treats EOF in a partial last record as the end of the open segment.
            // Permit its preallocated zero padding, and reject an ambiguous torn record.
            try (var input = Files.newInputStream(path)) {
                input.skipNBytes(encodedBytes);
                byte[] buffer = new byte[8192];
                for (int read; (read = input.read(buffer)) != -1; ) {
                    for (int i = 0; i < read; i++) {
                        if (!SegmentedRaftLogFormat.isTerminator(buffer[i])) {
                            throw new StorageErrors.CheckFailed(
                                    "Unexpected bytes after the complete open Raft entries");
                        }
                    }
                }
            }
        }
    }
}
