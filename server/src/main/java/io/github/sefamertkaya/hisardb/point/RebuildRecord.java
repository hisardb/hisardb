package io.github.sefamertkaya.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

/**
 * The two durable records of a rebuild from a peer (ADR 0011 decisions 7 and 9), kept in separate files so that each
 * has one job:
 * <ul>
 *   <li>{@value #BASE_FILE} names the base that the last rebuild brought in. Only that exact base may lie beyond the
 *       retained log with a term above the persisted Raft term. A torn or damaged file counts as absent, which keeps
 *       restart at its stricter rule.
 *   <li>{@value #HISTORY_FILE} is the history that bounds repeated rebuilds and feeds the counters. The operator never
 *       edits it: a new value of {@value RatisPointNode#REBUILD_LIMIT_RESET_KEY} starts a new limit window by appending
 *       a reset entry, and keeps the history and the total.
 * </ul>
 * Both are written whole through a temporary file, a sync, a rename and a directory sync. Writers are serialized by
 * the class lock; only a starting voter writes them.
 */
final class RebuildRecord {
    static final String BASE_FILE = "rebuilt-base";
    static final String HISTORY_FILE = "point-rebuilds";
    private static final int BASE_MAGIC = 0x48535242; // HSRB
    private static final int BASE_BYTES = Integer.BYTES + 2 * Long.BYTES + Integer.BYTES;
    private static final String HEADER = "hisardb-rebuilds 1";
    private static final int MAX_HISTORY_BYTES = 64 * 1024;
    /** Entries kept; the total keeps counting past them. */
    static final int MAX_ENTRIES = 64;
    private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
    private static final Pattern WORD = Pattern.compile("[A-Za-z0-9._:@-]{1,128}");

    private RebuildRecord() {}

    /** What one history entry says. */
    enum Kind { REBUILT, RESET }

    /** One history entry. For a rebuild, {@code detail} is "term:index peer bytes cause"; for a reset, the token. */
    record Entry(Kind kind, long millis, String detail) {}

    /** The history: the rebuilds ever recorded, the last reset token applied and the latest entries, oldest first. */
    record History(long total, String token, List<Entry> entries) {
        static final History EMPTY = new History(0, null, List.of());

        History {
            entries = List.copyOf(entries);
        }

        /**
         * Rebuilds recorded after the latest reset entry and within {@code window} before {@code now}. The reset is
         * found by its place in the history, not by its time, and a rebuild dated after {@code now} counts, so a
         * clock stepped back never lifts the limit.
         */
        long rebuildsWithin(Duration window, long now) {
            long from = now - window.toMillis();
            int start = 0;
            for (int i = 0; i < entries.size(); i++) {
                if (entries.get(i).kind() == Kind.RESET) {
                    start = i + 1;
                }
            }
            return entries.subList(start, entries.size()).stream()
                    .filter(entry -> entry.kind() == Kind.REBUILT && entry.millis() > from).count();
        }

        /** Whether {@code token} was applied before: the last token, or one a retained reset entry names. */
        boolean used(String token) {
            return token.equals(this.token) || entries.stream()
                    .anyMatch(entry -> entry.kind() == Kind.RESET && entry.detail().equals(token));
        }

        Optional<Entry> lastRebuild() {
            return entries.reversed().stream().filter(entry -> entry.kind() == Kind.REBUILT).findFirst();
        }
    }

    /** What the node exposes for metrics (ADR 0011 decision 9). */
    record Counters(long total, long lastDay, long lastMillis, String lastCause) {
        static Counters of(History history, long now) {
            var last = history.lastRebuild();
            long lastDay = history.entries().stream().filter(entry -> entry.kind() == Kind.REBUILT
                    && entry.millis() > now - Duration.ofDays(1).toMillis()).count();
            return new Counters(history.total(), lastDay, last.map(Entry::millis).orElse(-1L),
                    last.map(entry -> entry.detail().split(" ", 4).length == 4 ? entry.detail().split(" ", 4)[3] : "")
                            .orElse(""));
        }
    }

    static synchronized Optional<PointRecoveryWitness.Position> readBase(Path voterRoot) throws IOException {
        Path file = voterRoot.resolve(BASE_FILE);
        if (!Files.isRegularFile(file, NOFOLLOW_LINKS) || Files.size(file) != BASE_BYTES) {
            return Optional.empty();
        }
        var body = ByteBuffer.wrap(Files.readAllBytes(file));
        var crc = new CRC32C();
        crc.update(body.array(), 0, BASE_BYTES - Integer.BYTES);
        if (body.getInt() != BASE_MAGIC || body.getInt(BASE_BYTES - Integer.BYTES) != (int) crc.getValue()) {
            return Optional.empty();
        }
        long term = body.getLong();
        long index = body.getLong();
        return term > 0 && index >= 0 ? Optional.of(new PointRecoveryWitness.Position(term, index)) : Optional.empty();
    }

    static synchronized void writeBase(Path voterRoot, PointRecoveryWitness.Position base) throws IOException {
        var body = ByteBuffer.allocate(BASE_BYTES).putInt(BASE_MAGIC).putLong(base.term()).putLong(base.index());
        var crc = new CRC32C();
        crc.update(body.array(), 0, BASE_BYTES - Integer.BYTES);
        body.putInt((int) crc.getValue());
        store(voterRoot, BASE_FILE, body.array());
    }

    /**
     * Deletes the base record once the published base is another one: the relaxation it carries applies to that exact
     * base alone, and the publisher never goes back to an older base. Runs after the restart accepted the current
     * base, so a stop before or after the deletion changes nothing the next start relies on.
     */
    static synchronized void retireBase(Path voterRoot, Optional<PointRecoveryWitness.Position> current)
            throws IOException {
        var recorded = readBase(voterRoot);
        Path file = voterRoot.resolve(BASE_FILE);
        boolean stale = recorded.isPresent() ? !recorded.equals(current) : Files.exists(file, NOFOLLOW_LINKS);
        if (stale && Files.deleteIfExists(file)) {
            StoreGenerations.syncDirectory(voterRoot);
        }
    }

    /**
     * Reads the history. A missing file is an empty history. A damaged one is refused: the limit cannot be judged from
     * it, and a damaged history may itself mean a failing disk. A new reset token replaces it.
     */
    static synchronized History readHistory(Path voterRoot) throws IOException {
        Path file = voterRoot.resolve(HISTORY_FILE);
        if (!Files.exists(file, NOFOLLOW_LINKS)) {
            return History.EMPTY;
        }
        if (!Files.isRegularFile(file, NOFOLLOW_LINKS) || Files.size(file) > MAX_HISTORY_BYTES) {
            throw damaged();
        }
        String text = Files.readString(file, StandardCharsets.UTF_8);
        int trailer = text.lastIndexOf("crc32c ");
        if (trailer < 0 || !text.endsWith("\n")) {
            throw damaged();
        }
        String body = text.substring(0, trailer);
        var crc = new CRC32C();
        crc.update(body.getBytes(StandardCharsets.UTF_8));
        if (!text.substring(trailer).equals("crc32c " + HexFormat.of().toHexDigits((int) crc.getValue()) + "\n")) {
            throw damaged();
        }
        try {
            var lines = body.split("\n");
            if (lines.length < 3 || !lines[0].equals(HEADER) || !lines[1].startsWith("total ")
                    || !lines[2].startsWith("token ")) {
                throw damaged();
            }
            long total = Long.parseLong(lines[1].substring(6));
            String token = lines[2].substring(6);
            var entries = new ArrayList<Entry>();
            for (int i = 3; i < lines.length; i++) {
                var parts = lines[i].split(" ", 3);
                entries.add(new Entry(Kind.valueOf(parts[0].toUpperCase(java.util.Locale.ROOT)),
                        Long.parseLong(parts[1]), parts[2]));
            }
            return new History(total, token.equals("-") ? null : token, entries);
        } catch (RuntimeException malformed) {
            throw damaged();
        }
    }

    /**
     * Applies the operator's reset token: a token that the history has not seen starts a new limit window, and a token
     * it has seen, the last one or an older one still in the history, changes nothing. A damaged history is replaced
     * by a new one that holds only this reset, whatever the token: the old counts are lost either way, and the
     * {@code history-replaced} event says so. Returns the history to judge the limit by.
     */
    static synchronized History applyReset(Path voterRoot, String token, long now,
            java.util.function.Consumer<String> events) throws IOException {
        if (token != null && !TOKEN.matcher(token).matches()) {
            throw new IllegalArgumentException("The rebuild limit reset token must match " + TOKEN.pattern());
        }
        History history;
        try {
            history = readHistory(voterRoot);
        } catch (StorageErrors.CheckFailed damaged) {
            if (token == null) {
                throw damaged;
            }
            var replaced = new History(0, token, List.of(new Entry(Kind.RESET, now, token)));
            writeHistory(voterRoot, replaced);
            events.accept(BaseRebuild.EVENT + "history-replaced token=" + token + " detail=" + damaged.getMessage());
            return replaced;
        }
        if (token == null || history.used(token)) {
            return history;
        }
        var entries = new ArrayList<>(history.entries());
        entries.add(new Entry(Kind.RESET, now, token));
        var reset = new History(history.total(), token, trim(entries));
        writeHistory(voterRoot, reset);
        events.accept(BaseRebuild.EVENT + "limit-reset token=" + token + " total=" + reset.total());
        return reset;
    }

    /** Appends a completed rebuild. {@code peer} and {@code cause} are reduced to one printable line. */
    static synchronized History recordRebuild(Path voterRoot, long now, PointRecoveryWitness.Position base,
            String peer, long bytes, String cause) throws IOException {
        History history = readHistory(voterRoot);
        var entries = new ArrayList<>(history.entries());
        entries.add(new Entry(Kind.REBUILT, now, base.term() + ":" + base.index() + " " + word(peer) + " " + bytes
                + " " + line(cause)));
        var next = new History(history.total() + 1, history.token(), trim(entries));
        writeHistory(voterRoot, next);
        return next;
    }

    private static List<Entry> trim(List<Entry> entries) {
        return entries.size() <= MAX_ENTRIES ? entries : entries.subList(entries.size() - MAX_ENTRIES, entries.size());
    }

    private static void writeHistory(Path voterRoot, History history) throws IOException {
        var body = new StringBuilder(HEADER).append('\n').append("total ").append(history.total()).append('\n')
                .append("token ").append(history.token() == null ? "-" : history.token()).append('\n');
        for (var entry : history.entries()) {
            body.append(entry.kind().name().toLowerCase(java.util.Locale.ROOT)).append(' ').append(entry.millis())
                    .append(' ').append(entry.detail()).append('\n');
        }
        var crc = new CRC32C();
        crc.update(body.toString().getBytes(StandardCharsets.UTF_8));
        body.append("crc32c ").append(HexFormat.of().toHexDigits((int) crc.getValue())).append('\n');
        store(voterRoot, HISTORY_FILE, body.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static String word(String value) {
        return value != null && WORD.matcher(value).matches() ? value : "-";
    }

    private static String line(String value) {
        String flat = value == null ? "" : value.replaceAll("[\\p{Cntrl}]", " ").strip();
        flat = flat.length() > 512 ? flat.substring(0, 512) : flat;
        return flat.isEmpty() ? "-" : flat;
    }

    private static StorageErrors.CheckFailed damaged() {
        return new StorageErrors.CheckFailed("The rebuild history " + HISTORY_FILE + " is damaged; set a new "
                + RatisPointNode.REBUILD_LIMIT_RESET_KEY + " token to start a new one");
    }

    private static void store(Path voterRoot, String name, byte[] bytes) throws IOException {
        Path temp = voterRoot.resolve(name + ".tmp");
        Files.deleteIfExists(temp);
        try (var out = FileChannel.open(temp, CREATE_NEW, WRITE)) {
            var buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                out.write(buffer);
            }
            out.force(true);
        }
        Files.move(temp, voterRoot.resolve(name), ATOMIC_MOVE, REPLACE_EXISTING);
        try (var channel = FileChannel.open(voterRoot, READ)) {
            channel.force(true);
        }
    }
}
