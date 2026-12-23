#!/usr/bin/env python3
"""Puts one fault into a copy of the server, to see whether PointHistoryStormIT finds it (M2-03).

Usage: history_mutant.py stale-read|doubled-write|lost-write
Run it in a separate copy of the repository, then:
  mvn verify -pl server -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=PointHistoryStormIT \
      -Dfailsafe.failIfNoSpecifiedTests=false -Dhisardb.histories.seeds=11,12 -Dhisardb.histories.seconds=100
See docs/research/2026-12-23-linearizability-test.md.
"""
import pathlib
import sys

SOURCES = pathlib.Path(__file__).resolve().parents[2] / "server/src/main/java/io/github/hisardb/point"

MUTANTS = {
    # A voter that believes it leads answers a Get from its own store, without its majority.
    "stale-read": [
        ("RatisPointNode.java", """            stateMachine.checkAdmission(command);
            var encoded = PointCommandCodec.encode(command);""", """            stateMachine.checkAdmission(command);
            if (command instanceof PointCommand.Get planted && leadsQuietly()) {
                return CompletableFuture.completedFuture(stateMachine.plantedRead(planted));
            }
            var encoded = PointCommandCodec.encode(command);"""),
        ("RatisPointStateMachine.java", """    void checkAdmission(PointCommand command)""",
         """    PointResult plantedRead(PointCommand.Get get) throws IOException {
        return store.plantedRead(get);
    }

    void checkAdmission(PointCommand command)"""),
        ("RocksPointStore.java", """    synchronized PointResult apply(long term, long index, PointCommand command) throws""",
         """    synchronized PointResult plantedRead(PointCommand.Get get) throws IOException {
        try {
            byte[] value = db.get(values, get.key().toByteArray());
            return value == null ? PointResult.Missing.KEY : new PointResult.Found(ByteString.copyFrom(value));
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    synchronized PointResult apply(long term, long index, PointCommand command) throws"""),
    ],
    # A mutation that is sent again takes effect again.
    "doubled-write": [
        ("RocksPointStore.java", """            return new Applied(result, watermark, outcomeCount);
        }
        if (outcomeCount == outcomeBudget)""", """            switch (mutation) {
                case PointCommand.Put put -> batch.put(values, mutation.key().toByteArray(), put.value().toByteArray());
                case PointCommand.Delete ignored -> batch.delete(values, mutation.key().toByteArray());
            }
            return new Applied(result, watermark, outcomeCount);
        }
        if (outcomeCount == outcomeBudget)"""),
    ],
    # Every voter acknowledges one Put in about 300 without storing it.
    "lost-write": [
        ("RocksPointStore.java", """            case PointCommand.Put put -> batch.put(values, key, put.value().toByteArray());""",
         """            case PointCommand.Put put -> {
                if (state.index() % 301 != 0) {
                    batch.put(values, key, put.value().toByteArray());
                }
            }"""),
    ],
}

if len(sys.argv) != 2 or sys.argv[1] not in MUTANTS:
    sys.exit(__doc__)
for name, old, new in MUTANTS[sys.argv[1]]:
    path = SOURCES / name
    text = path.read_text()
    if text.count(old) != 1:
        sys.exit(f"{name}: the text to replace occurs {text.count(old)} times")
    path.write_text(text.replace(old, new))
print(f"Planted {sys.argv[1]}")
