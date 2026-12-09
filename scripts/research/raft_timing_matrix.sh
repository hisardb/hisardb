#!/usr/bin/env bash
# Runs RaftTimingProbe over a matrix of Raft timing profiles and fsync load levels and appends one RESULT line per run
# to OUTPUT_DIR/results.txt. Research use only; see docs/research/2026-12-09-raft-timing-profile.md.
#
# Usage: scripts/research/raft_timing_matrix.sh OUTPUT_DIR REPEATS SECONDS "MIN:MAX:REQUEST ..." "LOAD ..."
# Example: scripts/research/raft_timing_matrix.sh /tmp/timing 2 60 "150:300:3000 1000:2000:5000" "0 4 8 16"
set -euo pipefail

out=$1 repeats=$2 seconds=$3 profiles=$4 loads=$5
repo=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"
cd "$repo"
mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile="$out/cp.txt"
classpath="server/target/test-classes:server/target/classes:$(cat "$out/cp.txt")"
{
    echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ) $(uname -srm) $(sysctl -n hw.ncpu 2>/dev/null || nproc) cpus"
    pmset -g batt 2>/dev/null | tail -1 || true
} >> "$out/results.txt"

run=0
for ((repeat = 1; repeat <= repeats; repeat++)); do
    for profile in $profiles; do
        IFS=: read -r min max request <<< "$profile"
        for load in $loads; do
            run=$((run + 1))
            dir="$out/run-$run"
            if java --enable-native-access=ALL-UNNAMED -cp "$classpath" \
                io.github.sefamertkaya.hisardb.point.RaftTimingProbe "$dir" "r$repeat" "$min" "$max" "$request" \
                "$load" "$seconds" > "$dir.log" 2>&1; then
                grep '^RESULT' "$dir.log" >> "$out/results.txt"
            else
                echo "FAILED run-$run profile=$profile load=$load (see $dir.log)" >> "$out/results.txt"
            fi
        done
    done
done
