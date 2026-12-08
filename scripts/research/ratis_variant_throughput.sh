#!/usr/bin/env bash
# Short, time-boxed write measurement of Ratis variants for M1-05 (not a benchmark). Runs PointWriteThroughputProbe
# ROUNDS times per variant, interleaving the variants, and prints one RESULT line per run.
#
# Usage: scripts/research/ratis_variant_throughput.sh OUTPUT_DIR ROUNDS BRANCH_CP MAIN_331_DIR MAIN_331_CP
#   BRANCH_CP     test classpath file of this checkout (patched module), from
#                 mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.includeScope=test ...
#   MAIN_331_DIR  a checkout of main built with -Dratis.version=3.3.1 (with the probe class copied in)
#   MAIN_331_CP   its test classpath file
# Research use only; see docs/research/2026-12-08-ratis-skipped-append.md.
set -euo pipefail

out=$1 rounds=$2 branch_cp=$3 main331=$4 main331_cp=$5
repo=$(cd "$(dirname "$0")/../.." && pwd)
upstream="$HOME/.m2/repository/org/apache/ratis/ratis-server/3.2.1/ratis-server-3.2.1.jar"
probe=io.github.sefamertkaya.hisardb.point.PointWriteThroughputProbe
args=(300 1500 64)
mkdir -p "$out"

run() {
    local label=$1 dir=$2 cp=$3
    shift 3
    local data
    data=$(mktemp -d "$out/$label.XXXX")
    local line
    line=$(cd "$dir" && java --enable-native-access=ALL-UNNAMED "$@" -cp "$cp" "$probe" "$data" "${args[@]}" 2>&1 \
        | grep -E "^RESULT" || echo "RESULT failed")
    echo "$label $line"
    rm -rf "$data"
}

branch="$repo/server/target/test-classes:$repo/server/target/classes:$(cat "$branch_cp")"
main="$main331/server/target/test-classes:$main331/server/target/classes:$(cat "$main331_cp")"
for ((round = 1; round <= rounds; round++)); do
    # Upstream 3.2.1 first on the classpath shadows the patched RaftServerImpl.
    run upstream-3.2.1 "$repo" "$upstream:$branch"
    run patched-3.2.1 "$repo" "$branch"
    run upstream-3.2.1-outstanding-1 "$repo" "$upstream:$branch" -Dprobe.outstanding=1
    run upstream-3.3.1-compose-false "$main331" "$main" -Dprobe.compose=false
done
