#!/usr/bin/env bash
# What the syncs that M1-22 added to the patched Ratis cost (M1-EXIT). Runs PointWriteThroughputProbe under a Java
# flight recording and sums the jdk.FileForce events by the code that asked for the sync. Not a benchmark: three
# voters share one host and one disk.
#
# Usage, after "mvn -pl server -am test-compile":  scripts/research/raft_sync_cost.sh OUTPUT_DIR CLASSPATH_FILE
#   CLASSPATH_FILE  from "mvn dependency:build-classpath -Dmdep.includeScope=test -Dmdep.outputFile=..." in server
# LOADS overrides the loads: "sequential puts, concurrent puts, puts in flight, value bytes", separated by ";".
set -euo pipefail

out=$1 cp_file=$2
repo=$(cd "$(dirname "$0")/../.." && pwd)
classpath="$repo/server/target/test-classes:$repo/server/target/classes:$(cat "$cp_file")"
IFS=";" read -r -a loads <<< "${LOADS:-200 40000 64 1024;200 6000 32 65536}"
jfr=$(java -XshowSettings:properties -version 2>&1 | sed -n "s/^ *java.home = //p")/bin/jfr
mkdir -p "$out"
cat > "$out/force.jfc" <<'JFC'
<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0"><event name="jdk.FileForce"><setting name="enabled">true</setting>
<setting name="stackTrace">true</setting><setting name="threshold">0 ms</setting></event></configuration>
JFC
for load in "${loads[@]}"; do
    read -r sequential concurrent in_flight bytes <<< "$load"
    name="value-$bytes"
    echo "== $name"
    java --enable-native-access=ALL-UNNAMED -Dprobe.value="$bytes" \
        -XX:StartFlightRecording:filename="$out/$name.jfr",settings="$out/force.jfc",dumponexit=true \
        -cp "$classpath" io.github.hisardb.point.PointWriteThroughputProbe \
        "$out/$name-data" "$sequential" "$concurrent" "$in_flight" 2>&1 | grep -E '^RESULT|Exception' || true
    "$jfr" print --json --stack-depth 12 --events jdk.FileForce "$out/$name.jfr" > "$out/$name.json"
    python3 "$repo/scripts/research/raft_sync_cost.py" "$out/$name.json"
done
