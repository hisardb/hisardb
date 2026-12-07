#!/usr/bin/env bash
# Runs a set of integration classes in Failsafe forks and keeps everything needed to explain a failure: the reports,
# every JUnit temporary directory (voter data and child console logs), Ratis logs through a research-only SLF4J
# provider, and JVM GC logs. Research use only; see docs/research/2026-12-07-integration-execution.md.
#
# Usage: scripts/research/parallel_it_probe.sh OUTPUT_DIR RUNS FORKS CLASS[,CLASS...] [EXTRA_MAVEN_ARGS...]
set -euo pipefail

out=$1 runs=$2 forks=$3 classes=$4
shift 4
repo=$(cd "$(dirname "$0")/../.." && pwd)
provider="$out/stderr-slf4j"
api="$HOME/.m2/repository/org/slf4j/slf4j-api/2.0.7/slf4j-api-2.0.7.jar"

mkdir -p "$provider"
javac -d "$provider" -cp "$api" "$repo/scripts/research/stderr-slf4j/src/research/log/StderrProvider.java"
cp -R "$repo/scripts/research/stderr-slf4j/src/META-INF" "$provider/"

for ((run = 1; run <= runs; run++)); do
    dir="$out/run-$run"
    mkdir -p "$dir/tmp" "$dir/jvm" "$dir/failsafe-reports"
    touch "$dir/started"
    start=$(date +%s)
    set +e
    JDK_JAVA_OPTIONS="-Djava.io.tmpdir=$dir/tmp -Djunit.jupiter.tempdir.cleanup.mode.default=NEVER -Xlog:gc:file=$dir/jvm/gc-%p.log:time,uptime" \
        mvn -B -o -f "$repo/pom.xml" -pl server -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false \
        -Dfailsafe.failIfNoSpecifiedTests=false -Dit.test="$classes" -DforkCount="$forks" -DreuseForks=true \
        -Dfailsafe.runOrder=alphabetical -Dmaven.test.redirectTestOutputToFile=true \
        -Dmaven.test.additionalClasspath="$provider" "$@" > "$dir/maven.log" 2>&1
    status=$?
    set -e
    # The reports directory keeps files from earlier runs: copy only the ones this run wrote.
    find "$repo/server/target/failsafe-reports" -type f -newer "$dir/started" -exec cp {} "$dir/failsafe-reports/" \;
    summary=$(grep -E "Tests run: [0-9]+, Failures: [0-9]+, Errors: [0-9]+, Skipped: [0-9]+$" "$dir/maven.log" | tail -1)
    echo "run $run exit=$status elapsed=$(($(date +%s) - start))s $summary"
done
