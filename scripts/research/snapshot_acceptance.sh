#!/usr/bin/env bash
# The acceptance measurement of ADR 0013 (M2-02e) on one Linux machine: a process, a network and a disk for each node,
# and a process and a network for the clients. Needs passwordless sudo.
#   snapshot_acceptance.sh CLASSPATH MODE SECONDS NODES ROUND_TRIP_US MACHINE [NODE_OPTIONS]
# MODE is load, faults, two or heap (see SnapshotAcceptanceProbe). MACHINE is a label. Compare the CELL and FAULT lines with the
# limits of the ADR with snapshot_acceptance.py.
set -euo pipefail

classpath=$1 mode=$2 seconds=$3 nodes=$4 round_trip=$5 machine=$6 options=${7:-}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/acceptance-XXXX")
java=$(command -v java)

finish() {
  "$here/network_nodes.sh" down $((nodes + 1)) || true
  "$here/group_count_disks.sh" down "$nodes" || true
}
trap finish EXIT

uname -r; nproc; free -m
grep -m1 'model name' /proc/cpuinfo
sudo modprobe sch_netem || {
  sudo apt-get update -q > /dev/null
  sudo apt-get install -y -q "linux-modules-extra-$(uname -r)" > /dev/null
  sudo modprobe sch_netem
}
# As a local SSD: a request takes 500 us, and 32 run at once.
"$here/group_count_disks.sh" up "$nodes" 500 32 "$work"
# The clients have the network after those of the nodes.
"$here/network_nodes.sh" up $((nodes + 1)) $((round_trip / 2)) $((round_trip / 20))
for ((node = 0; node <= nodes; node++)); do
  # The endpoint for clients takes a free port. It must be one that the other networks send here.
  sudo ip netns exec "hisar$node" sysctl -qw \
    "net.ipv4.ip_local_port_range=$((20001 + 1000 * node)) $((20999 + 1000 * node))"
done
sudo ip netns exec "hisar$nodes" ping -q -c 50 -i 0.01 10.77.0.1 | sed -n 's/^rtt/RESULT ping/p'

# The closed segments that Ratis keeps in memory may take 512 MiB by default. That is too much for the memory of this
# machine: with a heap of 1200 MiB the nodes stood still for seconds while the garbage collector looked for room.
heap=$([[ $nodes == 6 ]] && echo 1100m || echo 2g)
status=0
busy=()
for ((i = 0; i < machine % 4 + 1; i++)); do
  (while :; do :; done) &
  busy+=($!)
done
trap 'kill "${busy[@]}" 2>/dev/null || true; finish' EXIT
sudo ip netns exec "hisar$nodes" sudo -u "$USER" "$java" -Xmx1500m \
  "-Dhisardb.acceptance.nodes=$nodes" \
  "-Dhisardb.acceptance.prefix=sudo -n ip netns exec hisar%d sudo -n -u $USER" \
  "-Dhisardb.acceptance.root-prefix=sudo -n ip netns exec hisar%d" \
  "-Dhisardb.acceptance.labels=round_trip_us=$round_trip,machine=$machine" \
  "-Dhisardb.acceptance.node-options=-Xms$heap -Xmx$heap -Dhisardb.point.process.log-cache-bytes=134217728${options:+ $options}" \
  -cp "$classpath" io.github.hisardb.point.SnapshotAcceptanceProbe "$work" "$mode" "$seconds" || status=$?
free -m
df -m "$work"/node-*
for log in "$work"/gc-*.log; do
  echo "RESULT ${log##*/}: $(grep -c 'Pause.*ms$' "$log" || true) pauses, the longest:"
  grep -E 'Pause.*ms$' "$log" | awk '{ time = $NF; sub("ms", "", time); print time, $0 }' | sort -rn | sed -n 1,4p \
    | cut -d' ' -f2-
done
echo "RESULT the garbage collector of node 0 before its first full collection:"
awk '{ lines[NR] = $0 } /Pause Full/ && !found { found = NR } END { for (i = found - 90; i <= found; i++) if (i > 0) print lines[i] }' \
  "$work/gc-0.log" | cut -c1-170
for console in "$work"/console-*.log; do
  echo "RESULT ${console##*/}: groups that took no part, and came back:"
  grep -B1 -E 'takes no part|takes part in snapshots again' "$console" | grep -v '^--' | sed -n 1,60p | cut -c1-220 || true
done
for console in "$work"/console-*.log; do
  echo "RESULT ${console##*/}: errors"
  grep -c '' "$console" || true
  grep -A40 -E 'a step of a snapshot|OutOfMemory|an answer about a snapshot could not' "$console" | sed -n 1,300p \
    | cut -c1-260 || true
done
if ((status != 0)); then
  for console in "$work"/console-*.log; do
    echo "== $console"
    tail -n 60 "$console" | cut -c1-400
  done
fi
exit "$status"
