#!/usr/bin/env bash
# How many voters one node can hold when every node has a disk of its own (M2-01, ADR 0012). Linux, passwordless sudo.
#   group_count_disks.sh inventory
# prints the disks of the machine, the time of a sync, and whether the kernel can model a disk.
#   group_count_disks.sh measure CLASSPATH GROUPS WRITERS SECONDS LATENCY_US DEPTH
# runs GroupCountProbe for each number of GROUPS (separated by commas) with all three hosts on one device, and again
# with a device for each host.
#   group_count_disks.sh loss CLASSPATH GROUPS WRITERS ROUNDS LATENCY_US DEPTH MIN_MS MAX_MS VALUE_BYTES [MB_PER_S]
# runs NodeLossProbe with a device for each host and an election timeout from MIN_MS to MAX_MS (M1-28). Large values
# need MB_PER_S, a limit of each device: every written block stays in memory.
#   group_count_disks.sh up NODES LATENCY_US DEPTH DIRECTORY
#   group_count_disks.sh down NODES
# mounts a device for each node at DIRECTORY/node-N, for snapshot_acceptance.sh. Space of deleted files is given back.
#
# The devices are null_blk disks in memory: a request takes LATENCY_US, and DEPTH requests run at once, so a device
# completes at most DEPTH / LATENCY_US requests. Only written blocks take memory, so they can look large enough for the
# space reserve of every voter. They have a write cache, so a sync costs a flush as on a real disk.
set -euo pipefail

sync_time() { # directory
  local began ended
  began=$(date +%s%N)
  dd if=/dev/zero of="$1/sync-time" bs=4k count=500 oflag=dsync status=none
  ended=$(date +%s%N)
  rm -f "$1/sync-time"
  echo "RESULT $1: $(((ended - began) / 500000)) us for each synced 4 KiB write"
}

device() { # number latency_us depth [mb_per_s [discard]]
  local config=/sys/kernel/config/nullb/nullb$1
  sudo mkdir "$config"
  for setting in size=131072 memory_backed=1 queue_mode=2 irqmode=2 submit_queues=1 cache_size=64 \
      "completion_nsec=$(($2 * 1000))" "hw_queue_depth=$3" "mbps=${4:-0}" "discard=${5:-0}"; do
    echo "${setting#*=}" | sudo tee "$config/${setting%%=*}" > /dev/null
  done
  echo 1 | sudo tee "$config/power" > /dev/null
}

clear_devices() {
  local number
  for ((number = 0; number < ${1:-3}; number++)); do
    sudo umount "/dev/nullb$number" 2>/dev/null || true
    if [[ -d /sys/kernel/config/nullb/nullb$number ]]; then
      echo 0 | sudo tee "/sys/kernel/config/nullb/nullb$number/power" > /dev/null
      sudo rmdir "/sys/kernel/config/nullb/nullb$number"
    fi
  done
}

mounted() { # number directory [mount options]
  sudo mkfs.ext4 -q -N 65536 -J size=64 -E lazy_itable_init=0,lazy_journal_init=0 "/dev/nullb$1"
  mkdir -p "$2"
  sudo mount -o "${3:-defaults}" "/dev/nullb$1" "$2"
  sudo chown "$(id -u)" "$2"
}

case "$1" in
  inventory)
    lsblk -o NAME,TYPE,SIZE,ROTA,MODEL,MOUNTPOINTS,FSTYPE
    uname -r; nproc; free -m
    sync_time "$RUNNER_TEMP"
    sudo modprobe null_blk nr_devices=0 && echo "RESULT null_blk is available"
    ;;
  up)
    sudo modprobe null_blk nr_devices=0
    for ((node = 0; node < $2; node++)); do
      device "$node" "$3" "$4" 0 1
      mounted "$node" "$5/node-$node" discard
    done
    sync_time "$5/node-0"
    ;;
  down) clear_devices "$2" ;;
  measure)
    sudo modprobe null_blk nr_devices=0
    trap clear_devices EXIT
    for layout in shared separate; do
      for groups in ${3//,/ }; do
        work="$RUNNER_TEMP/$layout-$groups"
        cluster="$work/groups-$groups"
        clear_devices
        if [[ $layout == shared ]]; then
          device 0 "$6" "$7"
          mounted 0 "$cluster"
          devices=nullb0
        else
          devices=nullb0,nullb1,nullb2
          for host in 0 1 2; do
            device "$host" "$6" "$7"
            mounted "$host" "$cluster/host-$host"
          done
        fi
        [[ $groups == "${3%%,*}" ]] && sync_time "$(findmnt -n -o TARGET /dev/nullb0)"
        java --enable-native-access=ALL-UNNAMED -Xmx5g -cp "$2" io.github.hisardb.point.GroupCountProbe \
          "$work" "$groups" "$4" "$5" 128 "$devices" 2>&1 | grep -v -e '^SLF4J' -e '^WARNING' \
          | sed "s/^groups/RESULT $layout latency $6 us depth $7 groups/"
      done
    done
    ;;
  loss)
    sudo modprobe null_blk nr_devices=0
    trap clear_devices EXIT
    for groups in ${3//,/ }; do
      work="$RUNNER_TEMP/loss-$groups"
      clear_devices
      for host in 0 1 2; do
        device "$host" "$6" "$7" "${11:-0}"
        mounted "$host" "$work/groups-$groups/host-$host"
      done
      # The log of Ratis goes to a file. Its end is shown when a round fails, and the elections of a group that got no
      # new leader.
      if ! java --enable-native-access=ALL-UNNAMED -Xmx5g -Dhisardb.test.log.level=INFO -cp "$2" \
          io.github.hisardb.point.NodeLossProbe "$work" "$groups" "$4" "$5" "${10}" "$8" "$9" \
          2> "$RUNNER_TEMP/loss-$groups.log" \
          | sed "s/^timeout/RESULT latency $6 us depth $7 values ${10} bytes MB\/s ${11:-0} timeout/" \
          | tee "$RUNNER_TEMP/loss-$groups.out"; then
        cut -c1-600 "$RUNNER_TEMP/loss-$groups.log" | tail -n 400
        exit 1
      fi
      grep -E '^(NO NEW LEADER|SLOW FIRST WRITE)' "$RUNNER_TEMP/loss-$groups.out" | while read -r _ _ _ group from to _; do
        echo "Log of $group from $from to $to"
        awk -v from="$from" -v to="$to" -v group="$group" 'substr($1, 1, 8) >= from && substr($1, 1, 8) <= to \
          && index($0, group)' "$RUNNER_TEMP/loss-$groups.log" \
          | grep -E 'Election|FollowerState|LeaderState|RoleInfo|ServerState|[Vv]ote|change|WARN|appendEntries|INCONSISTENCY' | cut -c1-420 | head -n 400
      done || true
      echo "Broken append streams: $(grep -c 'keep nextIndex' "$RUNNER_TEMP/loss-$groups.log" || true)"
      grep 'Failed appendEntries' "$RUNNER_TEMP/loss-$groups.log" | grep -o 'StatusRuntimeException.*' | cut -c1-160 \
        | sort | uniq -c | sort -rn | head -n 10 || true
    done
    ;;
esac
