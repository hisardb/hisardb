#!/usr/bin/env bash
# How many voters one node can hold when every node has a disk of its own (M2-01, ADR 0012). Linux, passwordless sudo.
#   group_count_disks.sh inventory
# prints the disks of the machine, the time of a sync on each, and whether the kernel can model a disk.
set -euo pipefail

sync_time() { # directory
  local began ended
  began=$(date +%s%N)
  dd if=/dev/zero of="$1/sync-time" bs=4k count=500 oflag=dsync status=none
  ended=$(date +%s%N)
  rm -f "$1/sync-time"
  echo "RESULT $1: $(((ended - began) / 500000)) us for each synced 4 KiB write"
}

case "$1" in
  inventory)
    lsblk -o NAME,TYPE,SIZE,ROTA,MODEL,MOUNTPOINTS,FSTYPE
    df -h / /mnt
    uname -r; nproc; free -m
    sync_time "$RUNNER_TEMP"
    sudo mkdir -p /mnt/probe; sudo chmod 777 /mnt/probe
    sync_time /mnt/probe
    for module in null_blk dm-delay brd scsi_debug; do
      if sudo modprobe -n "$module" 2>/dev/null; then echo "RESULT module $module: available"; else echo "RESULT module $module: missing"; fi
    done
    modinfo null_blk 2>/dev/null | grep parm || true
    grep -E 'CONFIG_HZ=|BLK_DEV_THROTTLING=|BLK_CGROUP_IOCOST' "/boot/config-$(uname -r)" || true
    ;;
esac
