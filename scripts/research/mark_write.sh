#!/usr/bin/env bash
# What the mark of M1-51 costs by the way it is written (MarkWriteProbe), on Linux with passwordless sudo.
#   mark_write.sh ROUNDS STEPS
# Modeled disks in memory that take 500 us for a request: with a write cache and forced writes (as most NVMe disks),
# with a write cache and no forced writes, and without a write cache (as disks with power loss protection and most
# cloud volumes), each with ext4 and XFS. Then the disks of the machine.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
rounds=$1 steps=$2
config=/sys/kernel/config/nullb/nullb0

clear_device() {
  sudo umount /dev/nullb0 2>/dev/null || true
  if [[ -d $config ]]; then
    echo 0 | sudo tee "$config/power" > /dev/null
    sudo rmdir "$config"
  fi
}
trap clear_device EXIT

uname -r; nproc; grep -m1 'model name' /proc/cpuinfo
sudo modprobe null_blk nr_devices=0
echo "RESULT null_blk features: $(cat /sys/kernel/config/nullb/features)"
command -v mkfs.xfs > /dev/null || sudo apt-get install -y -q xfsprogs > /dev/null
mount_point="$RUNNER_TEMP/mark"
mkdir -p "$mount_point"
for disk in forced:64:1 flushed:64:0 uncached:0:0; do
  IFS=: read -r name cache fua <<< "$disk"
  for fs in ext4 xfs; do
    clear_device
    sudo mkdir "$config"
    for setting in size=4096 memory_backed=1 queue_mode=2 irqmode=2 submit_queues=1 completion_nsec=500000 \
        hw_queue_depth=32 "cache_size=$cache" "fua=$fua"; do
      if [[ -e "$config/${setting%%=*}" ]]; then
        echo "${setting#*=}" | sudo tee "$config/${setting%%=*}" > /dev/null
      else
        echo "RESULT no setting ${setting%%=*}"
      fi
    done
    echo 1 | sudo tee "$config/power" > /dev/null
    echo "RESULT $name $fs: write cache $(cat /sys/block/nullb0/queue/write_cache), fua $(cat /sys/block/nullb0/queue/fua)"
    sudo "mkfs.$fs" -q /dev/nullb0
    sudo mount /dev/nullb0 "$mount_point"
    sudo chown "$(id -u)" "$mount_point"
    java "$here/MarkWriteProbe.java" "$mount_point" nullb0 "$name-$fs" "$rounds" "$steps"
  done
done
clear_device
trap - EXIT
for directory in "$RUNNER_TEMP" /mnt; do
  device=$(findmnt -n -o SOURCE -T "$directory")
  disk=$(lsblk -no PKNAME "$device" | head -1)
  [[ -n $disk ]] || continue
  echo "RESULT $directory is on $device ($(findmnt -n -o FSTYPE -T "$directory")), disk $disk:" \
    "write cache $(cat "/sys/block/$disk/queue/write_cache"), fua $(cat "/sys/block/$disk/queue/fua")"
  sudo mkdir -p "$directory/mark-probe" && sudo chown "$(id -u)" "$directory/mark-probe"
  java "$here/MarkWriteProbe.java" "$directory/mark-probe" "$disk" "machine$( [[ $directory == /mnt ]] && echo -mnt || true)" \
    "$rounds" "$steps"
done
