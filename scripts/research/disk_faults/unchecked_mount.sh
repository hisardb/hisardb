#!/usr/bin/env bash
# Does mounting an ext4 filesystem without a journal after a power loss, before e2fsck has run, destroy synced files?
#
# Hypothesis: without a journal the power loss leaves the group descriptor behind, which then still counts the inodes
# of the synced files as never used. The kernel's lazy inode table initialization, which starts up to 5 s after a
# mount, zeroes that part of the inode table. e2fsck then finds the directory entries' inodes unused and clears them.
#
# Needs root, dmsetup and the dm-flakey module. Usage: sudo unchecked_mount.sh <work directory> <rounds>
# Expected if the hypothesis holds: "init_itable=0" (no pause) loses files in every round, "noinit_itable" and
# "e2fsck first" lose none, and "defaults" loses them only when the thread starts within the wait.
set -euo pipefail
work=$1
rounds=$2
files=40
modprobe dm_flakey
sysctl -q vm.dirty_writeback_centisecs=0 vm.dirty_expire_centisecs=360000

intact() {
  local count=0
  for i in $(seq "$files"); do
    if [ "$(cat "$1/file-$i" 2>/dev/null)" = "synced content $i" ]; then count=$((count + 1)); fi
  done
  echo "$count"
}

# Group 0 as the device holds it, and how much of its inode table is not zero.
describe() {
  local table
  echo "  $1: $(dumpe2fs "/dev/mapper/$name" 2>/dev/null | sed -n '/^Group 0:/,/^Group 1:/p' \
    | grep -E '^Group 0|free inodes|Inode table' | tr -s ' \n' ' ')"
  table=$(dumpe2fs "/dev/mapper/$name" 2>/dev/null | sed -n 's/.*Inode table at \([0-9]*\)-.*/\1/p' | head -1)
  for block in 0 1 2 3; do
    echo "  inode table block $block: $(dd if="/dev/mapper/$name" bs=4096 skip=$((table + block)) count=1 iflag=direct \
      status=none | tr -d '\0' | wc -c) bytes not zero"
  done
}

round() {
  local mode=$1 number=$2 name="unchecked-$$" image="$work/image" at="$work/mnt" loop sectors before="-" status
  rm -f "$image"
  truncate -s 256M "$image"
  mkdir -p "$at"
  loop=$(losetup --find --show "$image")
  sectors=$(blockdev --getsz "$loop")
  dmsetup create "$name" --table "0 $sectors linear $loop 0"
  mkfs.ext4 -q -F -O ^has_journal "/dev/mapper/$name"
  mount "/dev/mapper/$name" "$at"
  sync -f "$at"
  for i in $(seq "$files"); do
    echo "synced content $i" > "$at/file-$i"
    sync "$at/file-$i"
  done
  sync "$at"
  # The power loss: every later write is dropped, the one of the unmount included.
  dmsetup suspend --nolockfs --noflush "$name"
  dmsetup load "$name" --table "0 $sectors flakey $loop 0 0 86400 1 drop_writes"
  dmsetup resume "$name"
  umount "$at"
  dmsetup suspend "$name"
  dmsetup load "$name" --table "0 $sectors linear $loop 0"
  dmsetup resume "$name"
  echo 3 > /proc/sys/vm/drop_caches
  describe "after the cut"
  if [ "$mode" != "e2fsck first" ]; then
    # noatime: reading a file for the first time dirties its inode, and the unmount then writes the cached inode block
    # over the zeros. The voters' files had been read before the cut, so nothing hid the loss there.
    mount -o "$mode,noatime" "/dev/mapper/$name" "$at"
    before=$(intact "$at")
    echo "  lazy init thread: $(pgrep -a ext4lazyinit || echo none)"
    sleep 8
    umount "$at"
    describe "after the unchecked mount"
  fi
  status=0
  e2fsck -fy "/dev/mapper/$name" > "$work/e2fsck.txt" 2>&1 || status=$?
  mount -o noinit_itable "/dev/mapper/$name" "$at"
  echo "RESULT mode='$mode' round=$number intact_at_mount=$before intact_after_e2fsck=$(intact "$at")/$files" \
    "e2fsck=$status cleared=$(grep -c 'deleted/unused inode' "$work/e2fsck.txt" || true)"
  sed 's/^/    /' "$work/e2fsck.txt" | grep -v '^ *$' | sed -n '1,20p'
  umount "$at"
  udevadm settle
  dmsetup remove --retry "$name"
  losetup -d "$loop"
}

uname -r
for number in $(seq "$rounds"); do
  for mode in defaults init_itable=0 noinit_itable "e2fsck first"; do
    round "$mode" "$number"
  done
done
