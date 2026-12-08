#!/usr/bin/env bash
# M1-04a feasibility probe (research only). Runs on a Linux host with passwordless sudo, such as a GitHub-hosted
# ubuntu-24.04 runner (the workflow that ran it for M1-04a was removed after M1-04c). It answers three questions:
#   1. Do the device-mapper targets, loop devices and ext4 work on the runner's kernel?
#   2. Does a dm-flakey drop_writes cut lose exactly what was not synced, data and metadata?
#   3. What does a Java FileChannel see when dm-flakey fails writes (error_writes), and what state is the
#      filesystem left in?
# Usage: scripts/research/disk_faults/probe.sh <work-directory>
set -euo pipefail

work=${1:?work directory}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
work=$(cd "$work" && pwd)
name=hisardb-probe
image=$work/disk.img
mnt=$work/mnt

section() { printf '\n== %s\n' "$*"; }

section "Host"
uname -srm
cat /etc/os-release | grep -E '^(PRETTY_NAME|VERSION_ID)='
java -version 2>&1 | head -1
id -un
grep -E 'CONFIG_DM_FLAKEY|CONFIG_DM_LOG_WRITES|CONFIG_DM_DUST|CONFIG_FAIL_MAKE_REQUEST|CONFIG_FAULT_INJECTION_DEBUG_FS' \
  "/boot/config-$(uname -r)" || echo "kernel config not readable"
for module in dm_flakey dm_log_writes dm_dust; do
  if sudo -n modprobe "$module"; then echo "modprobe $module: ok"; else echo "modprobe $module: FAILED"; fi
done
sudo -n dmsetup targets
ls -l /dev/fuse || true
cat /proc/sys/vm/dirty_expire_centisecs /proc/sys/vm/dirty_writeback_centisecs

truncate -s 256M "$image"
loop=$(sudo -n losetup -f --show "$image")
sectors=$(sudo -n blockdev --getsz "$loop")
normal="0 $sectors flakey $loop 0 180 0"
drop="0 $sectors flakey $loop 0 0 180 1 drop_writes"
fail="0 $sectors flakey $loop 0 0 180 1 error_writes"
echo "loop $loop, $sectors sectors"

# Sectors written to a block device so far (field 7 of /sys/block/<dev>/stat).
written() { awk '{print $7}' "/sys/block/$1/stat"; }
loopdev=$(basename "$loop")

swap() { # table: swap the live table without syncing the filesystem first
  sudo -n dmsetup suspend --nolockfs "$name"
  sudo -n dmsetup load "$name" --table "$1"
  sudo -n dmsetup resume "$name"
}

mount_fs() {
  sudo -n mount -o "$1" "/dev/mapper/$name" "$mnt"
  sudo -n chown "$(id -u):$(id -g)" "$mnt"
}

cleanup() {
  set +e
  sudo -n umount "$mnt" 2>/dev/null
  sudo -n dmsetup remove "$name" 2>/dev/null
  sudo -n losetup -d "$loop" 2>/dev/null
}
trap cleanup EXIT

sudo -n dmsetup create "$name" --table "$normal"
sudo -n mkfs.ext4 -q -F "/dev/mapper/$name"
mkdir -p "$mnt"

for options in commit=300 defaults; do
  section "Power-loss cut, mount options $options"
  mount_fs "$options"
  rm -rf "${mnt:?}"/*
  mkdir "$mnt/cases"
  java "$here/FsProbe.java" write "$mnt/cases"
  started=$(date +%s%N)
  # The cut: from here on nothing may reach the loop device until the remount.
  sudo -n dmsetup suspend --nolockfs "$name"
  dm=dm-$(sudo -n dmsetup info -c --noheadings -o minor "$name" | tr -d ' ')
  loop_before=$(written "$loopdev")
  dm_before=$(written "$dm")
  sudo -n dmsetup load "$name" --table "$drop"
  sudo -n dmsetup resume "$name"
  sudo -n umount "$mnt"
  loop_after=$(written "$loopdev")
  dm_after=$(written "$dm")
  echo "CUT sectors written after the cut: loop $((loop_after - loop_before)), dropped at dm $((dm_after - dm_before))"
  if [ "$loop_after" -ne "$loop_before" ]; then echo "CUT FAILED: a write reached the loop device after the cut"; fi
  swap "$normal"
  mount_fs "$options"
  echo "cut and remount took $(( ($(date +%s%N) - started) / 1000000 )) ms"
  java "$here/FsProbe.java" check "$mnt/cases"
  sudo -n umount "$mnt"
done

section "Write errors, mount options defaults"
mount_fs defaults
rm -rf "${mnt:?}"/*
mkdir "$mnt/eio"
rm -f "$work/ready" "$work/go"
java "$here/FsProbe.java" eio "$mnt/eio" "$work/ready" "$work/go" &
probe=$!
for _ in $(seq 1 600); do [ -e "$work/ready" ] && break; sleep 0.1; done
swap "$fail"
touch "$work/go"
wait "$probe" || echo "probe exited with $?"
findmnt -no OPTIONS "$mnt" || true
sudo -n dmesg | tail -n 20
swap "$normal"
sudo -n umount "$mnt" || sudo -n umount -l "$mnt"
sudo -n e2fsck -fn "/dev/mapper/$name" > "$work/fsck.txt" 2>&1 && echo "e2fsck: clean" || {
  echo "e2fsck: status $?"; tail -n 5 "$work/fsck.txt"; }
mount_fs defaults
ls -l "$mnt/eio"
sudo -n umount "$mnt"
section "Done"
