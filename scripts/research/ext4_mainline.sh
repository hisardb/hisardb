#!/usr/bin/env bash
# Shows the ext4 loss of M2-10 on a kernel that is built from its source (M2-12). For a disposable Linux machine with KVM.
# See docs/research/2026-12-29-nearly-full-ext4.md.
#
#   ext4_mainline.sh build DIRECTORY REF          gets the source of a branch or tag of the mainline tree and builds it
#   ext4_mainline.sh run DIRECTORY SECONDS LEFT_MIB MOUNT...   boots it once for each mount option and fills three volumes
#   ext4_mainline.sh guest ...                    what runs inside
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

case $1 in
build)
  mkdir -p "$2"; cd "$2"
  git clone -q --depth 1 --branch "$3" https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git linux
  cd linux
  echo "KERNEL $3 commit $(git rev-parse HEAD) of $(git log -1 --format=%cI): $(make -s kernelversion)"
  echo "SOURCE ext4_split_extent_zeroout and ext4_issue_zeroout:"
  grep -n -A 45 'ext4_split_extent_zeroout(' fs/ext4/extents.c | head -n 120
  grep -n -A 22 '^int ext4_issue_zeroout' fs/ext4/inode.c
  # Everything that the guest needs is built in, so that it can use the files of the machine without modules.
  make -s x86_64_defconfig kvm_guest.config
  scripts/config -e EXT4_FS -e VIRTIO_BLK -e VIRTIO_PCI -e VIRTIO_CONSOLE -e NET_9P -e NET_9P_VIRTIO -e 9P_FS \
    -e FUSE_FS -e VIRTIO_FS -e OVERLAY_FS -e TMPFS -e DEVTMPFS -e DEVTMPFS_MOUNT -e KPROBES -e KPROBE_EVENTS -e FTRACE \
    -e STACKTRACE -e DEBUG_FS -d DRM -d SOUND -d WLAN -d USB_SUPPORT -d DEBUG_INFO_NONE -e DEBUG_INFO_DWARF_TOOLCHAIN_DEFAULT \
    -e BPF_SYSCALL -e DEBUG_INFO_BTF
  make -s olddefconfig
  grep -E '^CONFIG_(EXT4_FS|VIRTIO_BLK|9P_FS|VIRTIO_FS|OVERLAY_FS|KPROBE_EVENTS|DEBUG_INFO_BTF|PREEMPT[A-Z_]*)=' .config
  make -s -j"$(nproc)" bzImage
  ls -l arch/x86/boot/bzImage
  ;;
run)
  directory=$2 seconds=$3 left=$4; shift 4
  for options in "$@"; do
    disks=()
    for volume in 0 1 2; do
      image="$directory/image-$volume"
      rm -f "$image"; truncate -s 4G "$image"
      mkfs.ext4 -q -m 0 -E lazy_itable_init=0,lazy_journal_init=0 "$image"
      disks+=(--disk "$image")
    done
    out="$directory/out-${options//[^a-z_]/-}"; mkdir -p "$out"
    echo "== $options"
    timeout $((seconds * 3 + 240)) vng --run "$directory/linux/arch/x86/boot/bzImage" --user root --cpus 4 --memory 6G \
      --rwdir "$out" "${disks[@]}" --exec "bash $here/ext4_mainline.sh guest $out $seconds $left $options" < /dev/null \
      || echo "The guest ended with $?"
    cat "$out"/result-*.txt | grep -E '^RAW|DIFFERENT' | head -n 30
    sed -n '1,4p' "$out/kernel.txt" | cut -c1-200
    grep -i 'ext4\|BUG\|WARN' "$out/kernel.txt" | tail -n 8
    # The form that ext4_zeroed_writes.py reads. The free space is not known here.
    python3 - "$out/trace.txt" > "$out/zeroed.txt" <<'END'
import re, sys
for line in open(sys.argv[1]):
    found = re.search(r" ([0-9]+)\.([0-9]{6}): zeroout: .* dev=(\d+) ino=(\d+) first=(\d+) blocks=(\d+)", line)
    if found:
        seconds, micros, dev, ino, first, blocks = found.groups()
        print(f"ZERO {seconds}{micros}000 {int(dev) >> 20}:{int(dev) & 0xfffff}:{ino} {first} {blocks} 0 0 0")
END
    cat "$out"/result-*.txt > "$out/result.txt"
    python3 "$here/ext4_zeroed_writes.py" "$out/zeroed.txt" "$out/result.txt" "$out/kernel.txt" | cut -c1-400 | tail -n 30
    echo "The first zeroed range and who asked for it:"; grep -A 24 -m 1 'zeroout: ' "$out/trace.txt" || true
  done
  ;;
guest)
  out=$2 seconds=$3 left=$4 options=$5
  uname -a
  mount -t tracefs tracefs /sys/kernel/tracing 2> /dev/null || true
  echo 65536 > /sys/kernel/tracing/buffer_size_kb
  # The names of the arguments come from the type information of the kernel. The clock is the one of the Python program.
  echo mono > /sys/kernel/tracing/trace_clock
  echo 0 > /proc/sys/debug/kprobes-optimization
  echo 'p:zeroout ext4_issue_zeroout dev=inode->i_sb->s_dev:u32 ino=inode->i_ino:u64 first=lblk:u32 blocks=len:u32' \
    > /sys/kernel/tracing/kprobe_events
  echo stacktrace > /sys/kernel/tracing/events/kprobes/zeroout/trigger
  echo 1 > /sys/kernel/tracing/events/kprobes/zeroout/enable
  running=() found=0
  for disk in /dev/vd?; do
    mkdir -p "/tmp/volume-$found"
    mount -t ext4 -o "$options" "$disk" "/tmp/volume-$found"
    python3 "$here/full_volume_writes.py" "/tmp/volume-$found" "$seconds" "$left" 1 1 > "$out/result-$found.txt" 2>&1 &
    running+=($!); found=$((found + 1))
  done
  grep ext4 /proc/mounts
  wait "${running[@]}" || true
  cp /sys/kernel/tracing/trace "$out/trace.txt"
  dmesg > "$out/kernel.txt"
  sync
  ;;
esac
