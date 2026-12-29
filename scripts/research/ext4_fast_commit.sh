#!/usr/bin/env bash
# Research harness for M2-10: how a program without rights can see that ext4 uses fast commits, and whether such a
# volume loses synced data after a crash (CVE-2026-157505). Usage: ext4_fast_commit.sh DIRECTORY. It needs sudo for the
# mounts. The crash is a copy of the image taken right after the fsync returned, which is then mounted.
set -euo pipefail
directory=$1
mkdir -p "$directory"
uname -r
grep EXT4 "/boot/config-$(uname -r)" || true

show() { # NAME DEVICE
  local info=/proc/fs/ext4/$2/fc_info
  echo "SEEN $1: options [$(grep -e fc_ -e dioread -e delalloc "/proc/fs/ext4/$2/options" | paste -sd' ')]" \
    "commits $(sed -n 's/ commits$//p' "$info" | head -n 1), ineligible $(sed -n 's/ ineligible$//p' "$info")," \
    "reasons $(awk -F'\t' '/^"/ { sum += $2 } END { print sum }' "$info")," \
    "mountinfo [$(awk -v d="/dev/$2" '{ for (i = 1; i < NF; i++) if ($i == "-" && $(i + 2) == d) print $(i + 3) }' /proc/self/mountinfo)]"
}

# How often five syncs right after a mount show the fast commits. A default ACL marks every new file, as a security label
# does with SELinux. "new" makes a file for each sync, "same" writes the same byte of one file, "longer" appends to it, "blocks"
# appends 4 KiB.
mounts=30
mkdir -p "$directory/volume"
for feature in '^fast_commit' fast_commit fast_commit,inline_data; do
  truncate -s 256M "$directory/image"
  mkfs.ext4 -q -O "$feature" -E lazy_itable_init=0,lazy_journal_init=0 "$directory/image"
  for acl in plain acl; do
    for way in new same longer blocks; do
      seen=0
      for ((mount = 0; mount < mounts; mount++)); do
        sudo mount -o loop,dioread_lock "$directory/image" "$directory/volume"
        if ((mount == 0)); then
          sudo chown "$(id -u)" "$directory/volume"
          if [[ $acl == acl ]]; then setfacl -d -m u:nobody:rwx "$directory/volume"; else setfacl -k "$directory/volume"; fi
        fi
        python3 - "$directory/volume" "$way" <<'P'
import os, sys
path = os.path.join(sys.argv[1], "check")
def create():
    handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.unlink(path)
    return handle
handle = create()
for sync in range(5):
    if sys.argv[2] == "new" and sync:
        os.close(handle)
        handle = create()
    if sys.argv[2] == "blocks":
        os.pwrite(handle, b"x" * 4096, sync * 4096)
    elif sys.argv[2] != "new":
        os.pwrite(handle, b"x", sync if sys.argv[2] == "longer" else 0)
    os.fsync(handle)
os.close(handle)
P
        device=$(basename "$(findmnt -n -o SOURCE "$directory/volume")")
        if ! grep -q '^0 commits' "/proc/fs/ext4/$device/fc_info"; then seen=$((seen + 1)); fi
        sudo umount "$directory/volume"
      done
      echo "FOUND $feature, $acl, $way: in $seen of $mounts mounts"
    done
  done
  rm "$directory/image"
done

for feature in '^fast_commit' fast_commit; do
  for option in defaults dioread_lock nodelalloc data=journal; do
    name=$feature-$option
    image=$directory/image
    volume=$directory/volume
    mkdir -p "$volume"
    truncate -s 256M "$image"
    mkfs.ext4 -q -O "$feature" -E lazy_itable_init=0,lazy_journal_init=0 "$image"
    sudo mount -o "loop,commit=60,$option" "$image" "$volume"
    sudo chown "$(id -u)" "$volume"
    device=$(basename "$(findmnt -n -o SOURCE "$volume")")
    show "$name, fresh" "$device"
    # What the start of a voter could do: files without a name and without data, synced one after the other.
    python3 - "$volume" <<'P'
import os, sys
for _ in range(3):
    path = os.path.join(sys.argv[1], "check")
    handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.unlink(path)
    os.fsync(handle)
    os.close(handle)
P
    show "$name, 3 syncs of unlinked files" "$device"
    python3 - "$volume" <<'P'
import os, sys
handle = os.open(os.path.join(sys.argv[1], "f"), os.O_CREAT | os.O_RDWR)
os.posix_fallocate(handle, 0, 32768)
os.sync()
for block in (0, 2):
    os.pwrite(handle, b"x" * 4096, block * 4096)
    os.fsync(handle)
P
    cp "$image" "$directory/crashed"
    show "$name, data synced" "$device"
    sudo umount "$volume"
    sudo mount -o loop "$directory/crashed" "$volume"
    python3 - "$volume" "$name" <<'P'
import sys
with open(sys.argv[1] + "/f", "rb") as file:
    data = file.read()
lost = [block for block in (0, 2) if data[block * 4096:(block + 1) * 4096] != b"x" * 4096]
print(f"CRASH {sys.argv[2]}: synced blocks lost {lost}")
P
    sudo umount "$volume"
    rm "$image" "$directory/crashed"
  done
done
