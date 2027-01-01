#!/bin/bash
# Makes volumes of their own for the nodes on a Linux machine: two with ext4 as HisarDB needs it, one with XFS, and "unsafe"
# with the defaults of ext4.
set -euo pipefail
for name in v0 v1 v2 unsafe; do
    sudo mkdir -p "/mnt/hisardb/$name"
    sudo truncate -s 6G "/mnt/$name.img"
    case $name in
        v2) sudo mkfs.xfs -q "/mnt/$name.img"; options=defaults ;;
        unsafe) sudo mkfs.ext4 -q "/mnt/$name.img"; options=defaults ;;
        *) sudo mkfs.ext4 -q "/mnt/$name.img"; options=dioread_lock ;;
    esac
    sudo mount -o "loop,$options" "/mnt/$name.img" "/mnt/hisardb/$name"
done
grep /mnt/hisardb /proc/mounts
