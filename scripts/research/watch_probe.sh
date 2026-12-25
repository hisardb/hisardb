#!/bin/bash
# Temporary: looks at the test's process from outside when a round is slow.
echo "PROBE clock $(cat /sys/devices/system/clocksource/clocksource0/current_clocksource) cpus $(nproc) $(lscpu | grep 'Model name' | tr -s ' ')"
findmnt -no SOURCE,FSTYPE,OPTIONS -T /tmp; free -m | head -2
while [ ! -s /tmp/probe-slow ]; do sleep 1; done
pid=$(cat /tmp/probe-slow)
round() {
  echo "PROBE| == tasks $1 $(date +%T)"
  for t in /proc/$pid/task/*; do
    echo "PROBE| ${t##*/} $(sudo cat $t/comm) state=$(sudo awk '/^State/{print $2}' $t/status) cpu=$(awk '{print $14+$15}' $t/stat) wchan=$(sudo cat $t/wchan) syscall=$(sudo cat $t/syscall)"
  done
}
stacks() { for t in /proc/$pid/task/*; do echo "PROBE| -- ${t##*/} $(sudo cat $t/comm)"; sudo cat $t/stack | sed 's/^/PROBE|   /'; done; }
round first; sleep 5; round second; stacks
echo "PROBE| == machine"; cat /proc/pressure/io /proc/pressure/cpu /proc/loadavg | sed 's/^/PROBE| /'; free -m | sed 's/^/PROBE| /'
sudo dmesg -T | tail -40 | sed 's/^/PROBE| /'
echo "PROBE| == disk"; ( time timeout 30 dd if=/dev/zero of=/tmp/probe-dd bs=4k count=100 oflag=dsync ) 2>&1 | sed 's/^/PROBE| /'
ls -l /tmp/probe-slow 2>&1 | sed 's/^/PROBE| still slow: /'
echo "PROBE| == jhsdb $(date +%T)"; sudo timeout 90 "$JAVA_HOME/bin/jhsdb" jstack --locks --pid $pid 2>&1 | sed 's/^/PROBE| /'
sleep 5; ls -l /tmp/probe-slow 2>&1 | sed 's/^/PROBE| still slow after the attach: /'; round third
echo "PROBE| == jstack $(date +%T)"; timeout 30 jstack -l $pid 2>&1 | sed 's/^/PROBE| /'
echo "PROBE| == end $(date +%T)"; ls -l /tmp/probe-slow 2>&1 | sed 's/^/PROBE| still slow at the end: /'; round last
sleep 120; [ -s /tmp/probe-slow ] && { echo "PROBE| never ended"; sudo kill -9 $pid; }
