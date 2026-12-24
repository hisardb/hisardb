#!/usr/bin/env bash
# A network of its own for each node on one Linux machine, with a delay that the kernel adds to every packet (M2-02).
# Raft, client and coordinator traffic all cross it. Needs passwordless sudo.
#   network_nodes.sh up NODES ONE_WAY_US JITTER_US     namespaces hisar0, hisar1, ... with 10.77.0.1, 10.77.0.2, ...
#   network_nodes.sh down NODES
#   network_nodes.sh check                             measures the round trip of ping and of TCP for some delays
# HisarDB listens on 127.0.0.1 only, because it has no mutual TLS yet (ADR 0003). That stays: node N owns the ports
# from 20000 + 1000 * N, and in every other node the kernel sends a connection to 127.0.0.1 on one of them to node N.
# Run a process in a node with: sudo ip netns exec hisar0 sudo -u "$USER" COMMAND
set -euo pipefail

down() {
  local node
  for ((node = 0; node < $1; node++)); do
    sudo ip netns del "hisar$node" 2>/dev/null || true
  done
  sudo ip link del hisarbr 2>/dev/null || true
}

redirect() { # node nodes
  local other inside=(sudo ip netns exec "hisar$1")
  "${inside[@]}" sysctl -qw net.ipv4.conf.all.route_localnet=1 net.ipv4.conf.eth0.route_localnet=1
  for ((other = 0; other < $2; other++)); do
    local ports=$((20000 + 1000 * other)):$((20999 + 1000 * other))
    if ((other == $1)); then
      "${inside[@]}" iptables -t nat -A PREROUTING -i eth0 -p tcp --dport "$ports" -j DNAT --to-destination 127.0.0.1
    else
      "${inside[@]}" iptables -t nat -A OUTPUT -d 127.0.0.1 -p tcp --dport "$ports" \
        -j DNAT --to-destination "10.77.0.$((other + 1))"
    fi
  done
  "${inside[@]}" iptables -t nat -A POSTROUTING -o eth0 -s 127.0.0.1 -j SNAT --to-source "10.77.0.$(($1 + 1))"
}

up() { # nodes one_way_us jitter_us
  local node
  sudo ip link add hisarbr type bridge
  sudo ip link set hisarbr up
  for ((node = 0; node < $1; node++)); do
    sudo ip netns add "hisar$node"
    sudo ip link add "hv$node" type veth peer name eth0 netns "hisar$node"
    sudo ip link set "hv$node" master hisarbr up
    sudo ip -n "hisar$node" addr add "10.77.0.$((node + 1))/24" dev eth0
    sudo ip -n "hisar$node" link set lo up
    sudo ip -n "hisar$node" link set eth0 up
    redirect "$node" "$1"
    if (($2 > 0)); then
      sudo ip netns exec "hisar$node" tc qdisc add dev eth0 root netem limit 100000 delay "$2us" "$3us" 25%
    fi
  done
}

tcp_round_trip() {
  sudo ip netns exec hisar1 python3 -c '
import socket
s = socket.create_server(("127.0.0.1", 21007))
c, _ = s.accept()
c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
while data := c.recv(4096):
    c.sendall(data)' &
  sleep 1
  sudo ip netns exec hisar0 python3 -c '
import socket, time
s = socket.create_connection(("127.0.0.1", 21007))
s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
times = []
for _ in range(300):
    began = time.perf_counter()
    s.sendall(b"x" * 200)
    s.recv(4096)
    times.append((time.perf_counter() - began) * 1000)
times.sort()
print(f"RESULT TCP round trip: median {times[150]:.2f} ms, p99 {times[296]:.2f} ms")'
  wait
  # A node reaches itself without the delay.
  sudo ip netns exec hisar1 python3 -c '
import socket
try:
    socket.create_connection(("127.0.0.1", 21007), 1)
    print("RESULT the port is still open")
except ConnectionRefusedError:
    print("RESULT the port is closed again")'
}

case "$1" in
  up) up "$2" "$3" "$4" ;;
  down) down "$2" ;;
  check)
    uname -r; nproc
    if ! sudo modprobe sch_netem; then
      echo "RESULT sch_netem is not there; trying linux-modules-extra"
      sudo apt-get update -q > /dev/null
      sudo apt-get install -y -q "linux-modules-extra-$(uname -r)" > /dev/null
      sudo modprobe sch_netem
    fi
    trap 'down 3' EXIT
    for delay in "0 0" "250 25" "1000 100" "5000 500"; do
      read -r one_way jitter <<< "$delay"
      down 3
      up 3 "$one_way" "$jitter"
      echo "RESULT one way $one_way us, jitter $jitter us"
      sudo ip netns exec hisar0 ping -q -c 100 -i 0.01 10.77.0.2 | sed -n 's/^rtt/RESULT ping/p'
      tcp_round_trip
    done
    ;;
esac
