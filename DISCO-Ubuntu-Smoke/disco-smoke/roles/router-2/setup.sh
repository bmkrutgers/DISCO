#!/bin/bash
set -euo pipefail
cd /local/disco
exec > >(tee -a setup.log) 2>&1
export DEBIAN_FRONTEND=noninteractive
trap 'printf "router setup failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR
apt-get -o Acquire::Retries=3 update
apt-get -o Acquire::Retries=3 install -y build-essential ethtool kmod iproute2
if [[ ! -f /lib/modules/$(uname -r)/build/Makefile ]]; then
    apt-get -o Acquire::Retries=3 install -y "linux-headers-$(uname -r)"
fi
make
modprobe ifb
modprobe sch_htb
modprobe sch_netem
if [[ ! -d /sys/module/sch_disco ]]; then
    insmod ./sch_disco.ko disco_port=49002 disco_bucket_us=1000 disco_trace=0
fi
test "$(cat /sys/module/sch_disco/parameters/disco_port)" = 49002
test "$(cat /sys/module/sch_disco/parameters/disco_bucket_us)" = 1000
upstream=$(ip -o -4 addr show to 10.237.0.2/32 | awk '{print $2}' | cut -d@ -f1)
test -n "$upstream"
if ! ip link show dev disco0 >/dev/null 2>&1; then
    ip link add disco0 type ifb
fi
ip link set dev disco0 up
ethtool -K "$upstream" gro off || true
set -x
queues=$(tc qdisc show dev disco0)
if grep -Eq '^qdisc htb 1: root([[:space:]]|$)' <<<"$queues"; then
    # iproute2 prints the default class in hexadecimal, usually as 0x10.
    if ! grep -Eq '^qdisc htb 1: root .*default (0x)?10([[:space:]]|$)' <<<"$queues"; then
        echo "Unexpected HTB default class on disco0. Expected 1:10. Found: $queues" >&2
        exit 1
    fi
else
    tc qdisc replace dev disco0 root handle 1: htb default 10
fi
tc class replace dev disco0 parent 1: classid 1:10 htb rate 100mbit ceil 100mbit quantum 1514
queues=$(tc qdisc show dev disco0)
if ! grep -Eq '^qdisc disco 10: parent 1:10([[:space:]]|$)' <<<"$queues"; then
    tc qdisc replace dev disco0 parent 1:10 handle 10: disco
fi
install -m 0755 disco-delay /usr/local/sbin/disco-delay
./disco-delay 1 15
./disco-delay 2 30
./disco-delay 3 50
if ! tc qdisc show dev "$upstream" | grep -q 'qdisc clsact'; then
    tc qdisc add dev "$upstream" clsact
fi
for n in 1 2 3; do
    tc filter replace dev "$upstream" ingress protocol ip pref "$n" handle 1 flower skip_hw dst_ip "10.237.$n.2/32" action mirred egress redirect dev disco0
done
sysctl -qw net.ipv4.ip_forward=1
tc -s qdisc show dev disco0
echo 'DISCO router ready'
