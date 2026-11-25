#!/bin/bash
# Own the temporary trace setting for the lifetime of the controller's SSH pipe.
set -euo pipefail
tracefile=$1
exec 9>/run/lock/disco-timing.lock
flock -n 9 || { echo "Another timing run is active" >&2; exit 1; }
cd /local/disco
params=/sys/module/sch_disco/parameters
initial=$(cat "$params/disco_trace")
options=()
for name in disco_port disco_bucket_us disco_reference_delay_us disco_assembly_timeout_ms; do
    options+=("$name=$(cat "$params/$name")")
done
stats=$(tc -s qdisc show dev disco0)
grep -A2 '^qdisc disco 10: parent 1:10' <<<"$stats" | grep -q 'backlog 0b 0p'
test -r sch_disco.ko
temporary=0
logger=
switch_trace() {
    local target=$1
    if [[ -d /sys/module/sch_disco && $(cat "$params/disco_trace") != "$target" ]]; then
        tc qdisc replace dev disco0 parent 1:10 handle 7ffe: pfifo || return 1
        rmmod sch_disco || return 1
    fi
    if [[ ! -d /sys/module/sch_disco ]]; then
        insmod ./sch_disco.ko "${options[@]}" disco_trace="$target" || return 1
    fi
    local queues
    queues=$(tc qdisc show dev disco0)
    if ! grep -q '^qdisc disco 10: parent 1:10' <<<"$queues"; then
        tc qdisc replace dev disco0 parent 1:10 handle 10: disco || return 1
    fi
    [[ $(cat "$params/disco_trace") == "$target" ]]
}
cleanup() {
    status=$?
    trap - EXIT HUP INT TERM
    if [[ -n "$logger" ]]; then
        kill "$logger" 2>/dev/null || true
        wait "$logger" 2>/dev/null || true
    fi
    if ((temporary)); then
        switch_trace "$initial" || { echo "DISCO queue restoration failed" >&2; exit 1; }
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
if [[ $initial != Y ]]; then
    temporary=1
    switch_trace Y
fi
stdbuf -oL dmesg -w > >(grep --line-buffered -F 'disco dev=disco0 ' >"$tracefile") &
logger=$!
sleep 0.2
kill -0 "$logger"
echo READY
read -r -t 600 _ || true
