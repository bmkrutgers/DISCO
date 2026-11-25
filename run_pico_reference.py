"""Check that PICO identifies one receiver with 10 ms of added forward delay."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
PICO = ROOT / "pico-xdp-emulab" / "pico-beacon-stub"
sys.path.insert(0, str(PICO))
from run_pico import load_inventory
from run_stub import ssh


# Run on the allocated router. EOF on SSH stdin also releases the test queue.
ROUTER = """set -eu
src=$1
dst=$2
link=$(ip -o -4 addr show to "$src/32" | awk '{print $2}' | cut -d@ -f1)
route_dev() {
    ip -o -4 route get "$@" | awk '{for(i=1;i<NF;i++) if($i=="dev") print $(i+1)}'
}
test -n "$link"
test "$(route_dev "$dst" from "$src")" = "$link"
test "$(route_dev "${SSH_CONNECTION%% *}")" != "$link"
root_queue() { tc qdisc show dev "$link" | awk '$4=="root"'; }
before=$(root_queue)
case "$before" in
    "qdisc noqueue 0: root"*) ;;
    *) echo "Expected a default noqueue root on $link, found: $before" >&2; exit 1 ;;
esac
sudo -n tc qdisc add dev "$link" root handle 7e16: netem delay "${3}ms"
restore() {
    case "$(root_queue)" in
        "qdisc netem 7e16: root"*) sudo -n tc qdisc del dev "$link" root handle 7e16: ;;
        *) echo "Test queue changed unexpectedly on $link" >&2; exit 1 ;;
    esac
    test "$(root_queue)" = "$before" || exit 1
}
trap restore EXIT
trap 'exit 1' HUP INT TERM
active=$(root_queue)
case "$active" in "qdisc netem 7e16: root"*) ;; *) exit 1 ;; esac
echo "$link $active"
read -r finish || exit 0
"""


def score(folder, sink, roles):
    counts = json.loads((folder / "run.json").read_text())
    if counts["status"] != "complete":
        raise RuntimeError("PICO measurements incomplete")
    vectors = [json.loads(line) for line in (folder / "delays.jsonl").read_text().splitlines()]
    if len(vectors) != counts["bursts"]:
        raise RuntimeError("Missing burst forecasts")
    for burst, vector in enumerate(vectors, 1):
        holds = vector["hold_ns"]
        if (vector["reference"] != sink or not holds or set(holds) != set(roles)
                or holds[sink] != 0 or any(holds[r] <= 0 for r in roles if r != sink)):
            raise RuntimeError(f"Burst {burst}: expected {sink} with zero hold, got {vector['reference']}")
        other = [holds[r] / 1e6 for r in roles if r != sink]
        print(f"Burst {burst}: {sink} hold 0 ms, other holds {min(other):.3f} to {max(other):.3f} ms")


@contextmanager
def delayed_path(inventory, sink, *, on_restored=None, delay_ms=10):
    branch = inventory["paths"][sink]
    command = shlex.join(["sh", "-c", ROUTER, "sh", branch["router_ip"], branch["sink_ip"], str(delay_ms)])
    with subprocess.Popen(ssh(inventory["nodes"], inventory["user"], "router-2", command),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as router:
        active = None
        try:
            active = router.stdout.readline().strip()
            if not active:
                raise RuntimeError("Router did not confirm the test queue")
            print(f"Added delay to {sink}: {active}", flush=True)
            yield active
        finally:
            original_error = sys.exc_info()[1]
            router.stdin.close()
            status = router.wait()
            if status:
                message = f"Router SSH exited with status {status}; queue restoration is unverified"
                if original_error is None:
                    raise RuntimeError(message)
                print(message, file=sys.stderr, flush=True)
            elif active and on_restored is not None:
                on_restored()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, default=ROOT / "emulab-16.json")
    parser.add_argument("--sink", default="sink-16")
    args = parser.parse_args()
    inventory = load_inventory(args.inventory)
    paths = inventory["paths"]
    if args.sink not in paths or len(paths) < 2:
        parser.error("Select a sink from an inventory with at least two receivers")
    folder = ROOT / "results" / ("pico-reference-" + time.strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(4))
    folder.mkdir(parents=True)
    print(f"Results: {folder}", flush=True)
    with delayed_path(inventory, args.sink) as active:
        (folder / "setup.json").write_text(json.dumps(dict(sink=args.sink, delay_ms=10,
                                                           router_queue=active), indent=2))
        subprocess.run([sys.executable, "-u", str(PICO / "run_pico.py"), "--inventory",
                        str(args.inventory), "--bursts", "2", "--rounds", "25", "--hz", "100",
                        "--output", str(folder / "measurement")], check=True)
    score(folder / "measurement", args.sink, paths)
    print("PASS: expected reference in both bursts; original router queue restored.")


if __name__ == "__main__":
    main()
