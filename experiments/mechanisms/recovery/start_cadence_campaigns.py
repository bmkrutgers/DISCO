"""Launch both 16-receiver cadence campaigns from the Ubuntu controller."""
from datetime import datetime
from pathlib import Path
import os
import subprocess
import sys
import tempfile


from experiments.layout import ROOT


def run_campaigns(folder):
    command = [sys.executable, "-u", str(ROOT / "run_pico_scale.py"),
               "--compare-probe-cadences", "--updates", "5000", "--repeats", "3",
               "--cross-traffic-mbps", "100"]
    for name, options in [("stable", []), ("rare-change", ["--path-changes", "--step-interval-s", "180"])]:
        output = folder / name
        print(f"Starting {name}", flush=True)
        status = subprocess.run([*command, "--output", str(output), *options], cwd=ROOT).returncode
        if status:
            print(f"{name} stopped with exit code {status}. See {output}/campaign.json.", flush=True)
            return status
        print((output / "access-comparison.csv").read_text(), flush=True)
    print("Both campaigns complete.", flush=True)
    return 0


def launch():
    import fcntl
    lock_path = Path(tempfile.gettempdir()) / f"disco-cadence-{os.getuid()}.lock"
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("A cadence campaign is already running under this account.")
        running = subprocess.run(["pgrep", "-u", str(os.getuid()), "-f", r"[p]ython[0-9.]* .*run_pico_scale[.]py"],
                                 stdout=subprocess.DEVNULL)
        if running.returncode != 1:
            raise SystemExit("Could not confirm that the scale runner is idle. Check existing processes.")
        results = ROOT / "results"
        results.mkdir(exist_ok=True)
        prefix = datetime.now().strftime("cadence-%Y%m%d-%H%M%S-")
        folder = Path(tempfile.mkdtemp(prefix=prefix, dir=str(results)))
        log_path = folder / "console.log"
        with log_path.open("x") as log:
            worker = subprocess.Popen([sys.executable, "-u", str(ROOT / "start_cadence_campaigns.py"), "--worker", str(folder)],
                                      cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                      start_new_session=True, pass_fds=(lock.fileno(),))
        print(f"Controller PID {worker.pid}\nLog: {log_path}", flush=True)
    return 0


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        raise SystemExit(run_campaigns(Path(sys.argv[2])))
    if len(sys.argv) != 1 or not sys.platform.startswith("linux"):
        raise SystemExit("Run python3 start_cadence_campaigns.py on the Ubuntu controller.")
    raise SystemExit(launch())
