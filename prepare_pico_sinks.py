"""Stage Ubuntu 22.04 amd64 PICO dependencies from the controller over SSH."""
import argparse
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "pico-xdp-emulab" / "pico-beacon-stub"))
from run_pico import load_inventory
from run_stub import ssh


PROBE = """set -eu
. /etc/os-release
test "$ID:$VERSION_CODENAME:$(dpkg --print-architecture)" = ubuntu:jammy:amd64
test -n "$(ip -o -4 addr show to "$1/32")"
if ! /usr/bin/python3 -c 'from bcc import BPF' 2>/dev/null; then echo python3-bpfcc; fi
if ! /usr/bin/python3 -c 'import ctypes, ctypes.util; ctypes.CDLL(ctypes.util.find_library("bpf") or "libbpf.so.0").bpf_link_create' 2>/dev/null; then echo libbpf0; fi
if ! test -f "/lib/modules/$(uname -r)/build/Makefile"; then echo "linux-headers-$(uname -r)"; fi
"""

INSTALL = """set -eu
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
cd "$dir"
tar -xf -
# The controller already resolved and downloaded the entire dependency set.
# Pass the actual archives to dpkg, including names containing a literal %3a.
set -- "$dir"/*.deb
test -f "$1"
sudo -n dpkg --no-act --install "$@"
sudo -n env DEBIAN_FRONTEND=noninteractive dpkg --install "$@"
"""


def configure_apt(work):
    lists = work / "lists"
    archives = work / "archives"
    for folder in (lists, archives):
        (folder / "partial").mkdir(parents=True)
    sources = work / "sources.list"
    keyring = "/usr/share/keyrings/ubuntu-archive-keyring.gpg"
    sources.write_text("".join(
        f"deb [arch=amd64 signed-by={keyring}] https://{mirror}/ubuntu {suite} main universe\n"
        for mirror, suite in (("archive.ubuntu.com", "jammy"),
                              ("archive.ubuntu.com", "jammy-updates"),
                              ("security.ubuntu.com", "jammy-security"))))
    # Use the receiver's package database. Keep the controller's repositories,
    # package lists, hooks and installed packages out of this transaction.
    config = work / "apt.conf"
    empty = work / "empty"
    empty.mkdir()
    settings = {"Dir::Etc::parts": empty, "Dir::Etc::main": "/dev/null",
                "Dir::Etc::sourcelist": sources, "Dir::Etc::sourceparts": empty,
                "Dir::Etc::preferences": "/dev/null", "Dir::Etc::preferencesparts": empty,
                "Dir::State::lists": lists, "Dir::State::status": work / "status",
                "Dir::State::extended_states": work / "extended_states",
                "Dir::Cache::archives": archives, "Dir::Cache::pkgcache": "",
                "Dir::Cache::srcpkgcache": "", "APT::Architecture": "amd64",
                "Acquire::Languages": "none", "Acquire::Retries": "1",
                "Acquire::https::Timeout": "25"}
    config.write_text("".join(f'{name} "{value}";\n' for name, value in settings.items()))
    (work / "status").touch()
    return dict(os.environ, APT_CONFIG=str(config))


def stage(work, apt_env, packages):
    # Query with an empty archive directory to get the complete set for this sink.
    # Reuse only files downloaded by APT from these same signed indexes.
    pool = work / "pool"
    pool.mkdir(exist_ok=True)
    archives = work / "archives"
    options = ["apt-get", "--no-remove", "--no-install-recommends", "-y"]
    listing = subprocess.check_output(options + ["--print-uris", "install", *packages],
                                      env=apt_env, text=True)
    files = []
    for line in listing.splitlines():
        if line.startswith("'"):
            _, filename, *_ = shlex.split(line)
            if Path(filename).name != filename or not filename.endswith(".deb"):
                raise ValueError(f"Unexpected package filename: {filename}")
            files.append(filename)
            if (pool / filename).is_file():
                (pool / filename).replace(archives / filename)
    subprocess.run(options + ["--download-only", "install", *packages], env=apt_env, check=True)
    if not files:
        raise RuntimeError("APT selected no packages but the sink dependency check failed")
    for name in files:
        (archives / name).replace(pool / name)
    return [pool / name for name in files]


def prepare(inventory):
    nodes, user = inventory["nodes"], inventory["user"]
    with tempfile.TemporaryDirectory(prefix="pico-jammy-") as temp:
        work = Path(temp)
        apt_env = configure_apt(work)
        indexed = False
        for role, path in inventory["paths"].items():
            print(f"{role} ({nodes[role][0]}): checking dependencies", flush=True)
            command = "sh -c " + shlex.quote(PROBE) + " sh " + shlex.quote(path["sink_ip"])
            probe = ssh(nodes, user, role, command)
            packages = subprocess.check_output(probe, text=True, timeout=45).split()
            if not packages:
                print(f"{role}: already ready", flush=True)
                continue
            print(f"{role}: staging {', '.join(packages)}", flush=True)
            with (work / "status").open("wb") as status:
                subprocess.run(ssh(nodes, user, role, "cat /var/lib/dpkg/status"),
                               stdout=status, check=True, timeout=60)
            if not indexed:
                subprocess.run(["apt-get", "-o", "APT::Update::Error-Mode=any", "update"],
                               check=True, env=apt_env)
                indexed = True
            files = stage(work, apt_env, packages)
            with tempfile.TemporaryFile() as upload:
                with tarfile.open(fileobj=upload, mode="w") as archive:
                    for file in files:
                        archive.add(file, arcname=file.name)
                upload.seek(0)
                subprocess.run(ssh(nodes, user, role, INSTALL), stdin=upload, check=True, timeout=900)
            missing = subprocess.check_output(probe, text=True, timeout=45).strip()
            if missing:
                raise RuntimeError(f"{role}: dependency check still needs {missing}")
            print(f"{role}: ready", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, default=ROOT / "emulab-16.json")
    args = parser.parse_args()
    prepare(load_inventory(args.inventory))
